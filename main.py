"""Configurable collaborative fog node. PostgreSQL is authoritative; Redis is a disposable cache."""
import asyncio
import json
import logging
import os
import platform
import secrets
import sqlite3
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional

import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, Header, HTTPException, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.trustedhost import TrustedHostMiddleware
from pydantic import BaseModel, ConfigDict, Field

load_dotenv()
NODE_ID = os.getenv("NODE_ID", os.getenv("NODE_NAME", "FOG-SOUTH")).strip()
NODE_NAME = os.getenv("NODE_NAME", "Fog South").strip()
NODE_REGION = os.getenv("NODE_REGION", "SOUTH").strip()
NODE_ENDPOINT = os.getenv("NODE_ENDPOINT", "http://localhost:8000").rstrip("/")
PORT = int(os.getenv("NODE_PORT", "8000"))
PEERS = [p.strip().rstrip("/") for p in os.getenv("PEER_URLS", os.getenv("PEER_URL", "")).split(",") if p.strip()]
PEER_TOKEN = os.getenv("PEER_TOKEN", "")
ADMIN_TOKEN = os.getenv("ADMIN_TOKEN", "")
REGISTRY_URL = os.getenv("REGISTRY_URL", "").rstrip("/")
REGISTRY_TOKEN = os.getenv("REGISTRY_TOKEN", "")
DATABASE_URL = os.getenv("DATABASE_URL", "")
DB_PATH = Path(os.getenv("SQLITE_PATH", str(Path(__file__).with_name("fog.db"))))

CACHE_TTL_SECONDS = int(os.getenv("CACHE_TTL_SECONDS", "3600"))  # 1 heure
WARMUP_PRODUCTS = [p.strip() for p in os.getenv("WARMUP_PRODUCTS", "").split(",") if p.strip()]

PEER_TIMEOUT = float(os.getenv("PEER_TIMEOUT_SECONDS", "2"))
HEARTBEAT_INTERVAL = float(os.getenv("HEARTBEAT_INTERVAL_SECONDS", "5"))
NODE_TIMEOUT = float(os.getenv("NODE_TIMEOUT_SECONDS", "15"))
ROUTING_STRATEGY = os.getenv("ROUTING_STRATEGY", "LOCAL_FIRST").upper()
ENVIRONMENT = os.getenv("ENVIRONMENT", "development").lower()
ADMIN_AUTH_ENABLED = os.getenv("ADMIN_AUTH_ENABLED", "true" if ENVIRONMENT == "production" else "false").strip().lower() in {"1", "true", "yes", "on"}
LOG = logging.getLogger("fog")
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(message)s")

try:
    import redis
except ImportError:
    redis = None
try:
    import psycopg
    from psycopg.rows import dict_row
except ImportError:
    psycopg = None
    dict_row = None

metrics = {"requests": 0, "cache_hits": 0, "cache_misses": 0, "peer_requests": 0, "peer_failures": 0, "cloud_requests": 0, "active_requests": 0, "latency_ms_total": 0.0}
cache_client = None
peer_failures = {}
peer_open_until = {}
_rr = 0


def db_connect():
    if DATABASE_URL:
        if psycopg is None:
            raise RuntimeError("Install psycopg[binary] to use DATABASE_URL")
        return psycopg.connect(DATABASE_URL, row_factory=dict_row)
    conn = sqlite3.connect(str(DB_PATH), timeout=10)
    conn.row_factory = sqlite3.Row
    return conn


def initialize_database():
    with db_connect() as c:
        # PostgreSQL's IF NOT EXISTS check and CREATE are not atomic across
        # concurrent sessions. Hold a transaction-scoped lock until all DDL
        # and seed inserts commit; every node uses this same lock key.
        if DATABASE_URL:
            c.execute("SELECT pg_advisory_xact_lock(%s)", (5066065822548190277,))
        c.execute("CREATE TABLE IF NOT EXISTS products (id TEXT PRIMARY KEY, name TEXT NOT NULL, price REAL NOT NULL CHECK(price>=0), stock INTEGER NOT NULL CHECK(stock>=0))")
        c.execute("CREATE TABLE IF NOT EXISTS orders (id TEXT PRIMARY KEY, product_id TEXT NOT NULL, quantity INTEGER NOT NULL CHECK(quantity>0), status TEXT NOT NULL DEFAULT 'NEW')")
        sample = [("P100", "Laptop", 1800, 5), ("P200", "Keyboard", 80, 12), ("P300", "Smartphone", 950, 7), ("P400", "Monitor", 320, 4), ("P500", "Mouse", 35, 20)]
        q = "%s" if DATABASE_URL else "?"
        for p in sample:
            c.execute(f"INSERT INTO products(id,name,price,stock) VALUES ({q},{q},{q},{q}) ON CONFLICT(id) DO NOTHING", p)


def cache_get(key):
    if cache_client:
        value = cache_client.get(key)
        return json.loads(value) if value else None
    return None


def cache_set(key, value):
    if cache_client:
        cache_client.setex(key, CACHE_TTL_SECONDS, json.dumps(value))

def warm_cache():
    if not cache_client:
        return
    for pid in WARMUP_PRODUCTS:
        row = product_row(pid)
        if row:
            cache_set(f"product:{pid}", row)
            LOG.info("Cache warm-up: product:%s loaded (node=%s)", pid, NODE_ID)
        else:
            LOG.warning("Cache warm-up: product %s not found in database", pid)

def product_row(product_id):
    with db_connect() as c:
        row = c.execute("SELECT id,name,price,stock FROM products WHERE id=%s" % ("%s" if DATABASE_URL else "?"), (product_id,)).fetchone()
    return dict(row) if row else None


def db_products():
    with db_connect() as c:
        return [dict(r) for r in c.execute("SELECT id,name,price,stock FROM products ORDER BY id").fetchall()]


def require_token(actual, expected, label):
    if not expected or not secrets.compare_digest(actual or "", expected):
        raise HTTPException(status_code=401, detail=f"Invalid {label} credentials")


def require_admin(request: Request):
    if not ADMIN_AUTH_ENABLED:
        # Startup validation restricts this mode to development.
        return
    value = request.headers.get("Authorization", "")
    require_token(value[7:] if value.startswith("Bearer ") else "", ADMIN_TOKEN, "admin")


async def invalidate_peer_caches(product_id: str):
    """Ask configured peers to drop their copy; peer auth remains mandatory."""
    outcomes = []
    for peer in PEERS:
        try:
            async with httpx.AsyncClient(timeout=PEER_TIMEOUT) as client:
                response = await client.post(
                    peer + "/internal/cache/invalidate",
                    json={"productId": product_id},
                    headers={"Authorization": f"Bearer {PEER_TOKEN}"} if PEER_TOKEN else {},
                )
            response.raise_for_status()
            outcomes.append({"peer": peer, "invalidated": True})
        except httpx.HTTPError:
            LOG.warning("Peer cache invalidation failed for %s at %s", product_id, peer)
            outcomes.append({"peer": peer, "invalidated": False})
    return outcomes


class ProductInput(BaseModel):
    model_config = ConfigDict(json_schema_extra={"examples": [{"id": "P600", "name": "Fog Test Product", "price": 600, "stock": 10}]})
    id: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_-]+$")
    name: str = Field(min_length=1, max_length=200)
    price: float = Field(ge=0)
    stock: int = Field(ge=0)


class PeerQuery(BaseModel):
    requestId: str = Field(min_length=1, max_length=100)
    originNodeId: str = Field(min_length=1, max_length=100)
    targetNodeId: str = Field(default="", max_length=100)
    resourceType: str = Field(pattern="^product$")
    resourceId: str = Field(min_length=1, max_length=64)
    hopCount: int = Field(ge=0, le=1)
    visitedNodes: list[str] = Field(max_length=8)


class CacheInvalidation(BaseModel):
    productId: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_-]+$")


@asynccontextmanager
async def lifespan(app: FastAPI):
    global cache_client
    if ENVIRONMENT == "production":
        if len(PEER_TOKEN) < 32 or len(ADMIN_TOKEN) < 32:
            raise RuntimeError("PEER_TOKEN and ADMIN_TOKEN must each contain at least 32 characters in production")
        if not DATABASE_URL:
            raise RuntimeError("DATABASE_URL (central PostgreSQL) is required in production")
        if "*" in os.getenv("ALLOWED_HOSTS", "*") or "*" in os.getenv("CORS_ORIGINS", "*"):
            raise RuntimeError("Set restrictive ALLOWED_HOSTS and CORS_ORIGINS in production")
    if not ADMIN_AUTH_ENABLED and ENVIRONMENT != "development":
        raise RuntimeError("ADMIN_AUTH_ENABLED=false is allowed only in development")
    initialize_database()
    url = os.getenv("REDIS_URL", "")
    
    if url and redis:
        cache_client = redis.Redis.from_url(url, decode_responses=True, socket_connect_timeout=2)
        cache_client.ping()
        warm_cache()
    elif url:
        LOG.warning("REDIS_URL set but redis package unavailable; caching disabled")
    yield
    if cache_client:
        cache_client.close()


app = FastAPI(title=f"Collaborative Fog Node: {NODE_ID}", version="1.0.0", lifespan=lifespan)
app.add_middleware(TrustedHostMiddleware, allowed_hosts=[x.strip() for x in os.getenv("ALLOWED_HOSTS", "*").split(",")])
app.add_middleware(CORSMiddleware, allow_origins=[x.strip() for x in os.getenv("CORS_ORIGINS", "*").split(",")], allow_methods=["GET", "POST", "PUT", "DELETE"], allow_headers=["Authorization", "Content-Type", "X-Request-ID"])


@app.middleware("http")
async def observe(request: Request, call_next):
    rid = request.headers.get("X-Request-ID") or str(uuid.uuid4())
    start = time.perf_counter()
    metrics["requests"] += 1
    metrics["active_requests"] += 1
    try:
        response = await call_next(request)
        response.headers["X-Request-ID"] = rid
        return response
    finally:
        elapsed = (time.perf_counter() - start) * 1000
        metrics["active_requests"] -= 1
        metrics["latency_ms_total"] += elapsed
        LOG.info(json.dumps({"requestId": rid, "nodeId": NODE_ID, "route": request.url.path, "latencyMs": round(elapsed, 2)}))


@app.get("/")
def home():
    return {"nodeId": NODE_ID, "name": NODE_NAME, "region": NODE_REGION, "peerCount": len(PEERS), "routingStrategy": ROUTING_STRATEGY}


@app.get("/health")
def health():
    return {"nodeId": NODE_ID, "status": "ONLINE", "redis": bool(cache_client), "database": "postgresql" if DATABASE_URL else "sqlite-development"}


@app.get(
    "/api/products",
    summary="List products",
    description="Lists products from the authoritative database. No authentication is required.",
    responses={200: {"description": "Products returned successfully"}},
)
def list_products():
    return {"nodeId": NODE_ID, "products": db_products()}


async def retrieve(product_id: str, request_id: str):
    key = f"product:{product_id}"
    cached = cache_get(key)
    if cached is not None:
        metrics["cache_hits"] += 1
        return cached, "LOCAL_CACHE", None
    metrics["cache_misses"] += 1
    if ROUTING_STRATEGY != "CLOUD_FIRST":
        peers = PEERS[:]
        # Prefer peers not currently held open by the circuit breaker.
        peers = [p for p in peers if peer_open_until.get(p, 0) <= time.monotonic()]
        global _rr
        if peers:
            if os.getenv("LOAD_BALANCER", "round_robin") == "round_robin":
                _rr %= len(peers); peers = peers[_rr:] + peers[:_rr]; _rr += 1
            for peer in peers:
                metrics["peer_requests"] += 1
                try:
                    headers = {"X-Request-ID": request_id, "Authorization": f"Bearer {PEER_TOKEN}"} if PEER_TOKEN else {"X-Request-ID": request_id}
                    body = {"requestId": request_id, "originNodeId": NODE_ID, "targetNodeId": "", "resourceType": "product", "resourceId": product_id, "hopCount": 1, "visitedNodes": [NODE_ID]}
                    async with httpx.AsyncClient(timeout=PEER_TIMEOUT) as client:
                        response = await client.post(peer + "/internal/peer/query", json=body, headers=headers)
                    if response.status_code == 200:
                        payload = response.json()
                        if payload.get("found") and isinstance(payload.get("product"), dict):
                            product = ProductInput(**payload["product"]).model_dump()
                            cache_set(key, product)
                            peer_failures[peer] = 0
                            return product, "PEER", peer
                    peer_failures[peer] = peer_failures.get(peer, 0) + 1
                except (httpx.HTTPError, ValueError, TypeError):
                    peer_failures[peer] = peer_failures.get(peer, 0) + 1
                    metrics["peer_failures"] += 1
                if peer_failures.get(peer, 0) >= 3:
                    peer_open_until[peer] = time.monotonic() + 10
    if not DATABASE_URL:
        local = product_row(product_id)
        if local:
            cache_set(key, local)
            return local, "LOCAL_SERVICE", None
    if DATABASE_URL:
        metrics["cloud_requests"] += 1
        # The central PostgreSQL is queried directly when this node's local replica has no item.
        # In the MVP DATABASE_URL points at the authoritative shared catalog.
        product = product_row(product_id)
        if product:
            cache_set(key, product)
            return product, "CLOUD", None
    return None, "NOT_FOUND", None


@app.get(
    "/api/products/{product_id}",
    summary="Get a product",
    description="Cache-aside lookup: local Redis, eligible peers, then the authoritative database. No authentication is required.",
    responses={200: {"description": "Product and actual response source"}, 404: {"description": "Product not found"}},
)
async def get_product(product_id: str, request: Request):
    rid = request.headers.get("X-Request-ID") or str(uuid.uuid4())
    product, source, peer = await retrieve(product_id, rid)
    if not product:
        raise HTTPException(status_code=404, detail={"message": "Product not found", "requestId": rid, "source": source})
    return {"found": True, "nodeId": NODE_ID, "source": source, "peerId": peer, "requestId": rid, "product": product}


@app.post("/internal/peer/query")
async def peer_query(body: PeerQuery, authorization: Optional[str] = Header(default=None)):
    require_token(authorization[7:] if authorization and authorization.startswith("Bearer ") else "", PEER_TOKEN, "peer")
    if body.targetNodeId and body.targetNodeId != NODE_ID:
        raise HTTPException(400, "Request targets another node")
    if NODE_ID in body.visitedNodes:
        raise HTTPException(508, "Forwarding loop detected")
    product = product_row(body.resourceId)
    return {"found": bool(product), "nodeId": NODE_ID, "requestId": body.requestId, "product": product}


@app.post(
    "/api/products",
    status_code=201,
    summary="Create a product",
    description="Creates or replaces the product in PostgreSQL and warms this node's Redis cache. In development, ADMIN_AUTH_ENABLED=false permits direct Swagger use without a token. In secured environments, send a Bearer ADMIN_TOKEN.",
    response_description="Created product, local cache result, and peer invalidation results",
    responses={201: {"description": "Product persisted and local cache populated"}, 401: {"description": "Administrative authentication required when enabled"}, 422: {"description": "Product validation failed"}},
)
async def create_product(product: ProductInput, request: Request):
    require_admin(request)
    with db_connect() as c:
        q = "%s" if DATABASE_URL else "?"
        c.execute(f"INSERT INTO products(id,name,price,stock) VALUES ({q},{q},{q},{q}) ON CONFLICT(id) DO UPDATE SET name=excluded.name,price=excluded.price,stock=excluded.stock", tuple(product.model_dump().values()))
    cache_set(f"product:{product.id}", product.model_dump())
    invalidation = await invalidate_peer_caches(product.id)
    return {"nodeId": NODE_ID, "product": product.model_dump(), "localCache": "UPDATED" if cache_client else "DISABLED", "peerCacheInvalidation": invalidation}


@app.put(
    "/api/products/{product_id}",
    summary="Update a product",
    description="Updates an existing product in PostgreSQL, refreshes this node's Redis entry, and invalidates configured peer copies. Development Swagger use requires no admin token when ADMIN_AUTH_ENABLED=false.",
    responses={200: {"description": "Updated product and cache synchronization results"}, 401: {"description": "Administrative authentication required when enabled"}, 404: {"description": "Product does not exist"}, 422: {"description": "Product validation failed"}},
)
async def update_product(product_id: str, product: ProductInput, request: Request):
    if product.id != product_id: raise HTTPException(400, "Path and body product IDs must match")
    require_admin(request)
    if not product_row(product_id): raise HTTPException(404, "Product not found")
    with db_connect() as c:
        q = "%s" if DATABASE_URL else "?"
        c.execute(f"UPDATE products SET name={q},price={q},stock={q} WHERE id={q}", (product.name, product.price, product.stock, product_id))
    cache_set(f"product:{product.id}", product.model_dump())
    invalidation = await invalidate_peer_caches(product.id)
    return {"nodeId": NODE_ID, "product": product.model_dump(), "localCache": "UPDATED" if cache_client else "DISABLED", "peerCacheInvalidation": invalidation}


@app.delete(
    "/api/products/{product_id}",
    summary="Delete a product",
    description="Deletes the product from PostgreSQL and removes cached copies on this node and configured peers. Development Swagger use requires no admin token when ADMIN_AUTH_ENABLED=false.",
    response_description="Deletion result and cache invalidation status",
    responses={200: {"description": "Product deleted and cache invalidation attempted"}, 401: {"description": "Administrative authentication required when enabled"}, 404: {"description": "Product does not exist"}},
)
async def delete_product(product_id: str, request: Request):
    require_admin(request)
    if not product_row(product_id): raise HTTPException(404, "Product not found")
    with db_connect() as c: c.execute(f"DELETE FROM products WHERE id={'%s' if DATABASE_URL else '?' }", (product_id,))
    if cache_client: cache_client.delete(f"product:{product_id}")
    invalidation = await invalidate_peer_caches(product_id)
    return {"deleted": True, "productId": product_id, "localCache": "INVALIDATED" if cache_client else "DISABLED", "peerCacheInvalidation": invalidation}


@app.post("/internal/cache/invalidate", include_in_schema=False)
def invalidate_local_cache(body: CacheInvalidation, authorization: Optional[str] = Header(default=None)):
    require_token(authorization[7:] if authorization and authorization.startswith("Bearer ") else "", PEER_TOKEN, "peer")
    removed = cache_client.delete(f"product:{body.productId}") if cache_client else 0
    return {"invalidated": True, "productId": body.productId, "removed": bool(removed)}


@app.get("/api/orders")
def list_orders():
    with db_connect() as c: rows = c.execute("SELECT id,product_id,quantity,status FROM orders ORDER BY id").fetchall()
    return {"orders": [dict(r) for r in rows]}


@app.get("/api/orders/{order_id}")
def get_order(order_id: str):
    with db_connect() as c: row = c.execute(f"SELECT id,product_id,quantity,status FROM orders WHERE id={'%s' if DATABASE_URL else '?' }", (order_id,)).fetchone()
    if not row: raise HTTPException(404, "Order not found")
    return dict(row)


@app.post("/internal/heartbeat")
async def heartbeat(authorization: Optional[str] = Header(default=None)):
    require_token(authorization[7:] if authorization and authorization.startswith("Bearer ") else "", REGISTRY_TOKEN, "registry")
    if not REGISTRY_URL: return {"registered": False, "reason": "registry not configured"}
    payload = {"nodeId": NODE_ID, "name": NODE_NAME, "region": NODE_REGION, "endpoint": NODE_ENDPOINT, "status": "ONLINE", "cpuUsage": None, "memoryUsage": None, "activeRequests": metrics["active_requests"], "lastHeartbeat": time.time(), "version": "1.0.0"}
    try:
        async with httpx.AsyncClient(timeout=3) as client: response = await client.post(REGISTRY_URL + "/api/nodes/heartbeat", json=payload, headers={"Authorization": f"Bearer {REGISTRY_TOKEN}"})
        response.raise_for_status(); return {"registered": True}
    except httpx.HTTPError:
        return {"registered": False, "reason": "registry unavailable"}


@app.get("/metrics")
def prometheus_metrics():
    total = metrics["cache_hits"] + metrics["cache_misses"]
    ratio = metrics["cache_hits"] / total if total else 0
    lines = [f'fog_node_info{{node_id="{NODE_ID}",region="{NODE_REGION}"}} 1']
    for name in ("requests", "cache_hits", "cache_misses", "peer_requests", "peer_failures", "cloud_requests", "active_requests"):
        lines.append(f"fog_{name}_total {metrics[name]}")
    lines += [f"fog_cache_hit_ratio {ratio}", f"fog_request_latency_ms_total {metrics['latency_ms_total']}"]
    return Response("\n".join(lines) + "\n", media_type="text/plain; version=0.0.4")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=PORT)
