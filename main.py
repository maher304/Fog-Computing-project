"""Collaborative FastAPI fog node with local cache, peer routing and registry discovery."""
import asyncio
import json
import logging
import os
import re
import secrets
import sqlite3
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional

import httpx
from dotenv import load_dotenv
from fastapi import BackgroundTasks, FastAPI, Header, HTTPException, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.trustedhost import TrustedHostMiddleware
from pydantic import BaseModel, ConfigDict, Field

try:
    import psutil
except ImportError:
    psutil = None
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

load_dotenv()
NODE_ID = os.getenv("NODE_ID", os.getenv("NODE_NAME", "FOG-SOUTH")).strip()
NODE_NAME = os.getenv("NODE_NAME", "Fog South").strip()
NODE_REGION = os.getenv("NODE_REGION", "SOUTH").strip()
NODE_ENDPOINT = os.getenv("NODE_ENDPOINT", "http://localhost:8000").rstrip("/")
PORT = int(os.getenv("NODE_PORT", "8000"))
STATIC_PEERS = [p.strip().rstrip("/") for p in os.getenv("PEER_URLS", os.getenv("PEER_URL", "")).split(",") if p.strip()]
PEER_TOKEN = os.getenv("PEER_TOKEN", "")
ADMIN_TOKEN = os.getenv("ADMIN_TOKEN", "")
REGISTRY_URL = os.getenv("REGISTRY_URL", "").rstrip("/")
REGISTRY_TOKEN = os.getenv("REGISTRY_TOKEN", "")
DATABASE_URL = os.getenv("DATABASE_URL", "")
DB_PATH = Path(os.getenv("SQLITE_PATH", str(Path(__file__).with_name("fog.db"))))
CACHE_TTL_SECONDS = int(os.getenv("CACHE_TTL_SECONDS", "3600"))
WARMUP_PRODUCTS = [p.strip() for p in os.getenv("WARMUP_PRODUCTS", "").split(",") if p.strip()]
PEER_TIMEOUT = float(os.getenv("PEER_TIMEOUT_SECONDS", "2"))
INVALIDATION_ENABLED = os.getenv("INVALIDATION_ENABLED", "true").lower() in {"1", "true", "yes", "on"}
INVALIDATION_TIMEOUT = float(os.getenv("INVALIDATION_TIMEOUT_SECONDS", "2"))
HEARTBEAT_INTERVAL = float(os.getenv("HEARTBEAT_INTERVAL_SECONDS", "5"))
NODE_TIMEOUT = float(os.getenv("NODE_TIMEOUT_SECONDS", "15"))
PEER_DISCOVERY = os.getenv("PEER_DISCOVERY", "static").lower()
PEER_REFRESH_INTERVAL = float(os.getenv("PEER_REFRESH_INTERVAL_SECONDS", "3"))
ROUTING_STRATEGY = os.getenv("ROUTING_STRATEGY", "LOCAL_FIRST").upper()
LOAD_BALANCER = os.getenv("LOAD_BALANCER", "least_loaded").lower()
BREAKER_FAILURE_THRESHOLD = int(os.getenv("BREAKER_FAILURE_THRESHOLD", "3"))
BREAKER_OPEN_SECONDS = float(os.getenv("BREAKER_OPEN_SECONDS", "10"))
BREAKER_MAX_OPEN_SECONDS = float(os.getenv("BREAKER_MAX_OPEN_SECONDS", "60"))
OVERLOAD_ACTIVE_REQUESTS = int(os.getenv("OVERLOAD_ACTIVE_REQUESTS", "20"))
OFFLOAD_MARGIN = float(os.getenv("OFFLOAD_MARGIN", "0.3"))
OFFLOAD_ENABLED = os.getenv("OFFLOAD_ENABLED", "true").lower() in {"1", "true", "yes", "on"}
ENABLE_LOAD_SIMULATION = os.getenv("ENABLE_LOAD_SIMULATION", "false").lower() in {"1", "true", "yes", "on"}
ENABLE_SIMULATION = os.getenv("ENABLE_SIMULATION", "false").lower() in {"1", "true", "yes", "on"}
ENVIRONMENT = os.getenv("ENVIRONMENT", "development").lower()

LOG = logging.getLogger("fog")
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(message)s")
metrics = {
    "requests": 0, "cache_hits": 0, "cache_misses": 0, "peer_requests": 0,
    "peer_failures": 0, "cloud_requests": 0, "active_requests": 0,
    "latency_ms_total": 0.0, "peer_queries_received": 0,
    "peer_query_cache_hits": 0, "peer_query_db_hits": 0,
    "invalidations_received": 0, "invalidations_sent": 0,
    "invalidations_failed": 0, "offloaded_requests": 0,
}
cache_client = None
cache_failure_logged = False
registry_available: Optional[bool] = None
registry_nodes: list[dict] = []
registry_snapshot_received = False
registry_task: Optional[asyncio.Task] = None
discovery_task: Optional[asyncio.Task] = None
_round_robin_index = 0
_simulated_loads: list[tuple[int, float]] = []
_simulated_failure_until = 0.0

# Breaker entries keyed by peer URL: state, consecutive_failures, retry_at, open_seconds, probe_inflight.
peer_breakers: dict[str, dict] = {}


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
        if DATABASE_URL:
            c.execute("SELECT pg_advisory_xact_lock(%s)", (5066065822548190277,))
        c.execute("CREATE TABLE IF NOT EXISTS products (id TEXT PRIMARY KEY, name TEXT NOT NULL, price REAL NOT NULL CHECK(price>=0), stock INTEGER NOT NULL CHECK(stock>=0))")
        c.execute("CREATE TABLE IF NOT EXISTS orders (id TEXT PRIMARY KEY, product_id TEXT NOT NULL, quantity INTEGER NOT NULL CHECK(quantity>0), status TEXT NOT NULL DEFAULT 'NEW')")
        products = [("P100", "Laptop", 1800, 5), ("P200", "Keyboard", 80, 12), ("P300", "Smartphone", 950, 7), ("P400", "Monitor", 320, 4), ("P500", "Mouse", 35, 20)]
        q = "%s" if DATABASE_URL else "?"
        for product in products:
            c.execute(f"INSERT INTO products(id,name,price,stock) VALUES ({q},{q},{q},{q}) ON CONFLICT(id) DO NOTHING", product)


def _disable_cache(error: Exception):
    global cache_client, cache_failure_logged
    cache_client = None
    if not cache_failure_logged:
        LOG.warning("Redis unavailable; using database/peer fallback (%s)", type(error).__name__)
        cache_failure_logged = True


def cache_get(key):
    if cache_client is None:
        return None
    try:
        value = cache_client.get(key)
        if not value:
            return None
        try:
            return json.loads(value)
        except (TypeError, ValueError):
            cache_delete(key)
            return None
    except Exception as exc:
        _disable_cache(exc)
        return None


def cache_set(key, value):
    if cache_client is None:
        return
    try:
        cache_client.setex(key, CACHE_TTL_SECONDS, json.dumps(value))
    except Exception as exc:
        _disable_cache(exc)


def cache_delete(key):
    if cache_client is None:
        return False
    try:
        return bool(cache_client.delete(key))
    except Exception as exc:
        _disable_cache(exc)
        return False


def warm_cache():
    if cache_client is None:
        return
    for product_id in WARMUP_PRODUCTS:
        try:
            product = product_row(product_id)
            if product:
                cache_set(f"product:{product_id}", product)
                LOG.info("Cache warm-up completed for node=%s", NODE_ID)
        except Exception as exc:
            LOG.warning("Cache warm-up skipped (%s)", type(exc).__name__)


def product_row(product_id):
    with db_connect() as c:
        row = c.execute("SELECT id,name,price,stock FROM products WHERE id=%s" % ("%s" if DATABASE_URL else "?"), (product_id,)).fetchone()
    return dict(row) if row else None


def db_products():
    with db_connect() as c:
        return [dict(row) for row in c.execute("SELECT id,name,price,stock FROM products ORDER BY id").fetchall()]


def require_token(actual, expected, label):
    if not expected or not secrets.compare_digest(actual or "", expected):
        raise HTTPException(status_code=401, detail=f"Invalid {label} credentials")


def require_admin(authorization: Optional[str]):
    value = authorization or ""
    require_token(value[7:] if value.startswith("Bearer ") else "", ADMIN_TOKEN, "admin")


def current_request_id(request: Request) -> str:
    return getattr(request.state, "request_id", None) or request.headers.get("X-Request-ID") or str(uuid.uuid4())


def local_load_score() -> float:
    cpu = psutil.cpu_percent(interval=None) if psutil else 0.0
    _simulated_loads[:] = [(count, until) for count, until in _simulated_loads if until > time.monotonic()]
    active = metrics["active_requests"] + sum(count for count, _ in _simulated_loads)
    denominator = max(1, OVERLOAD_ACTIVE_REQUESTS)
    return min(1.0, max(0.0, cpu / 100.0, active / denominator))


def local_active_requests() -> int:
    _simulated_loads[:] = [(count, until) for count, until in _simulated_loads if until > time.monotonic()]
    return metrics["active_requests"] + sum(count for count, _ in _simulated_loads)


def simulated_failure_active() -> bool:
    return time.monotonic() < _simulated_failure_until


def static_peer_id(url: str) -> str:
    return "FOG-NORTH" if NODE_ID == "FOG-SOUTH" else "FOG-SOUTH" if NODE_ID == "FOG-NORTH" else url


def get_active_peers() -> list[dict]:
    """Return online registry peers, or static endpoints when registry is unavailable/empty."""
    global registry_nodes, registry_snapshot_received
    if PEER_DISCOVERY == "registry" and registry_snapshot_received and registry_nodes:
        candidates = []
        for node in registry_nodes:
            if node.get("nodeId") == NODE_ID or node.get("status") != "ONLINE" or not node.get("endpoint"):
                continue
            candidates.append({"url": node["endpoint"].rstrip("/"), "nodeId": node["nodeId"], "registryStatus": node.get("status", "UNKNOWN"), "loadScore": float(node.get("loadScore") or 0)})
        return candidates
    return [{"url": url, "nodeId": static_peer_id(url), "registryStatus": "UNKNOWN", "loadScore": None} for url in STATIC_PEERS]


def get_known_peers() -> list[dict]:
    """Like active peers, but retain registry-offline entries for operator status."""
    if PEER_DISCOVERY == "registry" and registry_snapshot_received and registry_nodes:
        return [{"url": node.get("endpoint", "").rstrip("/"), "nodeId": node.get("nodeId", "unknown"), "registryStatus": node.get("status", "UNKNOWN"), "loadScore": node.get("loadScore")} for node in registry_nodes if node.get("nodeId") != NODE_ID and node.get("endpoint")]
    return [{"url": url, "nodeId": static_peer_id(url), "registryStatus": "UNKNOWN", "loadScore": None} for url in STATIC_PEERS]


def _breaker(peer_url: str) -> dict:
    return peer_breakers.setdefault(peer_url, {"state": "CLOSED", "failures": 0, "retry_at": 0.0, "open_seconds": BREAKER_OPEN_SECONDS, "probe_inflight": False})


def _set_breaker_state(peer_url: str, state: str):
    breaker = _breaker(peer_url)
    if breaker["state"] != state:
        LOG.info("Peer circuit state changed peer=%s state=%s", peer_url, state)
        breaker["state"] = state


def breaker_available(peer_url: str) -> bool:
    breaker = _breaker(peer_url)
    now = time.monotonic()
    if breaker["state"] == "OPEN":
        if now < breaker["retry_at"]:
            return False
        _set_breaker_state(peer_url, "HALF_OPEN")
        breaker["probe_inflight"] = False
    if breaker["state"] == "HALF_OPEN":
        if breaker["probe_inflight"]:
            return False
        breaker["probe_inflight"] = True
    return True


def breaker_success(peer_url: str):
    breaker = _breaker(peer_url)
    breaker["failures"] = 0
    breaker["open_seconds"] = BREAKER_OPEN_SECONDS
    breaker["probe_inflight"] = False
    _set_breaker_state(peer_url, "CLOSED")


def breaker_failure(peer_url: str):
    breaker = _breaker(peer_url)
    was_half_open = breaker["state"] == "HALF_OPEN"
    breaker["probe_inflight"] = False
    breaker["failures"] += 1
    if was_half_open:
        breaker["open_seconds"] = min(BREAKER_MAX_OPEN_SECONDS, max(BREAKER_OPEN_SECONDS, breaker["open_seconds"] * 2))
        breaker["retry_at"] = time.monotonic() + breaker["open_seconds"]
        _set_breaker_state(peer_url, "OPEN")
    elif breaker["failures"] >= BREAKER_FAILURE_THRESHOLD:
        breaker["open_seconds"] = min(max(BREAKER_OPEN_SECONDS, breaker["open_seconds"]), BREAKER_MAX_OPEN_SECONDS)
        breaker["retry_at"] = time.monotonic() + breaker["open_seconds"]
        _set_breaker_state(peer_url, "OPEN")
    metrics["peer_failures"] += 1


def ordered_peers(peers: list[dict]) -> list[dict]:
    global _round_robin_index
    healthy = [p for p in peers if _breaker(p["url"])["state"] != "OPEN" or time.monotonic() >= _breaker(p["url"])["retry_at"]]
    if LOAD_BALANCER == "least_loaded":
        return sorted(healthy, key=lambda p: p.get("loadScore") if p.get("loadScore") is not None else 1.0)
    if healthy:
        start = _round_robin_index % len(healthy)
        _round_robin_index += 1
        healthy = healthy[start:] + healthy[:start]
    return healthy


async def query_peer(peer: dict, product_id: str, request_id: str):
    peer_url = peer["url"]
    if not breaker_available(peer_url):
        return "SKIPPED", None, None
    metrics["peer_requests"] += 1
    body = {"requestId": request_id, "originNodeId": NODE_ID, "targetNodeId": peer.get("nodeId", ""), "resourceType": "product", "resourceId": product_id, "hopCount": 1, "visitedNodes": [NODE_ID]}
    try:
        async with httpx.AsyncClient(timeout=PEER_TIMEOUT) as client:
            response = await client.post(peer_url + "/internal/peer/query", json=body, headers={"X-Request-ID": request_id, "Authorization": f"Bearer {PEER_TOKEN}"})
        if response.status_code != 200:
            breaker_failure(peer_url)
            return "FAILED", None, None
        payload = response.json()
        if not isinstance(payload, dict) or not isinstance(payload.get("found"), bool):
            breaker_failure(peer_url)
            return "FAILED", None, None
        # A valid found:false is a successful peer response, not a circuit failure.
        breaker_success(peer_url)
        if not payload["found"]:
            return "NOT_FOUND", None, None
        product = ProductInput(**payload.get("product", {})).model_dump()
        source = "PEER_CACHE" if payload.get("servedFrom") == "CACHE" else "PEER_DATABASE"
        return source, product, peer.get("nodeId") or payload.get("nodeId") or static_peer_id(peer_url)
    except asyncio.CancelledError:
        breaker_failure(peer_url)
        raise
    except (httpx.HTTPError, ValueError, TypeError, KeyError):
        breaker_failure(peer_url)
        return "FAILED", None, None


async def retrieve(product_id: str, request_id: str):
    peers = ordered_peers(get_active_peers())
    local_score = local_load_score()

    # Overloaded nodes can delegate even a locally cached read when a peer is substantially less loaded.
    if OFFLOAD_ENABLED and local_score >= 1.0 and peers:
        candidates = [p for p in peers if p.get("registryStatus") != "OFFLINE" and p.get("loadScore") is not None and p.get("loadScore") <= local_score - OFFLOAD_MARGIN]
        if candidates:
            candidates.sort(key=lambda p: p.get("loadScore", 1.0))
            source, product, peer_id = await query_peer(candidates[0], product_id, request_id)
            if product is not None:
                cache_set(f"product:{product_id}", product)
                metrics["offloaded_requests"] += 1
                return product, source, peer_id, True

    key = f"product:{product_id}"
    cached = cache_get(key)
    if cached is not None:
        metrics["cache_hits"] += 1
        return cached, "LOCAL_CACHE", None, False
    metrics["cache_misses"] += 1

    if ROUTING_STRATEGY != "CLOUD_FIRST":
        for peer in peers:
            if peer.get("registryStatus") == "OFFLINE":
                continue
            source, product, peer_id = await query_peer(peer, product_id, request_id)
            if product is not None:
                cache_set(key, product)
                return product, source, peer_id, False

    if not DATABASE_URL:
        try:
            product = await asyncio.to_thread(product_row, product_id)
        except Exception as exc:
            LOG.error("Local database lookup failed (%s)", type(exc).__name__)
            raise HTTPException(503, "Local database unavailable")
        if product:
            cache_set(key, product)
            return product, "LOCAL_SERVICE", None, False
        return None, "NOT_FOUND", None, False

    metrics["cloud_requests"] += 1
    try:
        product = await asyncio.to_thread(product_row, product_id)
    except Exception as exc:
        LOG.error("Authoritative database lookup failed (%s)", type(exc).__name__)
        raise HTTPException(503, "Authoritative database unavailable")
    if product:
        cache_set(key, product)
        return product, "CLOUD", None, False
    return None, "NOT_FOUND", None, False


async def _invalidate_one(peer: dict, product_id: str, request_id: str, action: str):
    metrics["invalidations_sent"] += 1
    try:
        async with httpx.AsyncClient(timeout=INVALIDATION_TIMEOUT) as client:
            response = await client.post(
                peer["url"] + "/internal/peer/invalidate",
                json={"requestId": request_id, "originNodeId": NODE_ID, "resourceType": "product", "resourceId": product_id, "action": action},
                headers={"X-Request-ID": request_id, "Authorization": f"Bearer {PEER_TOKEN}"},
            )
        response.raise_for_status()
    except Exception as exc:
        metrics["invalidations_failed"] += 1
        LOG.warning("Peer cache invalidation failed peer=%s product=%s error=%s", peer.get("nodeId", "unknown"), product_id, type(exc).__name__)


async def broadcast_invalidation(product_id: str, request_id: str, action: str):
    if not INVALIDATION_ENABLED:
        return
    peers = get_active_peers()
    await asyncio.gather(*(_invalidate_one(peer, product_id, request_id, action) for peer in peers), return_exceptions=True)


async def send_heartbeat():
    global registry_available
    if not REGISTRY_URL or simulated_failure_active():
        return False
    cpu = psutil.cpu_percent(interval=None) if psutil else 0.0
    memory = psutil.virtual_memory().percent if psutil else 0.0
    cache_degraded = bool(os.getenv("REDIS_URL")) and cache_client is None
    payload = {"nodeId": NODE_ID, "name": NODE_NAME, "region": NODE_REGION, "endpoint": NODE_ENDPOINT, "status": "DEGRADED" if cache_degraded else "ONLINE", "activeRequests": local_active_requests(), "cpuUsage": cpu, "memoryUsage": memory, "loadScore": local_load_score(), "lastHeartbeat": time.time(), "version": "1.0.0", "lastError": "redis_unavailable" if cache_degraded else None}
    try:
        async with httpx.AsyncClient(timeout=3) as client:
            response = await client.post(REGISTRY_URL + "/api/nodes/heartbeat", json=payload, headers={"Authorization": f"Bearer {REGISTRY_TOKEN}"})
        response.raise_for_status()
        if registry_available is False:
            LOG.info("Control-plane registry connection recovered")
        registry_available = True
        return True
    except Exception as exc:
        if registry_available is not False:
            LOG.warning("Control-plane registry unavailable (%s)", type(exc).__name__)
        registry_available = False
        return False


async def heartbeat_loop():
    while True:
        await send_heartbeat()
        await asyncio.sleep(max(1.0, HEARTBEAT_INTERVAL))


async def refresh_registry_peers():
    global registry_nodes, registry_snapshot_received, registry_available
    if not REGISTRY_URL:
        return False
    try:
        async with httpx.AsyncClient(timeout=3) as client:
            response = await client.get(REGISTRY_URL + "/api/nodes", headers={"Authorization": f"Bearer {REGISTRY_TOKEN}"})
        response.raise_for_status()
        payload = response.json()
        nodes = payload.get("nodes", []) if isinstance(payload, dict) else []
        if not isinstance(nodes, list):
            raise ValueError("invalid registry node list")
        registry_nodes = [node for node in nodes if isinstance(node, dict)]
        registry_snapshot_received = True
        # Let registry health participate in breaker/recovery state without
        # counting the skipped offline peer as an HTTP request failure.
        for node in registry_nodes:
            if node.get("nodeId") == NODE_ID or not node.get("endpoint") or node.get("status") != "OFFLINE":
                continue
            peer_url = node["endpoint"].rstrip("/")
            breaker = _breaker(peer_url)
            if breaker["state"] == "CLOSED":
                breaker["failures"] = max(breaker["failures"], BREAKER_FAILURE_THRESHOLD)
                breaker["open_seconds"] = max(BREAKER_OPEN_SECONDS, breaker["open_seconds"])
                breaker["retry_at"] = time.monotonic() + breaker["open_seconds"]
                _set_breaker_state(peer_url, "OPEN")
            elif breaker["state"] == "HALF_OPEN":
                breaker["probe_inflight"] = False
                breaker["retry_at"] = time.monotonic() + breaker["open_seconds"]
                _set_breaker_state(peer_url, "OPEN")
        if registry_available is False:
            LOG.info("Peer discovery registry connection recovered")
        registry_available = True
        return True
    except Exception as exc:
        if registry_available is not False:
            LOG.warning("Peer discovery registry unavailable (%s)", type(exc).__name__)
        registry_available = False
        return False


async def discovery_loop():
    while True:
        await refresh_registry_peers()
        await asyncio.sleep(max(1.0, PEER_REFRESH_INTERVAL))


@asynccontextmanager
async def lifespan(app: FastAPI):
    global cache_client, cache_failure_logged, registry_task, discovery_task
    if ENVIRONMENT == "production":
        if len(PEER_TOKEN) < 32 or len(ADMIN_TOKEN) < 32 or len(REGISTRY_TOKEN) < 32:
            raise RuntimeError("Peer, admin and registry tokens must each contain at least 32 characters in production")
        if not DATABASE_URL:
            raise RuntimeError("DATABASE_URL (central PostgreSQL) is required in production")
        if "*" in os.getenv("ALLOWED_HOSTS", "*") or "*" in os.getenv("CORS_ORIGINS", "*"):
            raise RuntimeError("Set restrictive ALLOWED_HOSTS and CORS_ORIGINS in production")
    if ENVIRONMENT == "production" and ENABLE_LOAD_SIMULATION:
        raise RuntimeError("ENABLE_LOAD_SIMULATION is forbidden in production")
    if ENVIRONMENT == "production" and ENABLE_SIMULATION:
        raise RuntimeError("ENABLE_SIMULATION is forbidden in production")
    await asyncio.to_thread(initialize_database)
    redis_url = os.getenv("REDIS_URL", "")
    if redis_url and redis:
        try:
            cache_client = redis.Redis.from_url(redis_url, decode_responses=True, socket_connect_timeout=2, socket_timeout=2)
            await asyncio.to_thread(cache_client.ping)
            await asyncio.to_thread(warm_cache)
            cache_failure_logged = False
        except Exception as exc:
            _disable_cache(exc)
    elif redis_url:
        LOG.warning("REDIS_URL configured but redis package is unavailable; caching disabled")
    if REGISTRY_URL:
        registry_task = asyncio.create_task(heartbeat_loop(), name="fog-heartbeats")
        if PEER_DISCOVERY == "registry":
            discovery_task = asyncio.create_task(discovery_loop(), name="fog-peer-discovery")
    yield
    for task in (registry_task, discovery_task):
        if task:
            task.cancel()
    for task in (registry_task, discovery_task):
        if task:
            try:
                await task
            except asyncio.CancelledError:
                pass
    registry_task = discovery_task = None
    if cache_client:
        try:
            cache_client.close()
        except Exception:
            pass


app = FastAPI(title=f"Collaborative Fog Node: {NODE_ID}", version="1.1.0", lifespan=lifespan)
app.add_middleware(TrustedHostMiddleware, allowed_hosts=[part.strip() for part in os.getenv("ALLOWED_HOSTS", "*").split(",")])
app.add_middleware(CORSMiddleware, allow_origins=[part.strip() for part in os.getenv("CORS_ORIGINS", "*").split(",")], allow_methods=["GET", "POST", "PUT", "DELETE"], allow_headers=["Authorization", "Content-Type", "X-Request-ID"])


@app.middleware("http")
async def observe(request: Request, call_next):
    request_id = request.headers.get("X-Request-ID") or str(uuid.uuid4())
    request.state.request_id = request_id
    start = time.perf_counter()
    metrics["requests"] += 1
    metrics["active_requests"] += 1
    try:
        response = await call_next(request)
        response.headers["X-Request-ID"] = request_id
        return response
    finally:
        metrics["active_requests"] -= 1
        elapsed = (time.perf_counter() - start) * 1000
        metrics["latency_ms_total"] += elapsed
        LOG.info(json.dumps({"requestId": request_id, "nodeId": NODE_ID, "route": request.url.path, "latencyMs": round(elapsed, 2)}))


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
    resourceId: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_-]+$")
    hopCount: int = Field(ge=0, le=1)
    visitedNodes: list[str] = Field(max_length=8)


class InvalidateRequest(BaseModel):
    requestId: str = Field(min_length=1, max_length=100)
    originNodeId: str = Field(min_length=1, max_length=100)
    resourceType: str = Field(pattern="^product$")
    resourceId: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_-]+$")
    action: str = Field(pattern="^(UPDATE|DELETE)$")


class SimulateLoadRequest(BaseModel):
    extraActiveRequests: int = Field(ge=0, le=1000)
    durationSeconds: int = Field(ge=1, le=600)


class SimulateFailureRequest(BaseModel):
    durationSeconds: int = Field(ge=1, le=120)
    mode: str = Field(pattern="^unreachable$")


@app.get("/")
def home():
    return {"nodeId": NODE_ID, "name": NODE_NAME, "region": NODE_REGION, "peerCount": len(get_active_peers()), "routingStrategy": ROUTING_STRATEGY}


@app.get("/health")
def health():
    return {"nodeId": NODE_ID, "status": "ONLINE", "redis": cache_client is not None, "database": "postgresql" if DATABASE_URL else "sqlite-development", "simulatedFailure": simulated_failure_active()}


@app.get("/api/products", summary="List products")
async def list_products():
    try:
        products = await asyncio.to_thread(db_products)
    except Exception as exc:
        LOG.error("Product listing failed (%s)", type(exc).__name__)
        raise HTTPException(503, "Database unavailable")
    return {"nodeId": NODE_ID, "products": products}


@app.get("/api/products/{product_id}", summary="Get product through cache, peers and database")
async def get_product(product_id: str, request: Request):
    request_id = current_request_id(request)
    product, source, peer_id, offloaded = await retrieve(product_id, request_id)
    if not product:
        raise HTTPException(404, detail={"message": "Product not found", "requestId": request_id, "source": source})
    return {"found": True, "nodeId": NODE_ID, "source": source, "peerId": peer_id, "requestId": request_id, "offloaded": offloaded, "product": product}


@app.post("/internal/peer/query")
async def peer_query(body: PeerQuery, authorization: Optional[str] = Header(default=None)):
    require_token(authorization[7:] if authorization and authorization.startswith("Bearer ") else "", PEER_TOKEN, "peer")
    if simulated_failure_active():
        raise HTTPException(503, "Peer query unavailable during simulated failure")
    if body.targetNodeId and body.targetNodeId != NODE_ID:
        raise HTTPException(400, "Request targets another node")
    if NODE_ID in body.visitedNodes or body.hopCount > 1:
        raise HTTPException(508, "Forwarding loop or hop limit reached")
    metrics["peer_queries_received"] += 1
    cached = cache_get(f"product:{body.resourceId}")
    if cached is not None:
        metrics["peer_query_cache_hits"] += 1
        return {"found": True, "nodeId": NODE_ID, "requestId": body.requestId, "servedFrom": "CACHE", "product": cached}
    try:
        product = await asyncio.to_thread(product_row, body.resourceId)
    except Exception as exc:
        LOG.warning("Peer database lookup failed (%s)", type(exc).__name__)
        raise HTTPException(503, "Peer database unavailable")
    if product:
        metrics["peer_query_db_hits"] += 1
    return {"found": bool(product), "nodeId": NODE_ID, "requestId": body.requestId, "servedFrom": "DATABASE", "product": product}


@app.post("/internal/peer/invalidate")
def peer_invalidate(body: InvalidateRequest, authorization: Optional[str] = Header(default=None)):
    require_token(authorization[7:] if authorization and authorization.startswith("Bearer ") else "", PEER_TOKEN, "peer")
    if simulated_failure_active():
        raise HTTPException(503, "Peer invalidation unavailable during simulated failure")
    removed = cache_delete(f"product:{body.resourceId}")
    metrics["invalidations_received"] += 1
    return {"nodeId": NODE_ID, "requestId": body.requestId, "deleted": removed}


# Backward-compatible alias for the preceding development iteration.
@app.post("/internal/cache/invalidate", include_in_schema=False)
def legacy_peer_invalidate(body: dict, authorization: Optional[str] = Header(default=None)):
    require_token(authorization[7:] if authorization and authorization.startswith("Bearer ") else "", PEER_TOKEN, "peer")
    product_id = body.get("productId", "")
    if not isinstance(product_id, str) or not product_id:
        raise HTTPException(422, "productId is required")
    removed = cache_delete(f"product:{product_id}")
    metrics["invalidations_received"] += 1
    return {"invalidated": True, "productId": product_id, "removed": removed}


async def _persist_product(product: ProductInput, insert: bool):
    def write():
        with db_connect() as c:
            q = "%s" if DATABASE_URL else "?"
            if insert:
                c.execute(f"INSERT INTO products(id,name,price,stock) VALUES ({q},{q},{q},{q}) ON CONFLICT(id) DO UPDATE SET name=excluded.name,price=excluded.price,stock=excluded.stock", (product.id, product.name, product.price, product.stock))
            else:
                c.execute(f"UPDATE products SET name={q},price={q},stock={q} WHERE id={q}", (product.name, product.price, product.stock, product.id))
    await asyncio.to_thread(write)


@app.post("/api/products", status_code=201, summary="Create product")
async def create_product(product: ProductInput, request: Request, background_tasks: BackgroundTasks, authorization: Optional[str] = Header(default=None, description="Bearer ADMIN_TOKEN")):
    require_admin(authorization)
    try:
        await _persist_product(product, insert=True)
    except Exception as exc:
        LOG.error("Product create failed (%s)", type(exc).__name__)
        raise HTTPException(503, "Database write failed")
    cache_delete(f"product:{product.id}")
    background_tasks.add_task(broadcast_invalidation, product.id, current_request_id(request), "UPDATE")
    return {"nodeId": NODE_ID, "product": product.model_dump(), "invalidationQueued": INVALIDATION_ENABLED}


@app.put("/api/products/{product_id}", summary="Update product")
async def update_product(product_id: str, product: ProductInput, request: Request, background_tasks: BackgroundTasks, authorization: Optional[str] = Header(default=None, description="Bearer ADMIN_TOKEN")):
    require_admin(authorization)
    if product.id != product_id:
        raise HTTPException(400, "Path and body product IDs must match")
    try:
        exists = await asyncio.to_thread(product_row, product_id)
        if not exists:
            raise HTTPException(404, "Product not found")
        await _persist_product(product, insert=False)
    except HTTPException:
        raise
    except Exception as exc:
        LOG.error("Product update failed (%s)", type(exc).__name__)
        raise HTTPException(503, "Database write failed")
    cache_delete(f"product:{product.id}")
    background_tasks.add_task(broadcast_invalidation, product.id, current_request_id(request), "UPDATE")
    return {"nodeId": NODE_ID, "product": product.model_dump(), "invalidationQueued": INVALIDATION_ENABLED}


@app.delete("/api/products/{product_id}", summary="Delete product")
async def delete_product(product_id: str, request: Request, background_tasks: BackgroundTasks, authorization: Optional[str] = Header(default=None, description="Bearer ADMIN_TOKEN")):
    require_admin(authorization)
    try:
        exists = await asyncio.to_thread(product_row, product_id)
        if not exists:
            raise HTTPException(404, "Product not found")
        def write_delete():
            with db_connect() as c:
                c.execute("DELETE FROM products WHERE id=%s" % ("%s" if DATABASE_URL else "?"), (product_id,))
        await asyncio.to_thread(write_delete)
    except HTTPException:
        raise
    except Exception as exc:
        LOG.error("Product delete failed (%s)", type(exc).__name__)
        raise HTTPException(503, "Database write failed")
    cache_delete(f"product:{product_id}")
    background_tasks.add_task(broadcast_invalidation, product_id, current_request_id(request), "DELETE")
    return {"deleted": True, "productId": product_id, "invalidationQueued": INVALIDATION_ENABLED}


@app.get("/api/orders")
async def list_orders():
    def read():
        with db_connect() as c:
            return [dict(row) for row in c.execute("SELECT id,product_id,quantity,status FROM orders ORDER BY id").fetchall()]
    try:
        return {"orders": await asyncio.to_thread(read)}
    except Exception:
        raise HTTPException(503, "Database unavailable")


@app.get("/api/orders/{order_id}")
async def get_order(order_id: str):
    def read():
        with db_connect() as c:
            row = c.execute("SELECT id,product_id,quantity,status FROM orders WHERE id=%s" % ("%s" if DATABASE_URL else "?"), (order_id,)).fetchone()
            return dict(row) if row else None
    try:
        order = await asyncio.to_thread(read)
    except Exception:
        raise HTTPException(503, "Database unavailable")
    if not order:
        raise HTTPException(404, "Order not found")
    return order


@app.post("/internal/heartbeat")
async def heartbeat(authorization: Optional[str] = Header(default=None)):
    require_token(authorization[7:] if authorization and authorization.startswith("Bearer ") else "", PEER_TOKEN, "peer")
    return {"registered": await send_heartbeat()}


@app.get("/api/peers")
def peers_status(authorization: Optional[str] = Header(default=None, description="Bearer ADMIN_TOKEN")):
    require_admin(authorization)
    now = time.monotonic()
    result = []
    for peer in get_known_peers():
        state = _breaker(peer["url"])
        visible_state = "HALF_OPEN" if state["state"] == "OPEN" and state["retry_at"] <= now else state["state"]
        result.append({"url": peer["url"], "nodeId": peer["nodeId"], "circuitState": visible_state, "consecutiveFailures": state["failures"], "secondsUntilRetry": max(0, round(state["retry_at"] - now, 1)) if state["state"] == "OPEN" else 0, "registryStatus": peer["registryStatus"], "loadScore": peer["loadScore"]})
    return {"peers": result}


@app.post("/api/admin/simulate-load")
def simulate_load(body: SimulateLoadRequest, authorization: Optional[str] = Header(default=None, description="Bearer ADMIN_TOKEN")):
    require_admin(authorization)
    if not ENABLE_SIMULATION or not ENABLE_LOAD_SIMULATION:
        raise HTTPException(404, "Load simulation is disabled")
    _simulated_loads.append((body.extraActiveRequests, time.monotonic() + body.durationSeconds))
    return {"nodeId": NODE_ID, "simulatedExtraActiveRequests": body.extraActiveRequests, "durationSeconds": body.durationSeconds, "loadScore": local_load_score()}


def require_simulation_admin(authorization: Optional[str]):
    require_admin(authorization)
    if not ENABLE_SIMULATION:
        raise HTTPException(404, "Simulation tools are disabled")


@app.delete("/api/admin/cache/{product_id}")
def admin_delete_product_cache(product_id: str, authorization: Optional[str] = Header(default=None, description="Bearer ADMIN_TOKEN")):
    require_simulation_admin(authorization)
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", product_id):
        raise HTTPException(422, "Invalid product ID")
    if cache_client is None:
        return {"nodeId": NODE_ID, "deleted": 0, "status": "redis unavailable"}
    deleted = cache_delete(f"product:{product_id}")
    return {"nodeId": NODE_ID, "deleted": int(deleted), "status": "ok" if cache_client is not None else "redis unavailable"}


@app.delete("/api/admin/cache")
def admin_clear_product_cache(authorization: Optional[str] = Header(default=None, description="Bearer ADMIN_TOKEN")):
    require_simulation_admin(authorization)
    if cache_client is None:
        return {"nodeId": NODE_ID, "deleted": 0, "status": "redis unavailable"}
    try:
        keys = list(cache_client.scan_iter(match="product:*"))
        deleted = 0
        for offset in range(0, len(keys), 500):
            deleted += int(cache_client.delete(*keys[offset:offset + 500]) or 0)
        return {"nodeId": NODE_ID, "deleted": deleted, "status": "ok"}
    except Exception as exc:
        _disable_cache(exc)
        return {"nodeId": NODE_ID, "deleted": 0, "status": "redis unavailable"}


@app.post("/api/admin/simulate-failure")
def admin_simulate_failure(body: SimulateFailureRequest, authorization: Optional[str] = Header(default=None, description="Bearer ADMIN_TOKEN")):
    global _simulated_failure_until
    require_simulation_admin(authorization)
    _simulated_failure_until = time.monotonic() + body.durationSeconds
    return {"nodeId": NODE_ID, "simulatedFailure": True, "mode": body.mode, "durationSeconds": body.durationSeconds}


@app.delete("/api/admin/simulate-failure")
def admin_cancel_simulated_failure(authorization: Optional[str] = Header(default=None, description="Bearer ADMIN_TOKEN")):
    global _simulated_failure_until
    require_simulation_admin(authorization)
    _simulated_failure_until = 0.0
    return {"nodeId": NODE_ID, "simulatedFailure": False}


@app.delete("/api/admin/simulation")
def reset_simulation(authorization: Optional[str] = Header(default=None, description="Bearer ADMIN_TOKEN")):
    global _simulated_failure_until
    require_simulation_admin(authorization)
    _simulated_failure_until = 0.0
    _simulated_loads.clear()
    return {"nodeId": NODE_ID, "simulatedFailure": False, "simulatedLoad": 0}


@app.get("/api/admin/state")
def admin_state(authorization: Optional[str] = Header(default=None, description="Bearer ADMIN_TOKEN")):
    require_simulation_admin(authorization)
    cpu = psutil.cpu_percent(interval=None) if psutil else None
    memory = psutil.virtual_memory().percent if psutil else None
    return {
        "nodeId": NODE_ID,
        "loadScore": local_load_score(),
        "activeRequests": local_active_requests(),
        "cpuUsage": cpu,
        "memoryUsage": memory,
        "simulatedFailure": simulated_failure_active(),
        "simulatedLoad": sum(count for count, until in _simulated_loads if until > time.monotonic()),
        "metrics": {key: metrics[key] for key in ("cache_hits", "cache_misses", "peer_requests", "peer_failures", "cloud_requests", "offloaded_requests", "invalidations_sent", "invalidations_received", "peer_queries_received")},
        "peers": [{"nodeId": peer["nodeId"], "circuitState": "HALF_OPEN" if _breaker(peer["url"])["state"] == "OPEN" and _breaker(peer["url"])["retry_at"] <= time.monotonic() else _breaker(peer["url"])["state"], "registryStatus": peer["registryStatus"], "loadScore": peer["loadScore"]} for peer in get_known_peers()],
    }


@app.get("/metrics")
def prometheus_metrics():
    total = metrics["cache_hits"] + metrics["cache_misses"]
    ratio = metrics["cache_hits"] / total if total else 0
    lines = [f'fog_node_info{{node_id="{NODE_ID}",region="{NODE_REGION}"}} 1']
    metric_names = {"requests": "fog_requests_total", "cache_hits": "fog_cache_hits_total", "cache_misses": "fog_cache_misses_total", "peer_requests": "fog_peer_requests_total", "peer_failures": "fog_peer_failures_total", "cloud_requests": "fog_cloud_requests_total", "active_requests": "fog_active_requests_total", "peer_queries_received": "fog_peer_queries_received_total", "peer_query_cache_hits": "fog_peer_query_cache_hits_total", "peer_query_db_hits": "fog_peer_query_db_hits_total", "invalidations_received": "fog_invalidations_received_total", "invalidations_sent": "fog_invalidations_sent_total", "invalidations_failed": "fog_invalidations_failed_total", "offloaded_requests": "fog_offloaded_requests_total"}
    lines.extend(f"{name} {metrics[key]}" for key, name in metric_names.items())
    lines.extend([f"fog_cache_hit_ratio {ratio}", f"fog_request_latency_ms_total {metrics['latency_ms_total']}", f"fog_node_load_score {local_load_score()}"])
    for peer in get_known_peers():
        breaker = _breaker(peer["url"])
        value = {"CLOSED": 0, "HALF_OPEN": 1, "OPEN": 2}[breaker["state"]]
        label = peer["nodeId"].replace('\\', '_').replace('"', '_')
        lines.append(f'fog_peer_circuit_state{{peer="{label}"}} {value}')
    return Response("\n".join(lines) + "\n", media_type="text/plain; version=0.0.4")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=PORT)
