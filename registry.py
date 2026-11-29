"""Control-plane heartbeat registry and dependency-free node dashboard."""
import asyncio
import html
import os
import secrets
import sqlite3
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Literal, Optional

from dotenv import load_dotenv
import httpx
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field

load_dotenv()
TOKEN = os.getenv("REGISTRY_TOKEN", "")
PATH = Path(os.getenv("REGISTRY_DB", "/data/registry.db"))
TIMEOUT = int(os.getenv("NODE_TIMEOUT_SECONDS", "15"))
ENVIRONMENT = os.getenv("ENVIRONMENT", "development").lower()
ENABLE_SIMULATION = os.getenv("ENABLE_SIMULATION", "false").lower() in {"1", "true", "yes", "on"}
ADMIN_TOKEN = os.getenv("ADMIN_TOKEN", "")
SOUTH_IP = os.getenv("SOUTH_IP", "localhost")
NORTH_IP = os.getenv("NORTH_IP", "localhost")
SIM_SOUTH_URL = os.getenv("SIM_SOUTH_URL", "http://south:8000").rstrip("/")
SIM_NORTH_URL = os.getenv("SIM_NORTH_URL", f"http://{NORTH_IP}:8001").rstrip("/")
SIM_STEP_TIMEOUT = float(os.getenv("SIM_STEP_TIMEOUT_SECONDS", "8"))
HEARTBEAT_INTERVAL = float(os.getenv("HEARTBEAT_INTERVAL_SECONDS", "5"))
BREAKER_MAX_OPEN_SECONDS = float(os.getenv("BREAKER_MAX_OPEN_SECONDS", "60"))
SIM_NODE_URLS = {"SOUTH": SIM_SOUTH_URL, "NORTH": SIM_NORTH_URL}
SCENARIOS = {"a_peer_cache", "b_invalidation", "c_heartbeat", "d_failover", "e_load", "full"}
simulation_lock = asyncio.Lock()
simulation_runs: dict[str, dict[str, Any]] = {}
active_simulation_task: Optional[asyncio.Task] = None


@asynccontextmanager
async def lifespan(app):
    if ENVIRONMENT == "production" and ENABLE_SIMULATION:
        raise RuntimeError("ENABLE_SIMULATION is forbidden in production")
    PATH.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(PATH) as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS nodes(node_id TEXT PRIMARY KEY,name TEXT,region TEXT,endpoint TEXT,status TEXT,cpu_usage REAL,memory_usage REAL,active_requests INTEGER,last_heartbeat REAL,version TEXT)")
        # Preserve existing registry records and evolve older databases in place.
        existing = {row[1] for row in conn.execute("PRAGMA table_info(nodes)").fetchall()}
        migrations = {"load_score": "REAL", "last_error": "TEXT"}
        for column, sql_type in migrations.items():
            if column not in existing:
                conn.execute(f"ALTER TABLE nodes ADD COLUMN {column} {sql_type}")
    yield


app = FastAPI(title="Fog Control Plane Registry", lifespan=lifespan)


class NodeHeartbeat(BaseModel):
    nodeId: str = Field(min_length=1, max_length=100)
    name: str = Field(min_length=1, max_length=200)
    region: str = Field(min_length=1, max_length=100)
    endpoint: str = Field(min_length=1, max_length=500)
    status: Literal["ONLINE", "DEGRADED", "RECOVERING"] = "ONLINE"
    cpuUsage: Optional[float] = Field(default=None, ge=0, le=100)
    memoryUsage: Optional[float] = Field(default=None, ge=0, le=100)
    activeRequests: int = Field(default=0, ge=0)
    loadScore: float = Field(default=0, ge=0, le=1)
    lastHeartbeat: float
    version: str = "unknown"
    lastError: Optional[str] = None


def authorize(value: Optional[str]):
    supplied = value[7:] if value and value.startswith("Bearer ") else ""
    if not TOKEN or not secrets.compare_digest(supplied, TOKEN):
        raise HTTPException(401, "Invalid registry credentials")


@app.post("/api/nodes/heartbeat")
def heartbeat(node: NodeHeartbeat, authorization: Optional[str] = Header(default=None)):
    authorize(authorization)
    now = time.time()
    with sqlite3.connect(PATH) as conn:
        previous = conn.execute("SELECT status,last_heartbeat FROM nodes WHERE node_id=?", (node.nodeId,)).fetchone()
        if previous and now - (previous[1] or 0) > TIMEOUT:
            accepted_status = "RECOVERING"
        elif previous and previous[0] == "RECOVERING":
            accepted_status = "DEGRADED" if node.status == "DEGRADED" else "ONLINE"
        else:
            accepted_status = node.status
        conn.execute("""
            INSERT INTO nodes(node_id,name,region,endpoint,status,cpu_usage,memory_usage,active_requests,last_heartbeat,version,load_score,last_error)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(node_id) DO UPDATE SET
              name=excluded.name, region=excluded.region, endpoint=excluded.endpoint,
              status='ONLINE', cpu_usage=excluded.cpu_usage, memory_usage=excluded.memory_usage,
              active_requests=excluded.active_requests, last_heartbeat=excluded.last_heartbeat,
              version=excluded.version, load_score=excluded.load_score, last_error=excluded.last_error
        """, (node.nodeId, node.name, node.region, node.endpoint, accepted_status, node.cpuUsage, node.memoryUsage,
              node.activeRequests, now, node.version, node.loadScore, node.lastError))
    return {"accepted": True, "nodeId": node.nodeId}


@app.get("/health")
def health():
    return {"status": "ONLINE"}


@app.get("/api/nodes")
def nodes(authorization: Optional[str] = Header(default=None)):
    authorize(authorization)
    with sqlite3.connect(PATH) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute("SELECT * FROM nodes ORDER BY node_id").fetchall()
    now = time.time()
    result = []
    for row in rows:
        item = dict(row)
        status = item["status"] if now - (item["last_heartbeat"] or 0) <= TIMEOUT else "OFFLINE"
        result.append({
            "nodeId": item["node_id"], "name": item["name"], "region": item["region"],
            "endpoint": item["endpoint"], "status": status, "cpuUsage": item["cpu_usage"],
            "memoryUsage": item["memory_usage"], "activeRequests": item["active_requests"],
            "loadScore": item.get("load_score") or 0, "lastHeartbeat": item["last_heartbeat"],
            "version": item["version"], "lastError": item.get("last_error"),
        })
    return {"nodes": result, "nodeTimeoutSeconds": TIMEOUT}


class SimulationRequest(BaseModel):
    scenario: Literal["a_peer_cache", "b_invalidation", "c_heartbeat", "d_failover", "e_load", "full"]
    productId: Optional[str] = Field(default=None, min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_-]+$")


def _require_simulation():
    if not ENABLE_SIMULATION:
        raise HTTPException(404, "Simulation is disabled")


async def _node_request(node: str, method: str, path: str, body: Optional[dict] = None) -> dict:
    url = SIM_NODE_URLS[node] + path
    headers = {"Authorization": f"Bearer {ADMIN_TOKEN}"}
    try:
        async with httpx.AsyncClient(timeout=SIM_STEP_TIMEOUT) as client:
            response = await client.request(method, url, json=body, headers=headers)
        try:
            result = response.json()
        except ValueError:
            result = {"text": response.text[:300]}
        return {"httpStatus": response.status_code, "body": result}
    except Exception as exc:
        return {"httpStatus": 0, "error": type(exc).__name__}


async def _registry_nodes_snapshot() -> dict:
    try:
        return await asyncio.to_thread(nodes, f"Bearer {TOKEN}")
    except Exception as exc:
        return {"nodes": [], "error": type(exc).__name__}


async def _run_step(run: dict, title: str, description: dict, expected: str, action, validate):
    started_at = time.time()
    started = time.perf_counter()
    try:
        obtained = await action()
        success = bool(validate(obtained))
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        obtained = {"error": type(exc).__name__}
        success = False
    step = {
        "number": len(run["steps"]) + 1,
        "title": title,
        "description": description,
        "expected": expected,
        "obtained": obtained,
        "success": success,
        "durationMs": round((time.perf_counter() - started) * 1000, 2),
        "timestamp": started_at,
    }
    run["steps"].append(step)
    run["updatedAt"] = time.time()
    run["successCount"] = sum(1 for item in run["steps"] if item["success"])
    return success, obtained


async def _prerequisites(run: dict, label: str) -> bool:
    health = await asyncio.gather(_node_request("SOUTH", "GET", "/health"), _node_request("NORTH", "GET", "/health"))
    snapshot = await _registry_nodes_snapshot()
    registered = {item.get("nodeId"): item for item in snapshot.get("nodes", [])}
    both_health = all(item.get("httpStatus") == 200 for item in health)
    online = all(registered.get(node, {}).get("status") == "ONLINE" for node in ("FOG-SOUTH", "FOG-NORTH"))
    actual = {"health": {"SOUTH": health[0], "NORTH": health[1]}, "registry": {node: registered.get(node, {}).get("status", "ABSENT") for node in ("FOG-SOUTH", "FOG-NORTH")}}
    passed, _ = await _run_step(run, f"Prérequis — {label}", {"method": "GET", "node": "SOUTH + NORTH + Control Plane", "path": "/health, /api/nodes"}, "Les deux nœuds répondent et sont ONLINE dans le registre", lambda: asyncio.sleep(0, result=actual), lambda value: both_health and online)
    if not passed:
        run["message"] = "Prérequis manquant : vérifiez les deux nœuds, leurs heartbeats et le REGISTRY_TOKEN."
    return passed


def _body(result: dict) -> dict:
    value = result.get("body")
    return value if isinstance(value, dict) else {}


def _http_status(result: dict, code: int) -> bool:
    return result.get("httpStatus") == code


def _peer_state(state: dict, node_id: str) -> Optional[dict]:
    return next((item for item in _body(state).get("peers", []) if item.get("nodeId") == node_id), None)


async def _scenario_a(run: dict, requested_product: Optional[str]):
    if not await _prerequisites(run, "cache du pair"):
        return
    product_id = requested_product or "P500"
    await _run_step(run, "Vider le cache SOUTH", {"method": "DELETE", "node": "SOUTH", "path": f"/api/admin/cache/{product_id}"}, "HTTP 200", lambda: _node_request("SOUTH", "DELETE", f"/api/admin/cache/{product_id}"), lambda r: _http_status(r, 200))
    await _run_step(run, "Lecture depuis le cache NORTH", {"method": "GET", "node": "SOUTH", "path": f"/api/products/{product_id}"}, "source PEER_CACHE", lambda: _node_request("SOUTH", "GET", f"/api/products/{product_id}"), lambda r: _http_status(r, 200) and _body(r).get("source") == "PEER_CACHE")
    for node in ("SOUTH", "NORTH"):
        await _run_step(run, f"Vider le cache {node}", {"method": "DELETE", "node": node, "path": f"/api/admin/cache/{product_id}"}, "HTTP 200", lambda n=node: _node_request(n, "DELETE", f"/api/admin/cache/{product_id}"), lambda r: _http_status(r, 200))
    await _run_step(run, "Lecture après miss des deux caches", {"method": "GET", "node": "SOUTH", "path": f"/api/products/{product_id}"}, "source PEER_DATABASE", lambda: _node_request("SOUTH", "GET", f"/api/products/{product_id}"), lambda r: _http_status(r, 200) and _body(r).get("source") == "PEER_DATABASE")
    missing_id = f"NO_SUCH_{run['runId'][:8]}"
    for attempt in range(1, 4):
        await _run_step(run, f"Recherche inexistante {attempt}/3", {"method": "GET", "node": "SOUTH", "path": f"/api/products/{missing_id}"}, "HTTP 404, réponse Peer valide", lambda: _node_request("SOUTH", "GET", f"/api/products/{missing_id}"), lambda r: _http_status(r, 404))
    state = await _node_request("SOUTH", "GET", "/api/admin/state")
    peer = _peer_state(state, "FOG-NORTH")
    await _run_step(run, "Vérifier le disjoncteur après NOT_FOUND", {"method": "GET", "node": "SOUTH", "path": "/api/admin/state"}, "FOG-NORTH reste CLOSED", lambda: asyncio.sleep(0, result=state), lambda r: _http_status(r, 200) and bool(peer) and peer.get("circuitState") == "CLOSED")


async def _scenario_b(run: dict):
    if not await _prerequisites(run, "invalidation"):
        return
    product_id = "SIM_PRICE"
    run["createdProducts"].add(product_id)
    product = {"id": product_id, "name": "Simulation price probe", "price": 100, "stock": 1}
    await _run_step(run, "Créer SIM_PRICE", {"method": "POST", "node": "SOUTH", "path": "/api/products"}, "HTTP 201, prix 100", lambda: _node_request("SOUTH", "POST", "/api/products", product), lambda r: _http_status(r, 201) and _body(r).get("product", {}).get("price") == 100)
    await _run_step(run, "Charger la copie NORTH", {"method": "GET", "node": "NORTH", "path": f"/api/products/{product_id}"}, "Produit servi par SOUTH et copié localement", lambda: _node_request("NORTH", "GET", f"/api/products/{product_id}"), lambda r: _http_status(r, 200) and _body(r).get("source", "").startswith("PEER_"))
    changed = {**product, "price": 150}
    await _run_step(run, "Mettre le prix à 150", {"method": "PUT", "node": "SOUTH", "path": f"/api/products/{product_id}"}, "HTTP 200", lambda: _node_request("SOUTH", "PUT", f"/api/products/{product_id}", changed), lambda r: _http_status(r, 200))
    await asyncio.sleep(0.25)
    await _run_step(run, "Vérifier l'invalidation NORTH", {"method": "GET", "node": "NORTH", "path": f"/api/products/{product_id}"}, "Prix 150, aucune copie périmée", lambda: _node_request("NORTH", "GET", f"/api/products/{product_id}"), lambda r: _http_status(r, 200) and _body(r).get("product", {}).get("price") == 150)
    await _run_step(run, "Supprimer SIM_PRICE", {"method": "DELETE", "node": "SOUTH", "path": f"/api/products/{product_id}"}, "HTTP 200", lambda: _node_request("SOUTH", "DELETE", f"/api/products/{product_id}"), lambda r: _http_status(r, 200))
    await _run_step(run, "Vérifier suppression sur NORTH", {"method": "GET", "node": "NORTH", "path": f"/api/products/{product_id}"}, "HTTP 404", lambda: _node_request("NORTH", "GET", f"/api/products/{product_id}"), lambda r: _http_status(r, 404))


async def _scenario_c(run: dict):
    if not await _prerequisites(run, "heartbeat"):
        return
    snapshot = await _registry_nodes_snapshot()
    by_id = {item.get("nodeId"): item for item in snapshot.get("nodes", [])}
    expected = all(by_id.get(node, {}).get("status") == "ONLINE" and by_id[node].get("cpuUsage") is not None and by_id[node].get("memoryUsage") is not None for node in ("FOG-SOUTH", "FOG-NORTH"))
    await _run_step(run, "Vérifier les heartbeats", {"method": "GET", "node": "Control Plane", "path": "/api/nodes"}, "SOUTH et NORTH ONLINE avec CPU/mémoire", lambda: asyncio.sleep(0, result={"httpStatus": 200, "body": snapshot}), lambda _r: expected)
    for node, peer_id in (("SOUTH", "FOG-NORTH"), ("NORTH", "FOG-SOUTH")):
        state = await _node_request(node, "GET", "/api/admin/state")
        peer = _peer_state(state, peer_id)
        await _run_step(run, f"Découverte des pairs par {node}", {"method": "GET", "node": node, "path": "/api/admin/state"}, f"Pair {peer_id} visible", lambda s=state: asyncio.sleep(0, result=s), lambda r: _http_status(r, 200) and bool(_peer_state(r, peer_id)))


async def _scenario_d(run: dict):
    if not await _prerequisites(run, "failover"):
        return
    product_id = "P500"
    await _node_request("SOUTH", "DELETE", f"/api/admin/cache/{product_id}")
    await _run_step(run, "Simuler NORTH indisponible", {"method": "POST", "node": "NORTH", "path": "/api/admin/simulate-failure"}, "HTTP 200, panne temporaire", lambda: _node_request("NORTH", "POST", "/api/admin/simulate-failure", {"durationSeconds": 120, "mode": "unreachable"}), lambda r: _http_status(r, 200) and _body(r).get("simulatedFailure") is True)
    for attempt in range(1, 4):
        await _node_request("SOUTH", "DELETE", f"/api/admin/cache/{product_id}")
        await _run_step(run, f"Repli Cloud {attempt}/3", {"method": "GET", "node": "SOUTH", "path": f"/api/products/{product_id}"}, "source CLOUD pendant la panne", lambda: _node_request("SOUTH", "GET", f"/api/products/{product_id}"), lambda r: _http_status(r, 200) and _body(r).get("source") == "CLOUD")
    state = await _node_request("SOUTH", "GET", "/api/admin/state")
    peer = _peer_state(state, "FOG-NORTH")
    await _run_step(run, "Vérifier ouverture du circuit", {"method": "GET", "node": "SOUTH", "path": "/api/admin/state"}, "Pair OPEN ou OFFLINE", lambda: asyncio.sleep(0, result=state), lambda r: _http_status(r, 200) and bool(peer) and (peer.get("circuitState") == "OPEN" or peer.get("registryStatus") == "OFFLINE"))

    offline_deadline = time.monotonic() + TIMEOUT + 5
    offline = False
    while time.monotonic() < offline_deadline:
        snapshot = await _registry_nodes_snapshot()
        north = next((n for n in snapshot.get("nodes", []) if n.get("nodeId") == "FOG-NORTH"), {})
        if north.get("status") == "OFFLINE":
            offline = True
            break
        await asyncio.sleep(1)
    await _run_step(run, "Détecter NORTH OFFLINE", {"method": "GET", "node": "Control Plane", "path": "/api/nodes"}, f"OFFLINE en moins de {TIMEOUT + 5}s", lambda: asyncio.sleep(0, result={"httpStatus": 200, "north": north}), lambda _r: offline)
    await _run_step(run, "Restaurer NORTH", {"method": "DELETE", "node": "NORTH", "path": "/api/admin/simulate-failure"}, "HTTP 200", lambda: _node_request("NORTH", "DELETE", "/api/admin/simulate-failure"), lambda r: _http_status(r, 200))

    recovery_deadline = time.monotonic() + BREAKER_MAX_OPEN_SECONDS + TIMEOUT + HEARTBEAT_INTERVAL + 10
    half_open_seen = False
    recovered_result = {"httpStatus": 0, "error": "recovery timeout"}
    while time.monotonic() < recovery_deadline:
        snapshot = await _registry_nodes_snapshot()
        north = next((n for n in snapshot.get("nodes", []) if n.get("nodeId") == "FOG-NORTH"), {})
        if north.get("status") == "ONLINE":
            state = await _node_request("SOUTH", "GET", "/api/admin/state")
            current_peer = _peer_state(state, "FOG-NORTH")
            if current_peer and current_peer.get("circuitState") == "HALF_OPEN":
                half_open_seen = True
            await _node_request("SOUTH", "DELETE", f"/api/admin/cache/{product_id}")
            recovered_result = await _node_request("SOUTH", "GET", f"/api/products/{product_id}")
            if _body(recovered_result).get("source") in {"PEER_CACHE", "PEER_DATABASE"}:
                break
        await asyncio.sleep(1)
    await _run_step(run, "Observer HALF_OPEN", {"method": "GET", "node": "SOUTH", "path": "/api/admin/state"}, "Disjoncteur passe par HALF_OPEN", lambda: asyncio.sleep(0, result={"halfOpenSeen": half_open_seen}), lambda r: r.get("halfOpenSeen") is True)
    await _run_step(run, "Reprise Peer", {"method": "GET", "node": "SOUTH", "path": f"/api/products/{product_id}"}, "source PEER_CACHE ou PEER_DATABASE après recovery", lambda: asyncio.sleep(0, result=recovered_result), lambda r: _http_status(r, 200) and _body(r).get("source") in {"PEER_CACHE", "PEER_DATABASE"})
    state = await _node_request("SOUTH", "GET", "/api/admin/state")
    peer = _peer_state(state, "FOG-NORTH")
    await _run_step(run, "Vérifier fermeture du circuit", {"method": "GET", "node": "SOUTH", "path": "/api/admin/state"}, "Pair CLOSED après succès", lambda: asyncio.sleep(0, result=state), lambda r: _http_status(r, 200) and bool(peer) and peer.get("circuitState") == "CLOSED")


async def _scenario_e(run: dict):
    if not await _prerequisites(run, "délestage"):
        return
    first = await _node_request("SOUTH", "GET", "/api/products/P100")
    await _run_step(run, "Vérifier cache local sans surcharge", {"method": "GET", "node": "SOUTH", "path": "/api/products/P100"}, "LOCAL_CACHE et offloaded=false", lambda: asyncio.sleep(0, result=first), lambda r: _http_status(r, 200) and _body(r).get("source") == "LOCAL_CACHE" and _body(r).get("offloaded") is False)
    load = await _node_request("SOUTH", "POST", "/api/admin/simulate-load", {"extraActiveRequests": 30, "durationSeconds": 30})
    await _run_step(run, "Simuler 30 requêtes actives", {"method": "POST", "node": "SOUTH", "path": "/api/admin/simulate-load"}, "HTTP 200, score de charge élevé", lambda: asyncio.sleep(0, result=load), lambda r: _http_status(r, 200) and _body(r).get("loadScore", 0) >= 1)
    await asyncio.sleep(max(2.0, HEARTBEAT_INTERVAL * 2))
    offloaded = await _node_request("SOUTH", "GET", "/api/products/P100")
    await _run_step(run, "Délester la lecture P100", {"method": "GET", "node": "SOUTH", "path": "/api/products/P100"}, "source PEER_* et offloaded=true", lambda: asyncio.sleep(0, result=offloaded), lambda r: _http_status(r, 200) and _body(r).get("source", "").startswith("PEER_") and _body(r).get("offloaded") is True)
    await _node_request("SOUTH", "DELETE", "/api/admin/simulation")
    local = await _node_request("SOUTH", "GET", "/api/products/P100")
    await _run_step(run, "Confirmer retour au cache local", {"method": "GET", "node": "SOUTH", "path": "/api/products/P100"}, "LOCAL_CACHE et offloaded=false", lambda: asyncio.sleep(0, result=local), lambda r: _http_status(r, 200) and _body(r).get("source") == "LOCAL_CACHE" and _body(r).get("offloaded") is False)


async def _run_scenario(run: dict, scenario: str, requested_product: Optional[str] = None):
    if scenario == "a_peer_cache":
        await _scenario_a(run, requested_product)
    elif scenario == "b_invalidation":
        await _scenario_b(run)
    elif scenario == "c_heartbeat":
        await _scenario_c(run)
    elif scenario == "d_failover":
        await _scenario_d(run)
    elif scenario == "e_load":
        await _scenario_e(run)
    elif scenario == "full":
        for item in ("a_peer_cache", "b_invalidation", "c_heartbeat", "d_failover", "e_load"):
            await _run_scenario(run, item, requested_product)


async def _cleanup_simulation(run: dict):
    async def reset_node(node: str):
        await _node_request(node, "DELETE", "/api/admin/simulation")
        for product_id in sorted(run.get("createdProducts", set())):
            if product_id.startswith("SIM_"):
                await _node_request(node, "DELETE", f"/api/products/{product_id}")
    await asyncio.gather(reset_node("SOUTH"), reset_node("NORTH"), return_exceptions=True)


async def _execute_simulation(run: dict):
    try:
        run["status"] = "running"
        run["startedAt"] = time.time()
        await _run_scenario(run, run["scenario"], run.get("productId"))
        run["status"] = "completed" if run["successCount"] == len(run["steps"]) else "completed_with_failures"
    except asyncio.CancelledError:
        run["status"] = "cancelled"
        raise
    except Exception as exc:
        run["status"] = "failed"
        run["message"] = f"Erreur de simulation ({type(exc).__name__})"
    finally:
        cleanup_task = asyncio.create_task(_cleanup_simulation(run))
        try:
            await asyncio.shield(cleanup_task)
        except asyncio.CancelledError:
            try:
                await cleanup_task
            except Exception:
                pass
        except Exception:
            pass
        run["finishedAt"] = time.time()
        run["durationMs"] = round((run["finishedAt"] - run.get("startedAt", run["createdAt"])) * 1000, 2)
        run["successCount"] = sum(1 for step in run["steps"] if step["success"])
        run["totalSteps"] = len(run["steps"])
        run["summary"] = f"{run['successCount']}/{run['totalSteps']} étapes réussies"
        if run["status"] == "running":
            run["status"] = "completed_with_failures" if run["successCount"] < run["totalSteps"] else "completed"
        simulation_lock.release()


@app.post("/api/simulation/run", status_code=202)
async def start_simulation(body: SimulationRequest, authorization: Optional[str] = Header(default=None)):
    authorize(authorization)
    _require_simulation()
    global active_simulation_task
    if simulation_lock.locked():
        raise HTTPException(409, "A simulation run is already active")
    await simulation_lock.acquire()
    run_id = str(uuid.uuid4())
    run = {"runId": run_id, "scenario": body.scenario, "productId": body.productId, "status": "queued", "createdAt": time.time(), "steps": [], "successCount": 0, "createdProducts": set()}
    simulation_runs[run_id] = run
    # Keep recent run reports bounded in memory.
    for old_id, old in list(simulation_runs.items()):
        if len(simulation_runs) <= 20:
            break
        if old.get("status") not in {"queued", "running", "cancelling"} and old_id != run_id:
            simulation_runs.pop(old_id, None)
    active_simulation_task = asyncio.create_task(_execute_simulation(run), name=f"fog-simulation-{run_id}")
    return {"runId": run_id, "status": run["status"]}


@app.get("/api/simulation/runs/{run_id}")
def get_simulation_run(run_id: str, authorization: Optional[str] = Header(default=None)):
    authorize(authorization)
    _require_simulation()
    run = simulation_runs.get(run_id)
    if not run:
        raise HTTPException(404, "Simulation run not found")
    return {key: value for key, value in run.items() if key != "createdProducts"}


@app.post("/api/simulation/runs/{run_id}/cancel", status_code=202)
async def cancel_simulation_run(run_id: str, authorization: Optional[str] = Header(default=None)):
    authorize(authorization)
    _require_simulation()
    run = simulation_runs.get(run_id)
    if not run:
        raise HTTPException(404, "Simulation run not found")
    if active_simulation_task and not active_simulation_task.done() and run.get("status") in {"queued", "running"}:
        run["status"] = "cancelling"
        active_simulation_task.cancel()
    return {"runId": run_id, "status": run["status"]}


@app.get("/api/simulation/state")
async def simulation_state(authorization: Optional[str] = Header(default=None)):
    authorize(authorization)
    _require_simulation()
    snapshot = await _registry_nodes_snapshot()
    registered = {item.get("nodeId"): item for item in snapshot.get("nodes", [])}

    async def read_node(node: str):
        response = await _node_request(node, "GET", "/api/admin/state")
        status = registered.get(f"FOG-{node}", {}).get("status", "OFFLINE")
        return {"status": status, "state": _body(response) if response.get("httpStatus") == 200 else None, "httpStatus": response.get("httpStatus"), "error": response.get("error")}

    south, north = await asyncio.gather(read_node("SOUTH"), read_node("NORTH"))
    return {"nodes": {"SOUTH": south, "NORTH": north}, "updatedAt": time.time()}


@app.get("/dashboard", response_class=HTMLResponse)
def dashboard():
    # The HTML itself has no external dependencies. Node data remains protected;
    # the operator enters REGISTRY_TOKEN, which is held only in page memory.
    page = r"""<!doctype html><html lang="fr"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Fog Control Plane</title>
<style>body{font:16px system-ui;background:#101827;color:#e5edf7;margin:2rem}h1{color:#8bd5ff}p{color:#a9bad0}table{border-collapse:collapse;width:100%;max-width:1100px;background:#192538}th,td{text-align:left;padding:12px;border-bottom:1px solid #33445d}th{color:#8bd5ff}.ONLINE{color:#66e3a4}.OFFLINE{color:#ff7979}.DEGRADED{color:#ffc766}.RECOVERING{color:#8bb9ff}#error{color:#ff9d9d}</style></head><body><h1>Fog Computing — Control Plane</h1><p>Actualisation automatique toutes les 3 secondes. Le jeton reste uniquement dans cette page.</p><p id="error"></p><table><thead><tr><th>Nœud</th><th>Région</th><th>Statut</th><th>Endpoint</th><th>CPU %</th><th>Mémoire %</th><th>Requêtes actives</th><th>Load score</th><th>Dernier heartbeat</th></tr></thead><tbody id="rows"></tbody></table>
<script>const token=prompt('Token REGISTRY_TOKEN requis pour lire les nœuds :')||'';async function refresh(){try{const r=await fetch('/api/nodes',{headers:{Authorization:'Bearer '+token}});if(!r.ok)throw Error('HTTP '+r.status+' — vérifiez le REGISTRY_TOKEN');const d=await r.json();document.querySelector('#error').textContent='';document.querySelector('#rows').innerHTML=d.nodes.map(n=>`<tr><td>${esc(n.name)} (${esc(n.nodeId)})</td><td>${esc(n.region)}</td><td class="${esc(n.status)}">${esc(n.status)}</td><td>${esc(n.endpoint)}</td><td>${fmt(n.cpuUsage)}</td><td>${fmt(n.memoryUsage)}</td><td>${n.activeRequests??0}</td><td>${fmt(n.loadScore)}</td><td>${new Date(n.lastHeartbeat*1000).toLocaleTimeString()}</td></tr>`).join('')||'<tr><td colspan="9">Aucun heartbeat reçu</td></tr>'}catch(e){document.querySelector('#error').textContent=e.message}}function fmt(x){return x==null?'—':Number(x).toFixed(2)}function esc(x){const e=document.createElement('span');e.textContent=x??'';return e.innerHTML}refresh();setInterval(refresh,3000)</script></body></html>"""
    page = page.replace("</body>", '<p><a href="/simulation" style="color:#8bd5ff">Ouvrir le simulateur collaboratif →</a></p></body>')
    return HTMLResponse(page)


@app.get("/simulation", response_class=HTMLResponse)
def simulation_page():
    page = r"""<!doctype html><html lang="fr"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Simulation Fog Computing</title>
<style>
:root{color-scheme:dark;font:15px system-ui}body{margin:0;background:#0b1220;color:#e7edf7}header,main{max-width:1200px;margin:auto;padding:20px}header{display:flex;justify-content:space-between;align-items:center}h1{font-size:25px;margin:0;color:#8bd5ff}a{color:#8bd5ff}.warning{background:#59450a;color:#ffdf88;border:1px solid #8a6a12;padding:12px;border-radius:10px}.cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(280px,1fr));gap:12px;margin:16px 0}.card,.panel{background:#131e30;border:1px solid #293b55;border-radius:12px;padding:16px}.card h2{margin:0 0 10px}.grid{display:grid;grid-template-columns:1fr 1fr;gap:7px;color:#b8c6d9}.value{color:#f5f8ff}.badge{padding:3px 8px;border-radius:99px;background:#26364d}.ONLINE{color:#6ee7ad}.OFFLINE{color:#ff7e7e}.DEGRADED{color:#ffd16b}.RECOVERING{color:#93c5fd}.controls{display:flex;flex-wrap:wrap;gap:8px;margin:14px 0}.controls button,button{background:#1d70c9;border:0;border-radius:8px;padding:9px 13px;color:white;cursor:pointer}.controls button:disabled,button:disabled{opacity:.45;cursor:not-allowed}.cancel{background:#a83c4d!important}.diagram{display:flex;align-items:center;justify-content:center;gap:24px;min-height:80px;color:#aabbd1}.node{border:1px solid #3a5273;padding:10px 18px;border-radius:10px}.arrow{color:#74c3ff;font-size:24px}.timeline{display:grid;gap:8px;margin-top:12px}.step{padding:12px;border-radius:9px;background:#1b283b;border-left:5px solid #64748b}.step.ok{border-color:#35c98b}.step.bad{border-color:#f05d67}.step h3{font-size:15px;margin:0 0 5px}.muted{color:#9fb0c6;font-size:13px;overflow-wrap:anywhere}.summary{font-weight:700;margin-top:12px}.status{color:#b9cbe2}.hidden{display:none}pre{white-space:pre-wrap} @media(max-width:600px){header{display:block}.diagram{gap:8px}}
</style></head><body><header><h1>Simulation Fog Computing</h1><a href="/dashboard">← Tableau du registre</a></header><main>
<div class="warning">Démo contrôlée : les pannes et la charge sont simulées par l’application. Aucun conteneur n’est arrêté.</div>
<section id="cards" class="cards"></section>
<div class="panel"><h2>Dernier chemin de requête</h2><div class="diagram"><span class="node">FOG-SOUTH</span><span id="arrow" class="arrow">↔</span><span class="node">FOG-NORTH</span></div><div id="path" class="muted">Aucune requête de scénario pour le moment.</div></div>
<div class="panel" style="margin-top:12px"><h2>Scénarios</h2><div class="controls"><button data-scenario="a_peer_cache">A · Cache du pair</button><button data-scenario="b_invalidation">B · Invalidation</button><button data-scenario="c_heartbeat">C · Heartbeat</button><button data-scenario="d_failover">D · Failover / reprise</button><button data-scenario="e_load">E · Délestage</button><button data-scenario="full">Tout lancer</button><button id="cancel" class="cancel" disabled>Annuler</button></div><div id="runStatus" class="status">Prêt</div><div id="timeline" class="timeline"></div><div id="summary" class="summary"></div><button id="copy" disabled>Copier le rapport</button></div>
<p id="error" class="muted"></p></main>
<script>
let token=sessionStorage.getItem('fog_registry_token');if(!token){token=prompt('Saisissez REGISTRY_TOKEN (conservé dans sessionStorage pour cet onglet) :')||'';if(token)sessionStorage.setItem('fog_registry_token',token)}
let activeRun=null,lastRun=null;const err=document.querySelector('#error');
async function api(path,options={}){const headers={Authorization:'Bearer '+token,...(options.headers||{})};const r=await fetch(path,{...options,headers});let data={};try{data=await r.json()}catch{}if(!r.ok)throw Error(data.detail||('HTTP '+r.status));return data}
function text(tag,value,cls){const e=document.createElement(tag);e.textContent=value??'—';if(cls)e.className=cls;return e}
async function refreshNodes(){try{const data=await api('/api/simulation/state');const root=document.querySelector('#cards');root.replaceChildren();for(const name of ['SOUTH','NORTH']){const item=data.nodes[name]||{},s=item.state||{},card=document.createElement('article');card.className='card';const title=text('h2','FOG-'+name+' · '+(item.status||'OFFLINE'),'');title.classList.add(item.status||'OFFLINE');card.append(title);const grid=document.createElement('div');grid.className='grid';const peer=(s.peers||[])[0]||{};const rows=[['Load score',s.loadScore],['CPU %',s.cpuUsage],['Mémoire %',s.memoryUsage],['Requêtes actives',s.activeRequests],['Disjoncteur pair',peer.circuitState],['Panne simulée',s.simulatedFailure?'oui':'non'],['Charge simulée',s.simulatedLoad||0],['HTTP state',item.httpStatus]];for(const [k,v] of rows){grid.append(text('span',k,'muted'),text('span',v==null?'—':String(v),'value'))}card.append(grid);root.append(card)}}catch(e){err.textContent=e.message}}
function renderRun(run){lastRun=run;document.querySelector('#runStatus').textContent='État : '+run.status;const list=document.querySelector('#timeline');list.replaceChildren();for(const step of run.steps||[]){const row=document.createElement('article');row.className='step '+(step.success?'ok':'bad');row.append(text('h3',step.number+'. '+step.title));row.append(text('div','Attendu : '+step.expected,'muted'));row.append(text('div','Requête : '+step.description.method+' '+step.description.node+' '+step.description.path,'muted'));row.append(text('div','Obtenu : '+JSON.stringify(step.obtained)+' · '+step.durationMs+' ms','muted'));list.append(row)}const last=(run.steps||[]).slice(-1)[0];if(last){const got=last.obtained||{},body=got.body||got;document.querySelector('#path').textContent=last.description.node+' → '+last.description.path+' → '+(body.source||body.circuitState||got.httpStatus||'résultat');document.querySelector('#arrow').textContent=(body.source||'→')+' ⇄'}document.querySelector('#summary').textContent=run.summary||run.message||'';document.querySelector('#copy').disabled=!(run.status||'').startsWith('completed')&&run.status!=='cancelled'}
async function pollRun(){if(!activeRun)return;try{const r=await api('/api/simulation/runs/'+activeRun);renderRun(r);if(['completed','completed_with_failures','failed','cancelled'].includes(r.status)){activeRun=null;setButtons(false);refreshNodes();return}}catch(e){err.textContent=e.message;activeRun=null;setButtons(false)}setTimeout(pollRun,700)}
function setButtons(disabled){document.querySelectorAll('[data-scenario]').forEach(b=>b.disabled=disabled);document.querySelector('#cancel').disabled=!disabled}
async function start(scenario){if(activeRun)return;err.textContent='';try{const r=await api('/api/simulation/run',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({scenario})});activeRun=r.runId;setButtons(true);document.querySelector('#timeline').replaceChildren();document.querySelector('#summary').textContent='';pollRun()}catch(e){err.textContent=e.message}}
document.querySelectorAll('[data-scenario]').forEach(b=>b.addEventListener('click',()=>start(b.dataset.scenario)));document.querySelector('#cancel').addEventListener('click',async()=>{if(activeRun)try{await api('/api/simulation/runs/'+activeRun+'/cancel',{method:'POST'});document.querySelector('#runStatus').textContent='Annulation et nettoyage…'}catch(e){err.textContent=e.message}});document.querySelector('#copy').addEventListener('click',async()=>{if(!lastRun)return;const report=(lastRun.steps||[]).map(s=>`${s.number}. ${s.success?'SUCCÈS':'ÉCHEC'} — ${s.title}\nAttendu: ${s.expected}\nObtenu: ${JSON.stringify(s.obtained)}\nDurée: ${s.durationMs} ms`).join('\n\n');try{await navigator.clipboard.writeText(`${lastRun.scenario} — ${lastRun.summary}\n\n${report}`);document.querySelector('#copy').textContent='Rapport copié'}catch{err.textContent='Copie impossible dans ce navigateur'}});
refreshNodes();setInterval(refreshNodes,2000);
</script></body></html>"""
    return HTMLResponse(page)
