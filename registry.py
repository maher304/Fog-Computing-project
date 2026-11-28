"""Control-plane heartbeat registry and dependency-free node dashboard."""
import html
import os
import secrets
import sqlite3
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal, Optional

from dotenv import load_dotenv
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field

load_dotenv()
TOKEN = os.getenv("REGISTRY_TOKEN", "")
PATH = Path(os.getenv("REGISTRY_DB", "/data/registry.db"))
TIMEOUT = int(os.getenv("NODE_TIMEOUT_SECONDS", "15"))


@asynccontextmanager
async def lifespan(app):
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


@app.get("/dashboard", response_class=HTMLResponse)
def dashboard():
    # The HTML itself has no external dependencies. Node data remains protected;
    # the operator enters REGISTRY_TOKEN, which is held only in page memory.
    page = r"""<!doctype html><html lang="fr"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Fog Control Plane</title>
<style>body{font:16px system-ui;background:#101827;color:#e5edf7;margin:2rem}h1{color:#8bd5ff}p{color:#a9bad0}table{border-collapse:collapse;width:100%;max-width:1100px;background:#192538}th,td{text-align:left;padding:12px;border-bottom:1px solid #33445d}th{color:#8bd5ff}.ONLINE{color:#66e3a4}.OFFLINE{color:#ff7979}.DEGRADED{color:#ffc766}.RECOVERING{color:#8bb9ff}#error{color:#ff9d9d}</style></head><body><h1>Fog Computing — Control Plane</h1><p>Actualisation automatique toutes les 3 secondes. Le jeton reste uniquement dans cette page.</p><p id="error"></p><table><thead><tr><th>Nœud</th><th>Région</th><th>Statut</th><th>Endpoint</th><th>CPU %</th><th>Mémoire %</th><th>Requêtes actives</th><th>Load score</th><th>Dernier heartbeat</th></tr></thead><tbody id="rows"></tbody></table>
<script>const token=prompt('Token REGISTRY_TOKEN requis pour lire les nœuds :')||'';async function refresh(){try{const r=await fetch('/api/nodes',{headers:{Authorization:'Bearer '+token}});if(!r.ok)throw Error('HTTP '+r.status+' — vérifiez le REGISTRY_TOKEN');const d=await r.json();document.querySelector('#error').textContent='';document.querySelector('#rows').innerHTML=d.nodes.map(n=>`<tr><td>${esc(n.name)} (${esc(n.nodeId)})</td><td>${esc(n.region)}</td><td class="${esc(n.status)}">${esc(n.status)}</td><td>${esc(n.endpoint)}</td><td>${fmt(n.cpuUsage)}</td><td>${fmt(n.memoryUsage)}</td><td>${n.activeRequests??0}</td><td>${fmt(n.loadScore)}</td><td>${new Date(n.lastHeartbeat*1000).toLocaleTimeString()}</td></tr>`).join('')||'<tr><td colspan="9">Aucun heartbeat reçu</td></tr>'}catch(e){document.querySelector('#error').textContent=e.message}}function fmt(x){return x==null?'—':Number(x).toFixed(2)}function esc(x){const e=document.createElement('span');e.textContent=x??'';return e.innerHTML}refresh();setInterval(refresh,3000)</script></body></html>"""
    return HTMLResponse(page)
