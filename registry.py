"""Small independently deployable node heartbeat registry."""
import os, sqlite3, time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field
from dotenv import load_dotenv
load_dotenv()
TOKEN = os.getenv("REGISTRY_TOKEN", "")
PATH = Path(os.getenv("REGISTRY_DB", "/data/registry.db"))
TIMEOUT = int(os.getenv("NODE_TIMEOUT_SECONDS", "15"))

@asynccontextmanager
async def lifespan(app):
    PATH.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(PATH) as c:
        c.execute("CREATE TABLE IF NOT EXISTS nodes(node_id TEXT PRIMARY KEY,name TEXT,region TEXT,endpoint TEXT,status TEXT,cpu_usage REAL,memory_usage REAL,active_requests INTEGER,last_heartbeat REAL,version TEXT)")
    yield

app = FastAPI(title="Fog Control Plane Registry", lifespan=lifespan)

class NodeHeartbeat(BaseModel):
    nodeId: str = Field(min_length=1, max_length=100)
    name: str
    region: str
    endpoint: str
    status: str
    cpuUsage: Optional[float] = None
    memoryUsage: Optional[float] = None
    activeRequests: int = 0
    lastHeartbeat: float
    version: str = "unknown"

def authorize(value):
    if not TOKEN or value != f"Bearer {TOKEN}": raise HTTPException(401, "Invalid registry credentials")

@app.post("/api/nodes/heartbeat")
def heartbeat(node: NodeHeartbeat, authorization: Optional[str] = Header(default=None)):
    authorize(authorization)
    with sqlite3.connect(PATH) as c:
        c.execute("INSERT INTO nodes VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(node_id) DO UPDATE SET name=excluded.name,region=excluded.region,endpoint=excluded.endpoint,status=excluded.status,cpu_usage=excluded.cpu_usage,memory_usage=excluded.memory_usage,active_requests=excluded.active_requests,last_heartbeat=excluded.last_heartbeat,version=excluded.version", (node.nodeId,node.name,node.region,node.endpoint,"ONLINE",node.cpuUsage,node.memoryUsage,node.activeRequests,time.time(),node.version))
    return {"accepted": True}

@app.get("/health")
def health(): return {"status":"ONLINE"}

@app.get("/api/nodes")
def nodes(authorization: Optional[str] = Header(default=None)):
    authorize(authorization)
    with sqlite3.connect(PATH) as c:
        c.row_factory = sqlite3.Row
        rows = c.execute("SELECT * FROM nodes").fetchall()
    result=[]
    for row in rows:
        n=dict(row); n["status"]="ONLINE" if time.time()-n["last_heartbeat"] <= TIMEOUT else "OFFLINE"; result.append(n)
    return {"nodes":result}
