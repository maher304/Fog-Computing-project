# Collaborative Fog Nodes

One Python/FastAPI codebase runs as any node; identity and peer endpoints come from environment variables. The original prototype's FastAPI/SQLite implementation is retained and extended. This is a runnable development MVP, not a production certification.

## What is implemented

- Configurable node ID, name, region, endpoint, port and comma-separated peer list.
- Product and order read APIs; product CRUD is token-free in development when `ADMIN_AUTH_ENABLED=false`.
- Redis cache (`product:<id>`, configurable TTL); writes immediately fill/update the local cache and authenticated peer calls invalidate remote copies.
- Authenticated `/internal/peer/query`, request IDs, input validation, hop/visited-node bounds, peer timeout and a short circuit breaker.
- PostgreSQL support through `DATABASE_URL`; SQLite remains the zero-install development fallback.
- Separate heartbeat registry (`registry.py`) with online/offline timeout.
- Prometheus text metrics at `/metrics`, JSON structured request logs, health endpoint, Docker Compose, PowerShell helpers and k6 starter.
- FastAPI-generated API schema at `/openapi.json` and interactive docs at `/docs`.

## Quick start: Windows / Docker Desktop

Install Docker Desktop with its WSL2 backend, copy `.env.example` to `.env`, and set non-empty `PEER_TOKEN` and `REGISTRY_TOKEN`. `ENVIRONMENT=development` and `ADMIN_AUTH_ENABLED=false` allow product CRUD from Swagger without an admin token. The Compose ports bind to localhost only so this open development API is not exposed to the network. Do not deploy these development settings to an Internet-facing host. Run:

```powershell
docker compose up --build
```

South Swagger is at `http://localhost:8000/docs`, North Swagger is at `http://localhost:8001/docs`, and the registry is at `http://localhost:9000`. Product `P100` is in the seed catalog. Product requests include `source` (`LOCAL_CACHE`, `LOCAL_SERVICE`, `PEER`, or `CLOUD`) and `requestId`.

For development deployments, the CRUD endpoints work in Swagger with no `Authorization` header. In other environments, set `ADMIN_AUTH_ENABLED=true` and configure a strong `ADMIN_TOKEN`. The app refuses to start if administrative auth is disabled outside development. Peer requests and cache invalidation always require `PEER_TOKEN`, independent of the CRUD setting.

To run a single node without Docker, create a venv, install `requirements.txt`, set `NODE_ID`, `NODE_NAME`, `NODE_REGION`, `PEER_URLS`, and `PEER_TOKEN`, then run `python -m uvicorn main:app --host 0.0.0.0 --port 8000`. Without `DATABASE_URL` and `REDIS_URL`, SQLite and no-op caching are used for development.

## Two physically separate computers

Clone the same repository on both PCs. Establish a private Tailscale or WireGuard network and verify each machine can reach the other's VPN name/address on TCP 8000. Do not expose the node port to the public Internet. Configure `.env` independently from the templates in `deployment/south` and `deployment/north`:

### Tester le rôle SOUTH ou NORTH avec Docker Compose

Sur chaque machine, choisissez le rôle voulu et clonez le dépôt dans un dossier correspondant. Utilisez **une seule** des commandes `git clone` ci-dessous :

```powershell
# Pour tester le rôle SOUTH
git clone https://github.com/maher304/Fog-Computing-project.git fog-test-south
Set-Location fog-test-south
Copy-Item .env.example.south .env
docker compose up --build -d
```

Ou, pour tester le rôle NORTH :

```powershell
git clone https://github.com/maher304/Fog-Computing-project.git fog-test-north
Set-Location fog-test-north
Copy-Item .env.example.north .env
docker compose up --build -d
```

Avant de démarrer, renseignez dans `.env` les adresses IP LAN ou Tailscale demandées par le modèle choisi. Les étapes sont les mêmes sur les deux machines; le fichier `.env` sélectionne le profil Compose correspondant. Pour arrêter les conteneurs sans supprimer les données, utilisez `docker compose down` (n'ajoutez pas `-v`).

- South: `NODE_ID=FOG-SOUTH`, `NODE_REGION=SOUTH`, and `PEER_URLS=https://<north-vpn-host>`.
- North: `NODE_ID=FOG-NORTH`, `NODE_REGION=NORTH`, and `PEER_URLS=https://<south-vpn-host>`.
- Use the same strong random `PEER_TOKEN` on both nodes. Set distinct admin and registry tokens as appropriate.
- Set `NODE_ENDPOINT` to the node's reachable VPN endpoint. Use a trusted TLS certificate for HTTPS (or private VPN HTTP only on a trusted network); configure host firewall inbound TCP 8000 from VPN peers only.
- The shared `DATABASE_URL` must point to a secured central PostgreSQL host reachable over the private network. Redis stays local to each node.

The included Compose file is a **single-machine development topology**. For the split deployment, start a Redis container locally on each machine and run the shared image/app with that machine's node environment; do not use the dev Compose file to imply the two computers are already connected. A central PostgreSQL and control-plane registry can run on a separate VPS. Restrict DB and registry ports to the VPN, use TLS, rotate credentials, and configure backups.

## Useful requests

```powershell
Invoke-RestMethod http://localhost:8000/health
Invoke-RestMethod http://localhost:8000/api/products/P100
$product = @{ id = 'P600'; name = 'Fog Test Product'; price = 600; stock = 10 } | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri http://localhost:8000/api/products -ContentType 'application/json' -Body $product
Invoke-RestMethod http://localhost:8000/api/products/P600 # should report LOCAL_CACHE with Redis enabled
Invoke-RestMethod -Method Put -Uri http://localhost:8000/api/products/P600 -ContentType 'application/json' -Body ($product -replace '600','650')
Invoke-RestMethod -Method Delete -Uri http://localhost:8000/api/products/P600
Invoke-RestMethod http://localhost:8000/metrics
```

To demonstrate peer lookup, use separate node catalogs and a peer-only deployment (the current shared PostgreSQL catalog intentionally makes authoritative products visible to both nodes). If a peer is stopped, requests time out quickly; after repeated failures it is held out of routing briefly and lookup falls back. Recovery is automatic after circuit expiry.

## Configuration reference

See `.env.example`. Important settings: `NODE_ID`, `NODE_NAME`, `NODE_REGION`, `NODE_ENDPOINT`, `NODE_PORT`, `PEER_URLS`, `PEER_TOKEN`, `ADMIN_TOKEN`, `REGISTRY_URL`, `REGISTRY_TOKEN`, `DATABASE_URL`, `REDIS_URL`, `CACHE_TTL_SECONDS`, `PEER_TIMEOUT_SECONDS`, `NODE_TIMEOUT_SECONDS`, `ROUTING_STRATEGY`, `LOAD_BALANCER`, `ALLOWED_HOSTS`, `CORS_ORIGINS`, `LOG_LEVEL`. `ENVIRONMENT=production` refuses startup without peer/admin credentials and PostgreSQL. Production also requires HTTPS/VPN and a strong deployment secret; no default token is safe for real use.

## Experimental notes and limitations

The registry accepts heartbeat payloads and marks nodes offline after `NODE_TIMEOUT_SECONDS`; the `/internal/heartbeat` route is available to invoke, but an automatic periodic heartbeat worker is not yet implemented. CPU/memory values are not sampled. Metrics currently cover requests, cache, peer/cloud counters, active requests, and aggregate latency; request latency histogram buckets and per-peer dimensions are future work. Peer query doesn't forward onward, which prevents loops. A shared authoritative PostgreSQL catalog means product lookups can resolve locally before needing a peer; use separate local catalogs to measure peer retrieval. Cloud fallback is the configured central PostgreSQL lookup, not a separately routed cloud API.

Redis holds disposable product copies and must not be treated as source of truth. Product writes populate/update local Redis and send authenticated invalidations to configured peers; failed peer invalidations are returned in the write response and TTL bounds stale copies. PostgreSQL is authoritative. Registry persistence is SQLite and is a single-control-plane failure point. TLS termination, certificate automation, Grafana dashboard, React UI, full CRUD for orders, migration versioning, richer failure/recovery scenarios and full k6 workload matrix are not included yet. Do not infer performance improvements until you run controlled benchmarks.

## Tests

Install dependencies, then `python -m pytest`. Basic API checks are in `tests/`. Benchmark starter: `k6 run benchmarks/k6/products.js -e BASE_URL=http://localhost:8000`.
