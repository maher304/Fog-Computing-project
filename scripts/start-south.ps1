$ErrorActionPreference = 'Stop'
if (-not (Test-Path '.env')) { Copy-Item '.env.example' '.env'; Write-Host 'Created .env. Edit VPN, tokens and service endpoints before production use.' }
$env:NODE_ID = 'FOG-SOUTH'; $env:NODE_NAME = 'Fog South'; $env:NODE_REGION = 'SOUTH'; $env:NODE_PORT = '8000'
python -m uvicorn main:app --host 0.0.0.0 --port 8000
