param([string]$BaseUrl = 'http://localhost:8000')
Invoke-RestMethod "$BaseUrl/health"
Invoke-RestMethod "$BaseUrl/api/products/P100"
