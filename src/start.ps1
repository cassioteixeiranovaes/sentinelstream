Write-Host "🐳 Verificando containers Redis e RedisInsight..." -ForegroundColor Cyan
docker compose up -d

Write-Host "⚡ Iniciando SentinelStream..." -ForegroundColor Green
.venv\Scripts\python.exe run_all.py