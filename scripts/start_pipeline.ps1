Write-Host "Starting CDC Pipeline Infrastructure..."
docker compose up -d --build

Write-Host "Waiting 60 seconds for SQL Server and Kafka to be ready..."
Start-Sleep -Seconds 60

Write-Host "Initializing Database..."
# Wait extra time for SQL Server to be ready before running init script
Write-Host "  Waiting for SQL Server to be fully ready (additional 15s)..."
Start-Sleep -Seconds 15
# Find the docker network created by docker-compose
$networkName = docker network ls --format "{{.Name}}" | Select-String "default" | Select-Object -First 1
if ($networkName) {
    Write-Host "  Running init script using mssql-tools container on network $networkName..."
    docker run --rm --network $networkName -v "$PSScriptRoot\..\sql\init_db.sql:/init_db.sql" mcr.microsoft.com/mssql-tools /opt/mssql-tools/bin/sqlcmd -S sqlserver -U sa -P "Password123!" -C -i /init_db.sql
    Write-Host "Database initialized."
} else {
    Write-Host "WARNING: Could not detect docker network. Skipping DB init."
}

Write-Host "Waiting for Kafka Connect to be ready..."
$maxRetries = 20
$retryCount = 0
$connectReady = $false
while (-not $connectReady -and $retryCount -lt $maxRetries) {
    try {
        $response = Invoke-RestMethod -Uri "http://localhost:8083/connectors" -Method Get -TimeoutSec 5 -ErrorAction Stop
        $connectReady = $true
        Write-Host "Kafka Connect is ready."
    } catch {
        $retryCount++
        Write-Host "Kafka Connect not ready yet (attempt $retryCount/$maxRetries). Waiting 10s..."
        Start-Sleep -Seconds 10
    }
}

if (-not $connectReady) {
    Write-Host "ERROR: Kafka Connect did not become ready. Check logs with: docker compose logs connect"
    exit 1
}

Write-Host "Registering Connectors..."
$headers = @{
    "Content-Type" = "application/json"
}
try {
    Invoke-RestMethod -Uri "http://localhost:8083/connectors" -Method Post -Headers $headers -Body (Get-Content -Raw "$PSScriptRoot\..\connectors\debezium_sqlserver_source.json")
    Write-Host "Debezium SQL Server Source connector registered."
} catch {
    Write-Host "WARNING: Failed to register Debezium connector (may already exist): $_"
}
try {
    Invoke-RestMethod -Uri "http://localhost:8083/connectors" -Method Post -Headers $headers -Body (Get-Content -Raw "$PSScriptRoot\..\connectors\minio_s3_sink.json")
    Write-Host "MinIO S3 Sink connector registered."
} catch {
    Write-Host "WARNING: Failed to register MinIO connector (may already exist): $_"
}

Write-Host "Pipeline started successfully!"
Write-Host "  - MinIO Console:  http://localhost:9001  (user: minioadmin / pass: minioadmin)"
Write-Host "  - Kafka Connect:  http://localhost:8083/connectors"
Write-Host "  - Grafana:        http://localhost:3000  (user: admin / pass: admin)"
Write-Host "  - Prometheus:     http://localhost:9090"
