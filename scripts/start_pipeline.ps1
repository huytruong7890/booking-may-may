Write-Host "Starting CDC Pipeline Infrastructure..."
docker compose up -d --build

Write-Host "Waiting 60 seconds for SQL Server, Kafka and MinIO to be ready..."
Start-Sleep -Seconds 60

Write-Host "Initializing Database..."
Write-Host "  Waiting for SQL Server to be fully ready (additional 15s)..."
Start-Sleep -Seconds 15

# Lay ten project prefix de tim network
$projectName = (Split-Path -Leaf (Get-Location)) -replace '[^a-zA-Z0-9]', ''
$networkName = docker network ls --format "{{.Name}}" | Where-Object { $_ -match $projectName -or $_ -match 'default' } | Select-Object -First 1
if (-not $networkName) {
    $networkName = docker network ls --format "{{.Name}}" | Select-String "default" | Select-Object -First 1
}

if ($networkName) {
    Write-Host "  Using network: $networkName"
    Write-Host "  Running init_db.sql (schema + CDC + indexes)..."
    $sqlDir = (Resolve-Path "$PSScriptRoot\..\sql").Path
    docker run --rm `
        --network $networkName `
        -v "${sqlDir}:/sql" `
        mcr.microsoft.com/mssql/server:2022-latest `
        /opt/mssql-tools18/bin/sqlcmd -S sqlserver -U sa -P "Password123!" -No -i /sql/init_db.sql
    Write-Host "Database initialized."
} else {
    Write-Host "WARNING: Could not detect docker network. Skipping DB init."
}

Write-Host "Waiting for MinIO Bucket to be ready..."
$minioReady = $false
$retryCount = 0
while (-not $minioReady -and $retryCount -lt 10) {
    try {
        $response = Invoke-RestMethod -Uri "http://localhost:9000/minio/health/live" -Method Get -TimeoutSec 5 -ErrorAction Stop
        $minioReady = $true
        Write-Host "MinIO is ready."
    } catch {
        $retryCount++
        Write-Host "MinIO not ready yet (attempt $retryCount/10). Waiting 5s..."
        Start-Sleep -Seconds 5
    }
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
    Write-Host "MinIO S3 Sink (JSON) connector registered."
} catch {
    Write-Host "WARNING: Failed to register MinIO JSON connector (may already exist): $_"
}
try {
    Invoke-RestMethod -Uri "http://localhost:8083/connectors" -Method Post -Headers $headers -Body (Get-Content -Raw "$PSScriptRoot\..\connectors\minio_s3_sink_parquet.json")
    Write-Host "MinIO S3 Sink (Parquet) connector registered."
} catch {
    Write-Host "WARNING: Failed to register MinIO Parquet connector (may already exist): $_"
}

Write-Host "Pipeline started successfully!"
Write-Host ""
Write-Host "=== Service URLs ==="
Write-Host "  - Kafka UI:       http://localhost:8080"
Write-Host "  - Kafka Connect:  http://localhost:8083/connectors"
Write-Host "  - MinIO Console:  http://localhost:9001  (minioadmin / minioadmin)"
Write-Host "  - Prometheus:     http://localhost:9090"
Write-Host "  - Grafana:        http://localhost:3000  (admin / admin)"
Write-Host "  - Ticket UI:      http://localhost:5000  (run: python ticket_ui\app.py)"
Write-Host "  - Dashboard:      http://localhost:8501  (run: streamlit run analytics\dashboard.py)"
Write-Host ""
Write-Host "=== Next Steps ==="
Write-Host "  1. Kiem tra status: .\scripts\check_status.ps1"
Write-Host "  2. Sinh du lieu: python scripts\import_data.py"
Write-Host "  3. Chay simulator: python simulator\main.py"
Write-Host "  4. Validation: python validation\validate_data.py"
