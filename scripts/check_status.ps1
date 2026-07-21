# check_status.ps1 — Kiểm tra toàn bộ trạng thái CDC Pipeline
# Chạy: .\scripts\check_status.ps1

$ErrorActionPreference = "SilentlyContinue"

function Write-Header($text) {
    Write-Host ""
    Write-Host ("─" * 65) -ForegroundColor DarkGray
    Write-Host "  $text" -ForegroundColor Cyan
    Write-Host ("─" * 65) -ForegroundColor DarkGray
}

function Write-Pass($msg)  { Write-Host "  ✅  $msg" -ForegroundColor Green }
function Write-Fail($msg)  { Write-Host "  ❌  $msg" -ForegroundColor Red }
function Write-Warn($msg)  { Write-Host "  ⚠️   $msg" -ForegroundColor Yellow }
function Write-Info($msg)  { Write-Host "  ℹ️   $msg" -ForegroundColor Gray }

# ── HEADER ───────────────────────────────────────────────────
Write-Host ""
Write-Host "═══════════════════════════════════════════════════════════════" -ForegroundColor Blue
Write-Host "  CDC PIPELINE STATUS CHECK" -ForegroundColor White
Write-Host "  FlightBooking PNR | $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss')" -ForegroundColor Gray
Write-Host "═══════════════════════════════════════════════════════════════" -ForegroundColor Blue

# ── [1] Docker Services ──────────────────────────────────────
Write-Header "[1] Docker Services"
$services = @(
    "zookeeper", "kafka", "sqlserver", "minio",
    "connect", "kafka-ui", "prometheus", "grafana"
)
$dockerPs = docker compose ps --format json 2>$null | ConvertFrom-Json

foreach ($svc in $services) {
    $found = $dockerPs | Where-Object { $_.Service -eq $svc }
    if ($found) {
        $state = $found.State
        $health = $found.Health
        $info = if ($health) { "$state ($health)" } else { $state }
        if ($state -eq "running") {
            Write-Pass "$($svc.PadRight(15)) $info"
        } else {
            Write-Fail "$($svc.PadRight(15)) $info"
        }
    } else {
        Write-Fail "$($svc.PadRight(15)) NOT FOUND"
    }
}

# ── [2] Kafka Connect API ─────────────────────────────────────
Write-Header "[2] Kafka Connect API"
try {
    $connectInfo = Invoke-RestMethod -Uri "http://localhost:8083/" -TimeoutSec 5 -ErrorAction Stop
    Write-Pass "Kafka Connect API reachable"
    Write-Info "Version: $($connectInfo.version) | Kafka Cluster: $($connectInfo.kafka_cluster_id)"
} catch {
    Write-Fail "Kafka Connect không phản hồi tại localhost:8083"
}

# ── [3] Connector Status ──────────────────────────────────────
Write-Header "[3] Connector Status"
$connectors = @(
    "sqlserver-source-pnr-v2",
    "minio-s3-sink-pnr-v2",
    "minio-s3-sink-parquet"
)

foreach ($name in $connectors) {
    try {
        $status = Invoke-RestMethod -Uri "http://localhost:8083/connectors/$name/status" -TimeoutSec 5 -ErrorAction Stop
        $state  = $status.connector.state
        $tasks  = $status.tasks | ForEach-Object { $_.state } | Join-String -Separator ", "

        if ($state -eq "RUNNING") {
            Write-Pass "$($name.PadRight(40)) $state  [tasks: $tasks]"
        } elseif ($state -eq "PAUSED") {
            Write-Warn "$($name.PadRight(40)) $state  [tasks: $tasks]"
        } else {
            Write-Fail "$($name.PadRight(40)) $state  [tasks: $tasks]"
        }
    } catch {
        Write-Warn "$($name.PadRight(40)) NOT REGISTERED"
    }
}

# ── [4] Kafka Topics ──────────────────────────────────────────
Write-Header "[4] Kafka Topics"
$expectedTopics = @(
    "FlightBookingCDC.dbo.pnr_records",
    "FlightBookingCDC.dbo.passengers",
    "FlightBookingCDC.dbo.flight_segments",
    "FlightBookingCDC.dbo.tickets",
    "FlightBookingCDC.dbo.payments",
    "FlightBookingCDC.dbo.booking_events"
)

try {
    $topicsList = docker exec $(docker compose ps -q kafka) /kafka/bin/kafka-topics.sh `
        --bootstrap-server kafka:29092 --list 2>$null
    foreach ($topic in $expectedTopics) {
        $tableName = $topic.Split(".")[-1]
        if ($topicsList -match [regex]::Escape($topic)) {
            Write-Pass $tableName.PadRight(30) + "Topic exists"
        } else {
            Write-Warn $tableName.PadRight(30) + "Topic not found yet"
        }
    }
} catch {
    Write-Warn "Không thể kiểm tra Kafka topics (cần docker exec)"
}

# ── [5] MinIO ────────────────────────────────────────────────
Write-Header "[5] MinIO Storage"
try {
    $health = Invoke-RestMethod -Uri "http://localhost:9000/minio/health/live" -TimeoutSec 5 -ErrorAction Stop
    Write-Pass "MinIO API healthy at localhost:9000"
} catch {
    Write-Fail "MinIO không phản hồi"
}

# Kiểm tra bucket và objects
try {
    $tables = @("pnr_records","passengers","flight_segments","tickets","payments","booking_events")
    foreach ($t in $tables) {
        $prefix = "topics/FlightBookingCDC.dbo.$t/"
        $count = docker exec $(docker compose ps -q minio) /usr/bin/mc `
            ls myminio/flight-booking-datalake/$prefix --recursive 2>$null | Measure-Object -Line | Select-Object -ExpandProperty Lines
        if ($count -gt 0) {
            Write-Pass "$($t.PadRight(25)) $count files in MinIO"
        } else {
            Write-Warn "$($t.PadRight(25)) 0 files (chưa có CDC data)"
        }
    }
} catch {
    Write-Info "Skipping MinIO file count check (cần mc tool)"
}

# ── [6] Service URLs ──────────────────────────────────────────
Write-Header "[6] Service URLs Summary"
$urls = @{
    "Kafka UI"       = "http://localhost:8080"
    "Kafka Connect"  = "http://localhost:8083/connectors"
    "MinIO Console"  = "http://localhost:9001"
    "Prometheus"     = "http://localhost:9090"
    "Grafana"        = "http://localhost:3000"
    "Ticket UI"      = "http://localhost:5000  (python ticket_ui\app.py)"
    "Dashboard"      = "http://localhost:8501  (streamlit run analytics\dashboard.py)"
}

foreach ($svc in $urls.Keys) {
    Write-Host "  $($svc.PadRight(18)) → $($urls[$svc])" -ForegroundColor Cyan
}

# ── Summary ───────────────────────────────────────────────────
Write-Host ""
Write-Host "═══════════════════════════════════════════════════════════════" -ForegroundColor Blue
Write-Host "  Nếu có lỗi: docker compose logs <service_name>" -ForegroundColor Gray
Write-Host "  Reset: python scripts\clean_db.py && python scripts\clear_minio.py" -ForegroundColor Gray
Write-Host "═══════════════════════════════════════════════════════════════" -ForegroundColor Blue
Write-Host ""
