<#
.SYNOPSIS
    Reproducible three-group calendar-cache benchmark runner for SlotLab M4.
.DESCRIPTION
    Compares direct-DB baseline (cache.enabled=false), Redis hot-cache (cache.enabled=true),
    and Redis outage (3 explicit windows: outage-pre, outage-switch with live `docker stop redis`,
    and outage-sustained matching the exact duration/rate/seed/input of direct-DB and hot-cache).
    Captures Prometheus snapshots, 1s Tomcat/Hikari runtime samples, MySQL Com_select deltas,
    Java BookingReconciler (A-D) + scripts/reconcile.sql (A-C + D), and produces summary.json + summary.md.
#>
param(
    [ValidateSet("smoke", "full")]
    [string]$Mode = "smoke",
    [int]$Rounds = 0,
    [int]$WarmupSeconds = 0,
    [int]$MeasureSeconds = 0,
    [int]$OutagePreSeconds = 0,
    [int]$OutageSwitchSeconds = 0,
    [int]$OutageStopAtSecond = 5,
    [int]$ReadRate = 120,
    [int]$WriteRate = 6,
    [int]$HikariMaxPool = 16,
    [int]$MaxConcurrentDbLoads = 8,
    [int]$Seed = 20260401,
    [string]$K6Image = "grafana/k6:0.54.0",
    [string]$RunName = "",
    [switch]$SkipMavenBuild,
    [switch]$KeepUp
)

$ErrorActionPreference = "Stop"

$utf8NoBom = [System.Text.UTF8Encoding]::new($false)
function Write-Utf8File {
    param([string]$Path, [string]$Content)
    [System.IO.File]::WriteAllText($Path, $Content, $utf8NoBom)
}

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$pomFile = Join-Path $repoRoot "pom.xml"
$composeProject = "slotlab-cal-bench"
$composeFile = Join-Path $repoRoot "docker-compose.calendar-bench.yml"
$seedSql = Join-Path $PSScriptRoot "seed-calendar-bench.sql"
$reconcileSql = Join-Path $repoRoot "scripts\reconcile.sql"
$samplerScript = Join-Path $PSScriptRoot "sample-runtime-metrics.ps1"
$summarizerPy = Join-Path $PSScriptRoot "summarize-calendar-bench.py"

if ($Rounds -le 0) { $Rounds = if ($Mode -eq "full") { 3 } else { 1 } }
if ($WarmupSeconds -le 0) { $WarmupSeconds = if ($Mode -eq "full") { 10 } else { 5 } }
if ($MeasureSeconds -le 0) { $MeasureSeconds = if ($Mode -eq "full") { 60 } else { 15 } }
if ($OutagePreSeconds -le 0) { $OutagePreSeconds = if ($Mode -eq "full") { 30 } else { 10 } }
if ($OutageSwitchSeconds -le 0) { $OutageSwitchSeconds = if ($Mode -eq "full") { 30 } else { 15 } }

$gitCommit = (git -C $repoRoot rev-parse --short HEAD).Trim()
if (-not $RunName) {
    $RunName = (Get-Date).ToUniversalTime().ToString("yyyyMMdd-HHmmss") + "-cal-" + $Mode
}
$runDir = Join-Path $repoRoot ("reports\" + $gitCommit + "\" + $RunName)
New-Item -ItemType Directory -Path $runDir -Force | Out-Null

$benchDay0 = (Get-Date).ToUniversalTime().AddHours(8).AddDays(1).ToString("yyyy-MM-dd")
$benchDay1 = (Get-Date).ToUniversalTime().AddHours(8).AddDays(2).ToString("yyyy-MM-dd")
$benchDay2 = (Get-Date).ToUniversalTime().AddHours(8).AddDays(3).ToString("yyyy-MM-dd")

$mysqlContainer = "slotlab-cal-mysql"
$redisContainer = "slotlab-cal-redis"
$app1Container = "slotlab-cal-app1"
$mysqlRootPwd = "slotlab_bench_root_password"
$mysqlAppUser = "slotlab"
$mysqlAppPwd = "slotlab_bench_password"
$app1Url = "http://localhost:18091"
$app2Url = "http://localhost:18092"

function Invoke-MySql {
    param([string]$Sql, [switch]$AsRoot)
    if ($AsRoot) {
        return $Sql | docker exec -i -e "MYSQL_PWD=$mysqlRootPwd" $mysqlContainer mysql -uroot --batch --raw --skip-column-names slotlab
    }
    return $Sql | docker exec -i -e "MYSQL_PWD=$mysqlAppPwd" $mysqlContainer mysql "-u$mysqlAppUser" --batch --raw --skip-column-names slotlab
}

function Reset-BenchDb {
    $seedContent = "SET @bench_day = '$benchDay0';`n" + (Get-Content -Raw -Path $seedSql)
    $null = $seedContent | docker exec -i -e "MYSQL_PWD=$mysqlAppPwd" $mysqlContainer mysql "-u$mysqlAppUser" slotlab
    if ($LASTEXITCODE -ne 0) {
        throw "Reset-BenchDb failed (exit=$LASTEXITCODE)"
    }
}

function Ensure-RedisRunningAndFlushed {
    $prevEap = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        docker compose -p $composeProject -f $composeFile start redis 2>&1 | Out-Null
        $deadline = (Get-Date).AddSeconds(30)
        while ((Get-Date) -lt $deadline) {
            $pong = docker exec $redisContainer redis-cli ping 2>$null
            if ($LASTEXITCODE -eq 0 -and ($pong -match "PONG")) {
                $null = docker exec $redisContainer redis-cli FLUSHDB 2>&1
                if ($LASTEXITCODE -ne 0) { throw "Redis FLUSHDB failed" }
                return
            }
            Start-Sleep -Milliseconds 500
        }
        throw "Timed out waiting for Redis container $redisContainer"
    } finally {
        $ErrorActionPreference = $prevEap
    }
}

function Wait-AppHealthy {
    param([string]$Url, [int]$TimeoutSeconds = 90)
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        try {
            $resp = Invoke-WebRequest -Uri "$Url/actuator/health" -UseBasicParsing -TimeoutSec 3
            if ($resp.StatusCode -eq 200) { return }
        } catch {
            Start-Sleep -Milliseconds 1000
        }
    }
    throw "Timed out waiting for healthy app at $Url"
}

function Recreate-Apps {
    param([bool]$CacheEnabled)
    $flag = if ($CacheEnabled) { "true" } else { "false" }
    Write-Host "[cal-bench] Starting app1 & app2 (cache.enabled=$flag, hikari=$HikariMaxPool, maxConcurrentDbLoads=$MaxConcurrentDbLoads)..."
    $env:SLOTLAB_CAL_CACHE_ENABLED = $flag
    $env:SLOTLAB_CAL_HIKARI_MAX_POOL = "$HikariMaxPool"
    $env:SLOTLAB_CAL_MAX_CONCURRENT_DB_LOADS = "$MaxConcurrentDbLoads"
    $env:SLOTLAB_CAL_LOCK_STRATEGY = "V2_CARD_HASHED"
    $env:SLOTLAB_CAL_TTL_MS = "10000"
    $env:SLOTLAB_CAL_JITTER_MS = "2000"
    $env:SLOTLAB_CAL_REDIS_TIMEOUT = "300ms"
    $env:SLOTLAB_CAL_REDIS_CONNECT_TIMEOUT = "300ms"
    $prevEap = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        docker compose -p $composeProject -f $composeFile up -d --force-recreate app1 app2 2>&1 | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "docker compose recreate app1/app2 failed (exit=$LASTEXITCODE)" }
    } finally {
        $ErrorActionPreference = $prevEap
    }
    Wait-AppHealthy -Url $app1Url
    Wait-AppHealthy -Url $app2Url
}

function Save-Prometheus {
    param([string]$App1Out, [string]$App2Out)
    Write-Utf8File -Path $App1Out -Content (Invoke-WebRequest -Uri "$app1Url/actuator/prometheus" -UseBasicParsing -TimeoutSec 10).Content
    Write-Utf8File -Path $App2Out -Content (Invoke-WebRequest -Uri "$app2Url/actuator/prometheus" -UseBasicParsing -TimeoutSec 10).Content
}

function Get-MySqlSnapshot {
    $statusSql = @"
SHOW GLOBAL STATUS WHERE Variable_name IN (
  'Com_select', 'Questions', 'Queries', 'Threads_running',
  'Innodb_row_lock_waits', 'Innodb_row_lock_time'
);
"@
    $rows = Invoke-MySql -AsRoot -Sql $statusSql
    $map = [ordered]@{}
    foreach ($line in $rows) {
        if ([string]::IsNullOrWhiteSpace($line)) { continue }
        $parts = $line -split "`t"
        if ($parts.Length -ge 2) {
            $v = 0L
            [void][long]::TryParse($parts[1], [ref]$v)
            $map[$parts[0]] = $v
        }
    }
    $countsRow = Invoke-MySql -Sql "SELECT COUNT(*), SUM(status='CONFIRMED'), SUM(status='CANCELLED'), SUM(status='HELD') FROM reservation;"
    $claimRow = Invoke-MySql -Sql "SELECT COUNT(*) FROM slot_claim;"
    $cParts = ($countsRow -join "") -split "`t"
    $map["reservation_total"] = if ($cParts.Length -ge 1 -and $cParts[0] -ne "NULL") { [long]$cParts[0] } else { 0L }
    $map["reservation_confirmed"] = if ($cParts.Length -ge 2 -and $cParts[1] -ne "NULL") { [long]$cParts[1] } else { 0L }
    $map["reservation_cancelled"] = if ($cParts.Length -ge 3 -and $cParts[2] -ne "NULL") { [long]$cParts[2] } else { 0L }
    $map["reservation_held"] = if ($cParts.Length -ge 4 -and $cParts[3] -ne "NULL") { [long]$cParts[3] } else { 0L }
    $map["slot_claim_total"] = [long](($claimRow -join "").Trim())
    return $map
}

function Invoke-K6Calendar {
    param(
        [string]$OutDir,
        [hashtable]$EnvVars
    )
    $benchMount = ($PSScriptRoot -replace '\\', '/')
    $outMount = ($OutDir -replace '\\', '/')
    $args = @(
        "run", "--rm",
        "--network", "slotlab-cal-bench-net",
        "-v", "${benchMount}:/scripts:ro",
        "-v", "${outMount}:/out"
    )
    foreach ($k in $EnvVars.Keys) {
        $args += "-e"
        $args += "$k=$($EnvVars[$k])"
    }
    $args += "-e"; $args += "APP_URLS=http://app1:8080,http://app2:8080"
    $args += "-e"; $args += "SUMMARY_OUT=/out/k6-summary.json"
    $args += $K6Image
    $args += "run"
    $args += "/scripts/k6-calendar-read.js"
    $prevEap = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        & docker @args 2>&1 | Out-Host
        $exitCode = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $prevEap
    }
    if ($exitCode -ne 0) {
        throw "k6 execution failed (exit=$exitCode)"
    }
}

function Invoke-Reconcilers {
    param([string]$OutDir, [string]$CutoffIso)
    $javaOut = docker exec $app1Container java -jar /app/app.jar `
        --spring.main.web-application-type=none `
        --spring.main.banner-mode=off `
        --logging.level.root=ERROR `
        --spring.flyway.enabled=false `
        --spring.datasource.hikari.maximum-pool-size=2 `
        --slotlab.expiry.scheduler-enabled=false `
        --slotlab.calendar.cache.enabled=false `
        --slotlab.reconcile.run-once=true `
        "--slotlab.reconcile.cutoff=$CutoffIso"
    $javaExit = $LASTEXITCODE
    Write-Utf8File -Path (Join-Path $OutDir "reconcile-java.json") -Content (($javaOut -join "`n").Trim() + "`n")
    if ($javaExit -ne 0) {
        throw "Java BookingReconciler reported anomalies (exit=$javaExit): $javaOut"
    }

    $cutoffMysql = ([DateTimeOffset]::Parse($CutoffIso)).ToUniversalTime().ToString("yyyy-MM-dd HH:mm:ss.ffffff")
    $sqlBody = "SET @reconcile_cutoff = '$cutoffMysql';`n" + (Get-Content -Raw -Path $reconcileSql)
    $sqlOut = $sqlBody | docker exec -i -e "MYSQL_PWD=$mysqlAppPwd" $mysqlContainer mysql "-u$mysqlAppUser" --batch --raw slotlab
    if ($LASTEXITCODE -ne 0) {
        throw "scripts/reconcile.sql failed (exit=$LASTEXITCODE)"
    }
    Write-Utf8File -Path (Join-Path $OutDir "reconcile-sql.tsv") -Content (($sqlOut -join "`n").Trim() + "`n")
}

function Run-MeasuredWindow {
    param(
        [string]$WindowDir,
        [int]$DurationSec,
        [int]$WindowSeed,
        [string]$RunTag,
        [int]$StopRedisAtSecond = 0,
        [bool]$RunReconcile = $true
    )
    New-Item -ItemType Directory -Path $WindowDir -Force | Out-Null

    $mysqlBefore = Get-MySqlSnapshot
    Write-Utf8File -Path (Join-Path $WindowDir "mysql-before.json") -Content ($mysqlBefore | ConvertTo-Json -Depth 5)
    Save-Prometheus -App1Out (Join-Path $WindowDir "prom-app1-before.txt") -App2Out (Join-Path $WindowDir "prom-app2-before.txt")

    $stopFlag = Join-Path $WindowDir "sampler.stop"
    if (Test-Path $stopFlag) { Remove-Item -Path $stopFlag -Force }
    $samplerProc = Start-Process -FilePath "powershell" -ArgumentList @(
        "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", $samplerScript,
        "-OutFile", (Join-Path $WindowDir "runtime-samples.jsonl"),
        "-StopFile", $stopFlag,
        "-App1Url", $app1Url,
        "-App2Url", $app2Url,
        "-IntervalMs", "1000"
    ) -PassThru -WindowStyle Hidden

    $stopperJob = $null
    if ($StopRedisAtSecond -gt 0) {
        $eventPath = Join-Path $WindowDir "outage-event.json"
        $stopperJob = Start-Job -ScriptBlock {
            param($delaySec, $container, $outPath)
            $ErrorActionPreference = "Continue"
            Start-Sleep -Seconds $delaySec
            $tStart = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ss.fffZ")
            docker stop $container 2>&1 | Out-Null
            $exitCode = $LASTEXITCODE
            $tDone = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ss.fffZ")
            $obj = [ordered]@{
                action = "docker stop $container"
                delay_seconds = $delaySec
                stop_started_utc = $tStart
                stop_completed_utc = $tDone
                exit_code = $exitCode
            }
            $utf8 = [System.Text.UTF8Encoding]::new($false)
            [System.IO.File]::WriteAllText($outPath, ($obj | ConvertTo-Json -Depth 4), $utf8)
        } -ArgumentList $StopRedisAtSecond, $redisContainer, $eventPath
    }

    try {
        Invoke-K6Calendar -OutDir $WindowDir -EnvVars @{
            BENCH_DAY   = $benchDay0
            BENCH_DAY_1 = $benchDay1
            BENCH_DAY_2 = $benchDay2
            READ_RATE   = "$ReadRate"
            WRITE_RATE  = "$WriteRate"
            DURATION    = "${DurationSec}s"
            SEED        = "$WindowSeed"
            RUN_TAG     = $RunTag
        }
    } finally {
        if ($stopperJob) {
            Wait-Job -Job $stopperJob -Timeout 30 | Out-Null
            Receive-Job -Job $stopperJob | Out-Null
            Remove-Job -Job $stopperJob -Force | Out-Null
        }
        Write-Utf8File -Path $stopFlag -Content "stop"
        if ($samplerProc -and -not $samplerProc.HasExited) {
            $samplerProc.WaitForExit(5000) | Out-Null
            if (-not $samplerProc.HasExited) { $samplerProc.Kill() }
        }
        Remove-Item -Path $stopFlag -Force -ErrorAction SilentlyContinue
    }

    Save-Prometheus -App1Out (Join-Path $WindowDir "prom-app1-after.txt") -App2Out (Join-Path $WindowDir "prom-app2-after.txt")
    $mysqlAfter = Get-MySqlSnapshot
    Write-Utf8File -Path (Join-Path $WindowDir "mysql-after.json") -Content ($mysqlAfter | ConvertTo-Json -Depth 5)

    if ($RunReconcile) {
        $cutoffIso = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ss.ffffffZ")
        Invoke-Reconcilers -OutDir $WindowDir -CutoffIso $cutoffIso
    }
}

Write-Host "[cal-bench] Repo=$repoRoot Commit=$gitCommit Mode=$Mode RunDir=$runDir"
Write-Host "[cal-bench] Days=$benchDay0,$benchDay1,$benchDay2 ReadRate=$ReadRate WriteRate=$WriteRate Rounds=$Rounds Measure=${MeasureSeconds}s"

$expectedWindows = @()
for ($r = 1; $r -le $Rounds; $r++) {
    $expectedWindows += [ordered]@{ group = "direct-db"; round = $r; duration_seconds = $MeasureSeconds; seed = ($Seed + $r * 100); run_tag = "cal-r$r"; reconcile_required = $true }
    $expectedWindows += [ordered]@{ group = "hot-cache"; round = $r; duration_seconds = $MeasureSeconds; seed = ($Seed + $r * 100); run_tag = "cal-r$r"; reconcile_required = $true }
    $expectedWindows += [ordered]@{ group = "outage-pre"; round = $r; duration_seconds = $OutagePreSeconds; seed = ($Seed + $r * 100 + 1); run_tag = "cal-r$r-pre"; reconcile_required = $false }
    $expectedWindows += [ordered]@{ group = "outage-switch"; round = $r; duration_seconds = $OutageSwitchSeconds; seed = ($Seed + $r * 100 + 2); run_tag = "cal-r$r-switch"; reconcile_required = $true }
    $expectedWindows += [ordered]@{ group = "outage-sustained"; round = $r; duration_seconds = $MeasureSeconds; seed = ($Seed + $r * 100); run_tag = "cal-r$r"; reconcile_required = $true }
}

$manifest = [ordered]@{
    git_commit = $gitCommit
    mode = $Mode
    bench_days = @($benchDay0, $benchDay1, $benchDay2)
    rounds = $Rounds
    warmup_seconds = $WarmupSeconds
    measure_seconds = $MeasureSeconds
    outage_pre_seconds = $OutagePreSeconds
    outage_switch_seconds = $OutageSwitchSeconds
    outage_stop_at_second = $OutageStopAtSecond
    read_rate = $ReadRate
    write_rate = $WriteRate
    hikari_max_pool = $HikariMaxPool
    max_concurrent_db_loads = $MaxConcurrentDbLoads
    redis_timeout = "300ms"
    redis_connect_timeout = "300ms"
    ttl_ms = 10000
    jitter_ms = 2000
    seed = $Seed
    topology = [ordered]@{
        mysql = "mysql:8.4 (2 CPU, 2g RAM, no host port)"
        redis = "redis:7.4-alpine (0.5 CPU, 256m RAM, no host port)"
        app1 = "slotlab-cal-bench:local (1 CPU, 1g RAM, 127.0.0.1:18091)"
        app2 = "slotlab-cal-bench:local (1 CPU, 1g RAM, 127.0.0.1:18092)"
    }
    expected_windows = $expectedWindows
    started_utc = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
}
Write-Utf8File -Path (Join-Path $runDir "manifest.json") -Content ($manifest | ConvertTo-Json -Depth 6)

try {
    if (-not $SkipMavenBuild) {
        Write-Host "[cal-bench] Packaging SlotLab JAR via Maven (mvn -o package -DskipTests)..."
        mvn -o -f $pomFile package -DskipTests
        if ($LASTEXITCODE -ne 0) { throw "Maven JAR package failed (exit=$LASTEXITCODE)" }
    }
    $builtJar = Get-ChildItem -Path (Join-Path $repoRoot "target") -Filter "slotlab-*.jar" -ErrorAction SilentlyContinue |
        Where-Object { $_.Name -notlike "*.original" } |
        Select-Object -First 1
    if (-not $builtJar) {
        throw "No packaged target/slotlab-*.jar found; run without -SkipMavenBuild"
    }
    Write-Host "[cal-bench] Using packaged JAR: $($builtJar.Name) (LastWriteTimeUtc=$($builtJar.LastWriteTimeUtc.ToString('yyyy-MM-ddTHH:mm:ssZ')))"

    Write-Host "[cal-bench] Building M4 app image and starting MySQL + Redis (project=$composeProject)..."
    $prevEap = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        docker compose -p $composeProject -f $composeFile build app1 2>&1 | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "docker compose build app1 failed (exit=$LASTEXITCODE)" }
        docker compose -p $composeProject -f $composeFile up -d mysql redis 2>&1 | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "docker compose up mysql/redis failed (exit=$LASTEXITCODE)" }

        $mysqlReady = $false
        for ($i = 0; $i -lt 45; $i++) {
            $ping = docker exec -e "MYSQL_PWD=$mysqlAppPwd" $mysqlContainer mysqladmin ping -h localhost "-u$mysqlAppUser" 2>$null
            if ($LASTEXITCODE -eq 0 -and ($ping -match "mysqld is alive")) { $mysqlReady = $true; break }
            Start-Sleep -Seconds 2
        }
        if (-not $mysqlReady) { throw "MySQL container did not become healthy" }
    } finally {
        $ErrorActionPreference = $prevEap
    }

    Ensure-RedisRunningAndFlushed

    for ($round = 1; $round -le $Rounds; $round++) {
        $roundSeed = $Seed + $round * 100
        $roundTag = "cal-r$round"

        # ------------------------------------------------------------------
        # Group A: direct-db (cache.enabled=false)
        # ------------------------------------------------------------------
        Write-Host "`n[cal-bench] === Round $round/$Rounds | Group A: direct-db ==="
        Ensure-RedisRunningAndFlushed
        Recreate-Apps -CacheEnabled $false
        Reset-BenchDb

        $warmDirA = Join-Path $runDir ("raw\direct-db\round-$round\warmup")
        New-Item -ItemType Directory -Path $warmDirA -Force | Out-Null
        Invoke-K6Calendar -OutDir $warmDirA -EnvVars @{
            BENCH_DAY   = $benchDay0
            BENCH_DAY_1 = $benchDay1
            BENCH_DAY_2 = $benchDay2
            READ_RATE   = "$ReadRate"
            WRITE_RATE  = "0"
            DURATION    = "${WarmupSeconds}s"
            SEED        = "$($roundSeed + 9000)"
            RUN_TAG     = "warm-a-r$round"
        }

        Reset-BenchDb
        Run-MeasuredWindow `
            -WindowDir (Join-Path $runDir "raw\direct-db\round-$round") `
            -DurationSec $MeasureSeconds `
            -WindowSeed $roundSeed `
            -RunTag $roundTag `
            -RunReconcile $true

        # ------------------------------------------------------------------
        # Group B: hot-cache (cache.enabled=true, Redis UP, pre-warmed)
        # ------------------------------------------------------------------
        Write-Host "`n[cal-bench] === Round $round/$Rounds | Group B: hot-cache ==="
        Ensure-RedisRunningAndFlushed
        Recreate-Apps -CacheEnabled $true
        Reset-BenchDb

        $warmDirB = Join-Path $runDir ("raw\hot-cache\round-$round\warmup")
        New-Item -ItemType Directory -Path $warmDirB -Force | Out-Null
        Invoke-K6Calendar -OutDir $warmDirB -EnvVars @{
            BENCH_DAY   = $benchDay0
            BENCH_DAY_1 = $benchDay1
            BENCH_DAY_2 = $benchDay2
            READ_RATE   = "$ReadRate"
            WRITE_RATE  = "0"
            DURATION    = "${WarmupSeconds}s"
            SEED        = "$($roundSeed + 9000)"
            RUN_TAG     = "warm-b-r$round"
        }

        Run-MeasuredWindow `
            -WindowDir (Join-Path $runDir "raw\hot-cache\round-$round") `
            -DurationSec $MeasureSeconds `
            -WindowSeed $roundSeed `
            -RunTag $roundTag `
            -RunReconcile $true

        # ------------------------------------------------------------------
        # Group C: redis-outage (3 explicit windows: pre -> switch -> sustained)
        # ------------------------------------------------------------------
        Write-Host "`n[cal-bench] === Round $round/$Rounds | Group C: redis-outage (pre -> switch -> sustained) ==="
        Ensure-RedisRunningAndFlushed
        Recreate-Apps -CacheEnabled $true
        Reset-BenchDb

        $warmDirC = Join-Path $runDir ("raw\outage-pre\round-$round\warmup")
        New-Item -ItemType Directory -Path $warmDirC -Force | Out-Null
        Invoke-K6Calendar -OutDir $warmDirC -EnvVars @{
            BENCH_DAY   = $benchDay0
            BENCH_DAY_1 = $benchDay1
            BENCH_DAY_2 = $benchDay2
            READ_RATE   = "$ReadRate"
            WRITE_RATE  = "0"
            DURATION    = "${WarmupSeconds}s"
            SEED        = "$($roundSeed + 9000)"
            RUN_TAG     = "warm-c-r$round"
        }

        # Window C1: outage-pre (Redis healthy)
        Write-Host "[cal-bench]   Window C1: outage-pre (${OutagePreSeconds}s, Redis UP)"
        Run-MeasuredWindow `
            -WindowDir (Join-Path $runDir "raw\outage-pre\round-$round") `
            -DurationSec $OutagePreSeconds `
            -WindowSeed ($roundSeed + 1) `
            -RunTag "$roundTag-pre" `
            -RunReconcile $false

        # Window C2: outage-switch (docker stop redis at t=OutageStopAtSecond)
        Write-Host "[cal-bench]   Window C2: outage-switch (${OutageSwitchSeconds}s, docker stop redis at t=${OutageStopAtSecond}s)"
        Run-MeasuredWindow `
            -WindowDir (Join-Path $runDir "raw\outage-switch\round-$round") `
            -DurationSec $OutageSwitchSeconds `
            -WindowSeed ($roundSeed + 2) `
            -RunTag "$roundTag-switch" `
            -StopRedisAtSecond $OutageStopAtSecond `
            -RunReconcile $true

        # Window C3: outage-sustained (Redis STILL stopped; reset DB so input/seed/duration match direct-db & hot-cache identically)
        Write-Host "[cal-bench]   Window C3: outage-sustained (${MeasureSeconds}s, Redis DOWN, identical input/seed to direct-db & hot-cache)"
        Reset-BenchDb
        Run-MeasuredWindow `
            -WindowDir (Join-Path $runDir "raw\outage-sustained\round-$round") `
            -DurationSec $MeasureSeconds `
            -WindowSeed $roundSeed `
            -RunTag $roundTag `
            -RunReconcile $true

        # Restart Redis after round completes
        Ensure-RedisRunningAndFlushed
    }

    Write-Host "`n[cal-bench] Summarizing benchmark run..."
    python $summarizerPy $runDir
    if ($LASTEXITCODE -ne 0) {
        throw "summarize-calendar-bench.py failed (exit=$LASTEXITCODE)"
    }
    Write-Host "[cal-bench] DONE. Summary written to $runDir\summary.md"
} finally {
    if (-not $KeepUp) {
        Write-Host "[cal-bench] Tearing down calendar bench containers (project=$composeProject)..."
        $prevEap = $ErrorActionPreference
        $ErrorActionPreference = "Continue"
        docker compose -p $composeProject -f $composeFile down -v 2>&1 | Out-Null
        $ErrorActionPreference = $prevEap
    }
}
