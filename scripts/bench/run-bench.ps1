<#
.SYNOPSIS
    Reproducible A/B/C lock-granularity benchmark runner for SlotLab M3.
.DESCRIPTION
    Orchestrates fixed-quota dual-instance Docker Compose (MySQL 8.4 + app1 + app2),
    rotates strategies across rounds (A,B,C / B,C,A / C,A,B), runs warmup + measured
    k6 workloads alongside performance_schema.data_lock_waits sampling, verifies
    BookingReconciler (A-D) and scripts/reconcile.sql (A-C + D at explicit UTC cutoff),
    and generates summary.json + summary.md via scripts/bench/summarize-bench.py.
#>
param(
    [ValidateSet("smoke", "full")]
    [string]$Mode = "smoke",
    [string[]]$Scenarios = @("multi-card", "mixed", "hotspot"),
    [string[]]$Strategies = @("V1_POOL", "V2_CARD", "V2_CARD_HASHED"),
    [int]$Rounds = 0,
    [int]$WarmupSeconds = 0,
    [int]$MeasureSeconds = 0,
    [int]$Rate = 30,
    [int]$HotspotRounds = 0,
    [int]$HikariMaxPool = 16,
    [int]$Seed = 20260301,
    [string]$K6Image = "grafana/k6:0.54.0",
    [string]$RunName = "",
    [switch]$KeepUp
)

$ErrorActionPreference = "Stop"

# Normalize comma-separated lists (Windows PowerShell -File passes "a,b,c" as a 1-element array)
$Scenarios = @($Scenarios | ForEach-Object { $_ -split ',' } | ForEach-Object { $_.Trim() } | Where-Object { $_ })
$Strategies = @($Strategies | ForEach-Object { $_ -split ',' } | ForEach-Object { $_.Trim() } | Where-Object { $_ })
foreach ($sc in $Scenarios) {
    if ($sc -notin @("multi-card", "mixed", "hotspot")) {
        throw "Unknown scenario: $sc (expected multi-card, mixed, or hotspot)"
    }
}
foreach ($st in $Strategies) {
    if ($st -notin @("V1_POOL", "V2_CARD", "V2_CARD_HASHED")) {
        throw "Unknown strategy: $st (expected V1_POOL, V2_CARD, or V2_CARD_HASHED)"
    }
}

$utf8NoBom = [System.Text.UTF8Encoding]::new($false)
function Write-Utf8File {
    param([string]$Path, [string]$Content)
    [System.IO.File]::WriteAllText($Path, $Content, $utf8NoBom)
}

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$composeFile = Join-Path $repoRoot "docker-compose.bench.yml"
$seedSql = Join-Path $PSScriptRoot "seed-bench.sql"
$reconcileSql = Join-Path $repoRoot "scripts\reconcile.sql"
$samplerScript = Join-Path $PSScriptRoot "sample-lock-waits.ps1"
$summarizerPy = Join-Path $PSScriptRoot "summarize-bench.py"

if ($Rounds -le 0) { $Rounds = if ($Mode -eq "full") { 3 } else { 1 } }
if ($WarmupSeconds -le 0) { $WarmupSeconds = if ($Mode -eq "full") { 30 } else { 5 } }
if ($MeasureSeconds -le 0) { $MeasureSeconds = if ($Mode -eq "full") { 180 } else { 15 } }
if ($HotspotRounds -le 0) { $HotspotRounds = if ($Mode -eq "full") { 30 } else { 2 } }

$gitCommit = (git -C $repoRoot rev-parse --short HEAD).Trim()
if (-not $RunName) {
    $RunName = (Get-Date).ToUniversalTime().ToString("yyyyMMdd-HHmmss") + "-" + $Mode
}
$runDir = Join-Path $repoRoot ("reports\" + $gitCommit + "\" + $RunName)
New-Item -ItemType Directory -Path $runDir -Force | Out-Null

$benchDay = (Get-Date).ToUniversalTime().AddHours(8).AddDays(1).ToString("yyyy-MM-dd")
$mysqlContainer = "slotlab-bench-mysql"
$mysqlRootPwd = "slotlab_bench_root_password"
$mysqlAppUser = "slotlab"
$mysqlAppPwd = "slotlab_bench_password"

function Invoke-MySql {
    param([string]$Sql, [switch]$AsRoot)
    if ($AsRoot) {
        return $Sql | docker exec -i -e "MYSQL_PWD=$mysqlRootPwd" $mysqlContainer mysql -uroot --batch --raw --skip-column-names slotlab
    }
    return $Sql | docker exec -i -e "MYSQL_PWD=$mysqlAppPwd" $mysqlContainer mysql "-u$mysqlAppUser" --batch --raw --skip-column-names slotlab
}

function Reset-BenchDb {
    $seedContent = "SET @bench_day = '$benchDay';`n" + (Get-Content -Raw -Path $seedSql)
    $null = $seedContent | docker exec -i -e "MYSQL_PWD=$mysqlAppPwd" $mysqlContainer mysql "-u$mysqlAppUser" slotlab
    if ($LASTEXITCODE -ne 0) {
        throw "Reset-BenchDb failed (exit=$LASTEXITCODE)"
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

function Switch-Strategy {
    param([string]$Strategy)
    Write-Host "[bench] Switching both instances to strategy=$Strategy (HikariMaxPool=$HikariMaxPool)..."
    $env:SLOTLAB_BENCH_LOCK_STRATEGY = $Strategy
    $env:SLOTLAB_BENCH_HIKARI_MAX_POOL = "$HikariMaxPool"
    $env:SLOTLAB_BENCH_EXPIRY_SCHEDULER = "false"
    docker compose -f $composeFile up -d --force-recreate app1 app2 | Out-Null
    Wait-AppHealthy -Url "http://localhost:18081"
    Wait-AppHealthy -Url "http://localhost:18082"
}

function Save-Prometheus {
    param([string]$App1Out, [string]$App2Out)
    Write-Utf8File -Path $App1Out -Content (Invoke-WebRequest -Uri "http://localhost:18081/actuator/prometheus" -UseBasicParsing -TimeoutSec 10).Content
    Write-Utf8File -Path $App2Out -Content (Invoke-WebRequest -Uri "http://localhost:18082/actuator/prometheus" -UseBasicParsing -TimeoutSec 10).Content
}

function Get-InnoDbRowLockStats {
    $rows = Invoke-MySql -AsRoot -Sql "SHOW GLOBAL STATUS LIKE 'Innodb_row_lock%';"
    $map = @{}
    foreach ($line in $rows) {
        if ([string]::IsNullOrWhiteSpace($line)) { continue }
        $parts = $line -split "`t"
        if ($parts.Length -ge 2) {
            $v = 0L
            [void][long]::TryParse($parts[1], [ref]$v)
            $map[$parts[0]] = $v
        }
    }
    return $map
}

function Invoke-K6Script {
    param(
        [string]$ScriptRelName,
        [string]$OutDir,
        [hashtable]$EnvVars
    )
    $nativeK6 = Get-Command k6 -ErrorAction SilentlyContinue
    if ($nativeK6) {
        $prevEnv = @{}
        $allVars = @{}
        foreach ($k in $EnvVars.Keys) { $allVars[$k] = [string]$EnvVars[$k] }
        $allVars["APP_URLS"] = "http://localhost:18081,http://localhost:18082"
        $allVars["SUMMARY_OUT"] = (Join-Path $OutDir "k6-summary.json")
        foreach ($k in $allVars.Keys) {
            $prevEnv[$k] = [System.Environment]::GetEnvironmentVariable($k)
            [System.Environment]::SetEnvironmentVariable($k, $allVars[$k])
        }
        try {
            & $nativeK6.Source run (Join-Path $PSScriptRoot $ScriptRelName)
            if ($LASTEXITCODE -ne 0) { throw "k6 execution failed for $ScriptRelName (exit=$LASTEXITCODE)" }
        } finally {
            foreach ($k in $prevEnv.Keys) {
                [System.Environment]::SetEnvironmentVariable($k, $prevEnv[$k])
            }
        }
        return
    }

    $benchMount = ($PSScriptRoot -replace '\\', '/')
    $outMount = ($OutDir -replace '\\', '/')
    $args = @(
        "run", "--rm",
        "--network", "slotlab-bench-net",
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
    $args += "/scripts/$ScriptRelName"
    & docker @args
    if ($LASTEXITCODE -ne 0) {
        throw "k6 execution failed for $ScriptRelName (exit=$LASTEXITCODE)"
    }
}

function Invoke-Reconcilers {
    param([string]$OutDir, [string]$CutoffIso)
    # 1. Java BookingReconciler (A-D including application-level start_at verification)
    $javaOut = docker exec slotlab-bench-app1 java -jar /app/app.jar `
        --spring.main.web-application-type=none `
        --spring.main.banner-mode=off `
        --logging.level.root=ERROR `
        --spring.flyway.enabled=false `
        --spring.datasource.hikari.maximum-pool-size=2 `
        --slotlab.expiry.scheduler-enabled=false `
        --slotlab.reconcile.run-once=true `
        "--slotlab.reconcile.cutoff=$CutoffIso"
    $javaExit = $LASTEXITCODE
    $jsonLine = ($javaOut | Where-Object { $_.Trim().StartsWith("{") } | Select-Object -Last 1)
    if (-not $jsonLine) {
        throw "BookingReconciler CLI produced no JSON output: $javaOut"
    }
    Write-Utf8File -Path (Join-Path $OutDir "reconciler-java.json") -Content ($jsonLine + "`n")
    if ($javaExit -ne 0) {
        throw "BookingReconciler reported anomalies (exit=$javaExit): $jsonLine"
    }

    # 2. Independent SQL reconciler (A-C + D with explicit @reconcile_cutoff)
    $cutoffMysql = ([DateTime]::Parse($CutoffIso).ToUniversalTime()).ToString("yyyy-MM-dd HH:mm:ss.ffffff")
    $sqlA = (Invoke-MySql -Sql "SELECT COUNT(*) FROM (SELECT r.id FROM reservation r LEFT JOIN slot_claim c ON c.reservation_id = r.id GROUP BY r.id, r.status, r.start_slot, r.n_slots HAVING (r.status IN ('HELD','CONFIRMED') AND (COUNT(c.slot_no) <> r.n_slots OR MIN(c.slot_no) <> r.start_slot OR MAX(c.slot_no) <> r.start_slot + r.n_slots - 1)) OR (r.status IN ('CANCELLED','EXPIRED') AND COUNT(c.slot_no) > 0)) t;").Trim()
    $sqlB = (Invoke-MySql -Sql "SELECT COUNT(*) FROM (SELECT user_id, service_day FROM slot_claim GROUP BY user_id, service_day HAVING COUNT(*) > 8) t;").Trim()
    $sqlC = (Invoke-MySql -Sql "SELECT COUNT(*) FROM reservation a JOIN reservation b ON a.service_day = b.service_day AND a.id < b.id AND (a.card_id = b.card_id OR a.user_id = b.user_id) AND a.start_slot < b.start_slot + b.n_slots AND b.start_slot < a.start_slot + a.n_slots WHERE a.status IN ('HELD','CONFIRMED') AND b.status IN ('HELD','CONFIRMED');").Trim()
    $fullSql = "SET @reconcile_cutoff = '$cutoffMysql';`n" + (Get-Content -Raw -Path $reconcileSql)
    $rawSqlReport = $fullSql | docker exec -i -e "MYSQL_PWD=$mysqlAppPwd" $mysqlContainer mysql "-u$mysqlAppUser" slotlab

    $summaryLines = @(
        "CUTOFF_UTC=$cutoffMysql",
        "QUERY_A_ROWS=$sqlA",
        "QUERY_B_ROWS=$sqlB",
        "QUERY_C_ROWS=$sqlC",
        "--- RAW scripts/reconcile.sql OUTPUT ---"
    ) + $rawSqlReport
    Write-Utf8File -Path (Join-Path $OutDir "reconcile-sql.txt") -Content (($summaryLines -join "`n") + "`n")
    if ($sqlA -ne "0" -or $sqlB -ne "0" -or $sqlC -ne "0") {
        throw "scripts/reconcile.sql detected anomalies: A=$sqlA B=$sqlB C=$sqlC"
    }
}

try {
    # Build fat JAR & start MySQL + bench app image
    Write-Host "[bench] Packaging SlotLab JAR and building bench image..."
    mvn -o -f (Join-Path $repoRoot "pom.xml") package -DskipTests
    if ($LASTEXITCODE -ne 0) { throw "mvn package failed" }

    $env:SLOTLAB_BENCH_LOCK_STRATEGY = $Strategies[0]
    $env:SLOTLAB_BENCH_HIKARI_MAX_POOL = "$HikariMaxPool"
    $env:SLOTLAB_BENCH_EXPIRY_SCHEDULER = "false"
    docker compose -f $composeFile up -d --build
    if ($LASTEXITCODE -ne 0) { throw "docker compose up failed" }
    Wait-AppHealthy -Url "http://localhost:18081"
    Wait-AppHealthy -Url "http://localhost:18082"

    # Write fixed environment manifest
    $manifest = [ordered]@{
        git_commit = $gitCommit
        mode = $Mode
        bench_day = $benchDay
        topology = "Two separate Docker containers (app1, app2) sharing MySQL 8.4 over slotlab-bench-net"
        mysql_image = "mysql:8.4 (cpus=2.0, mem=2g, READ-COMMITTED, buffer_pool=512M, lock_wait_timeout=5s)"
        app_quota = "2x slotlab-bench:local (each cpus=1.0, mem=1g, HikariMaxPool=$HikariMaxPool)"
        expiry_scheduler_enabled = $false
        scenarios = ($Scenarios -join ",")
        strategies = ($Strategies -join ",")
        rounds = $Rounds
        warmup_seconds = $WarmupSeconds
        measure_seconds = $MeasureSeconds
        rate_rps = $Rate
        hotspot_rounds = $HotspotRounds
        seed = $Seed
        k6_image = $K6Image
        started_at_utc = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
    }
    Write-Utf8File -Path (Join-Path $runDir "manifest.json") -Content (($manifest | ConvertTo-Json -Depth 4) + "`n")

    # Rotated strategy orders across rounds (ABC -> BCA -> CAB)
    for ($roundIdx = 1; $roundIdx -le $Rounds; $roundIdx++) {
        $rotated = @()
        for ($i = 0; $i -lt $Strategies.Count; $i++) {
            $rotated += $Strategies[($i + $roundIdx - 1) % $Strategies.Count]
        }

        foreach ($strategy in $rotated) {
            Switch-Strategy -Strategy $strategy

            foreach ($scenario in $Scenarios) {
                if ($scenario -eq "hotspot") {
                    if ($roundIdx -gt 1) { continue }
                    Write-Host "[bench] Running hotspot correctness sprint ($HotspotRounds rounds) for $strategy..."
                    $hsOut = Join-Path $runDir "raw\hotspot\$strategy\round-1"
                    New-Item -ItemType Directory -Path $hsOut -Force | Out-Null
                    $hotspotRoundsList = @()
                    $passedCount = 0
                    $failedCount = 0
                    $sum201 = 0
                    $sum409NoCard = 0
                    $sum503 = 0
                    $sumUnexpected = 0
                    $sumTimeouts = 0

                    for ($h = 1; $h -le $HotspotRounds; $h++) {
                        Reset-BenchDb
                        $tmpHs = Join-Path $hsOut "sub-$h"
                        New-Item -ItemType Directory -Path $tmpHs -Force | Out-Null
                        Invoke-K6Script -ScriptRelName "k6-hotspot.js" -OutDir $tmpHs -EnvVars @{
                            BENCH_DAY = $benchDay
                            ROUND_ID = "$h"
                            RUN_TAG = "hs"
                        }
                        $cnt = [int](Invoke-MySql -Sql "SELECT COUNT(*) FROM reservation;").Trim()
                        $claims = [int](Invoke-MySql -Sql "SELECT COUNT(*) FROM slot_claim;").Trim()

                        $subSummary = Get-Content -Raw -Path (Join-Path $tmpHs "k6-summary.json") | ConvertFrom-Json
                        $m = $subSummary.metrics
                        $k201 = if ($m.hold_status_201) { [int]$m.hold_status_201.values.count } else { 0 }
                        $k200 = if ($m.hold_status_200) { [int]$m.hold_status_200.values.count } else { 0 }
                        $k409nc = if ($m.hold_status_409_no_card) { [int]$m.hold_status_409_no_card.values.count } else { 0 }
                        $k409oth = if ($m.hold_status_409_other) { [int]$m.hold_status_409_other.values.count } else { 0 }
                        $k503 = if ($m.hold_status_503) { [int]$m.hold_status_503.values.count } else { 0 }
                        $kOther = if ($m.hold_status_other) { [int]$m.hold_status_other.values.count } else { 0 }
                        $kTimeout = if ($m.hold_timeout) { [int]$m.hold_timeout.values.count } else { 0 }
                        $kUnexpected = $k200 + $k409oth + $kOther

                        $roundOk = ($cnt -eq 1) -and ($claims -eq 2) -and ($k201 -eq 1) `
                            -and (($k409nc + $k503) -eq 99) -and ($kUnexpected -eq 0) -and ($kTimeout -eq 0)
                        if ($roundOk) { $passedCount++ } else { $failedCount++ }
                        $sum201 += $k201
                        $sum409NoCard += $k409nc
                        $sum503 += $k503
                        $sumUnexpected += $kUnexpected
                        $sumTimeouts += $kTimeout

                        $hotspotRoundsList += [ordered]@{
                            sub_round = $h
                            db_reservations = $cnt
                            db_slot_claims = $claims
                            k6_201 = $k201
                            k6_200 = $k200
                            k6_409_no_card = $k409nc
                            k6_409_other = $k409oth
                            k6_503 = $k503
                            k6_other = $kOther
                            k6_timeout = $kTimeout
                            passed = $roundOk
                        }

                        if (-not $roundOk) {
                            throw "Hotspot round $h under $strategy failed: db=($cnt,$claims) k6=(201:$k201,409nc:$k409nc,503:$k503,unexp:$kUnexpected,to:$kTimeout)"
                        }
                        if ($h -eq $HotspotRounds) {
                            Copy-Item -Path (Join-Path $tmpHs "k6-summary.json") -Destination (Join-Path $hsOut "k6-summary.json") -Force
                            $cutoffIso = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ss.ffffffZ")
                            Invoke-Reconcilers -OutDir $hsOut -CutoffIso $cutoffIso
                            $hsRoundsObj = [ordered]@{
                                strategy = $strategy
                                total_rounds = $HotspotRounds
                                passed_rounds = $passedCount
                                failed_rounds = $failedCount
                                sum_k6_201 = $sum201
                                sum_k6_409_no_card = $sum409NoCard
                                sum_k6_503 = $sum503
                                sum_k6_unexpected = $sumUnexpected
                                sum_k6_timeout = $sumTimeouts
                                rounds = $hotspotRoundsList
                            }
                            Write-Utf8File -Path (Join-Path $hsOut "hotspot-rounds.json") -Content (($hsRoundsObj | ConvertTo-Json -Depth 5) + "`n")
                            $hsDb = [ordered]@{
                                distinct_created_reservations = 1
                                hotspot_rounds_total = $HotspotRounds
                                hotspot_rounds_passed = $passedCount
                                hotspot_rounds_failed = $failedCount
                                total_201_across_rounds = $sum201
                            }
                            Write-Utf8File -Path (Join-Path $hsOut "db-summary.json") -Content (($hsDb | ConvertTo-Json) + "`n")
                        }
                    }
                    continue
                }

                $scriptName = if ($scenario -eq "multi-card") { "k6-same-pool-multi-card.js" } else { "k6-mixed-lengths.js" }
                $cancelDelay = if ($scenario -eq "multi-card") { "200" } else { "500" }
                $scenarioSlug = if ($scenario -eq "multi-card") { "same-pool-multi-card" } else { "mixed-lengths" }
                $roundDir = Join-Path $runDir "raw\$scenarioSlug\$strategy\round-$roundIdx"
                New-Item -ItemType Directory -Path $roundDir -Force | Out-Null

                Write-Host "[bench] Scenario=$scenarioSlug Strategy=$strategy Round=$roundIdx (warmup=${WarmupSeconds}s, measure=${MeasureSeconds}s, rate=${Rate}rps)"
                Reset-BenchDb

                # Warmup phase (results discarded; strategy-agnostic RUN_TAG keeps A/B/C input keys identical)
                $warmDir = Join-Path $roundDir "warmup"
                New-Item -ItemType Directory -Path $warmDir -Force | Out-Null
                Invoke-K6Script -ScriptRelName $scriptName -OutDir $warmDir -EnvVars @{
                    BENCH_DAY = $benchDay
                    RATE = "$Rate"
                    DURATION = "${WarmupSeconds}s"
                    SEED = "$($Seed + 1000 + $roundIdx)"
                    CANCEL_DELAY_MS = $cancelDelay
                    RUN_TAG = "warm-$scenarioSlug-r$roundIdx"
                    PHASE = "warmup"
                }
                Start-Sleep -Seconds 2

                # Snapshot before measured window
                $resIdBefore = [long](Invoke-MySql -Sql "SELECT COALESCE(MAX(id), 0) FROM reservation;").Trim()
                Save-Prometheus -App1Out (Join-Path $roundDir "prom-app1-before.txt") -App2Out (Join-Path $roundDir "prom-app2-before.txt")
                $rowLockBefore = Get-InnoDbRowLockStats

                # Start background lock-wait sampler
                $stopFile = Join-Path $roundDir "sampler.stop"
                if (Test-Path $stopFile) { Remove-Item $stopFile -Force }
                $samplerProc = Start-Process -FilePath "powershell.exe" -NoNewWindow -PassThru -ArgumentList @(
                    "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", $samplerScript,
                    "-MysqlContainer", $mysqlContainer,
                    "-RootPassword", $mysqlRootPwd,
                    "-OutFile", (Join-Path $roundDir "lock-waits.jsonl"),
                    "-StopFile", $stopFile,
                    "-IntervalMs", "500",
                    "-MaxDurationSeconds", "$($MeasureSeconds + 60)"
                )

                try {
                    Invoke-K6Script -ScriptRelName $scriptName -OutDir $roundDir -EnvVars @{
                        BENCH_DAY = $benchDay
                        RATE = "$Rate"
                        DURATION = "${MeasureSeconds}s"
                        SEED = "$($Seed + $roundIdx)"
                        CANCEL_DELAY_MS = $cancelDelay
                        RUN_TAG = "meas-$scenarioSlug-r$roundIdx"
                        PHASE = "measure"
                    }
                } finally {
                    New-Item -ItemType File -Path $stopFile -Force | Out-Null
                    $samplerProc.WaitForExit(10000) | Out-Null
                    if (-not $samplerProc.HasExited) { $samplerProc.Kill() }
                    if (Test-Path $stopFile) { Remove-Item $stopFile -Force }
                }

                # Snapshot immediately after measured window + drain delayed cancels
                Save-Prometheus -App1Out (Join-Path $roundDir "prom-app1-after.txt") -App2Out (Join-Path $roundDir "prom-app2-after.txt")
                $rowLockAfter = Get-InnoDbRowLockStats
                Start-Sleep -Seconds 2

                # DB cross-check of distinct created reservation IDs in window
                $distinctCreated = [int](Invoke-MySql -Sql "SELECT COUNT(DISTINCT id) FROM reservation WHERE id > $resIdBefore;").Trim()
                $rowLockDelta = @{}
                foreach ($k in $rowLockAfter.Keys) {
                    if ($k -in @("Innodb_row_lock_waits", "Innodb_row_lock_time")) {
                        $bVal = if ($rowLockBefore.ContainsKey($k)) { $rowLockBefore[$k] } else { 0L }
                        $rowLockDelta[$k] = ($rowLockAfter[$k] - $bVal)
                    }
                }
                $dbSummary = [ordered]@{
                    res_id_before = $resIdBefore
                    distinct_created_reservations = $distinctCreated
                    innodb_row_lock_delta = $rowLockDelta
                }
                Write-Utf8File -Path (Join-Path $roundDir "db-summary.json") -Content (($dbSummary | ConvertTo-Json -Depth 4) + "`n")

                # Independent reconciliation (Java A-D + SQL A-C & D)
                $cutoffIso = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ss.ffffffZ")
                Invoke-Reconcilers -OutDir $roundDir -CutoffIso $cutoffIso
            }
        }
    }

    Write-Host "[bench] Summarizing results into $runDir\summary.md ..."
    python $summarizerPy $runDir
    if ($LASTEXITCODE -ne 0) { throw "summarize-bench.py failed" }
    Write-Host "[bench] Done! Artifacts saved under $runDir"
} finally {
    if (-not $KeepUp) {
        Write-Host "[bench] Tearing down benchmark compose stack..."
        docker compose -f $composeFile down -v | Out-Null
    }
}
