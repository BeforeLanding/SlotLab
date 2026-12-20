<#
.SYNOPSIS
    Periodically samples MySQL 8.4 performance_schema.data_lock_waits / data_locks
    and sys.innodb_lock_waits.wait_age_secs during a SlotLab benchmark window.
.DESCRIPTION
    Writes one JSON line per sample tick to -OutFile.
    Explicitly records query_ok (true/false) and error so downstream analysis distinguishes
    measured 0 waits (query_ok=true, active_wait_count=0) from query failures (query_ok=false).
    Explicitly labels wait_age_secs as wait_age_secs_at_sample_time (elapsed wait
    at sample instant, NOT total request latency or total lock-wait duration).
#>
param(
    [string]$MysqlContainer = "slotlab-bench-mysql",
    [string]$RootPassword = "slotlab_bench_root_password",
    [string]$OutFile = "lock-waits.jsonl",
    [string]$StopFile = "",
    [int]$IntervalMs = 500,
    [int]$MaxDurationSeconds = 240
)

$ErrorActionPreference = "Stop"

$query = @"
SELECT
    w.REQUESTING_ENGINE_TRANSACTION_ID,
    w.BLOCKING_ENGINE_TRANSACTION_ID,
    COALESCE(r.OBJECT_NAME, '') AS req_table,
    COALESCE(r.INDEX_NAME, '') AS req_index,
    COALESCE(r.LOCK_MODE, '') AS req_mode,
    COALESCE(r.LOCK_DATA, '') AS req_data,
    COALESCE(b.OBJECT_NAME, '') AS blk_table,
    COALESCE(b.INDEX_NAME, '') AS blk_index,
    COALESCE(b.LOCK_MODE, '') AS blk_mode,
    COALESCE(CAST(s.wait_age_secs AS SIGNED), -1) AS wait_age_secs_at_sample_time
FROM performance_schema.data_lock_waits w
JOIN performance_schema.data_locks r
  ON r.ENGINE_LOCK_ID = w.REQUESTING_ENGINE_LOCK_ID
JOIN performance_schema.data_locks b
  ON b.ENGINE_LOCK_ID = w.BLOCKING_ENGINE_LOCK_ID
LEFT JOIN sys.innodb_lock_waits s
  ON s.waiting_trx_id = w.REQUESTING_ENGINE_TRANSACTION_ID
 AND s.blocking_trx_id = w.BLOCKING_ENGINE_TRANSACTION_ID;
"@

$outDir = Split-Path -Parent $OutFile
if ($outDir -and -not (Test-Path $outDir)) {
    New-Item -ItemType Directory -Path $outDir -Force | Out-Null
}
if (Test-Path $OutFile) {
    Remove-Item -Path $OutFile -Force
}

$deadline = (Get-Date).ToUniversalTime().AddSeconds($MaxDurationSeconds)
$tick = 0

while ((Get-Date).ToUniversalTime() -lt $deadline) {
    if ($StopFile -and (Test-Path $StopFile)) {
        break
    }
    $tick++
    $ts = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ss.fffZ")
    $queryOk = $false
    $errorMsg = $null
    $waits = @()

    try {
        $prevErrPref = $ErrorActionPreference
        $ErrorActionPreference = "Continue"
        $rawOutput = $query | docker exec -i -e "MYSQL_PWD=$RootPassword" $MysqlContainer mysql -uroot --batch --raw --skip-column-names slotlab 2>&1
        $exitCode = $LASTEXITCODE
        $ErrorActionPreference = $prevErrPref

        if ($exitCode -ne 0) {
            $queryOk = $false
            $errorMsg = (($rawOutput | ForEach-Object { $_.ToString() }) -join " ").Trim()
            if (-not $errorMsg) { $errorMsg = "mysql query exited with code $exitCode" }
        } else {
            $queryOk = $true
            foreach ($item in $rawOutput) {
                $line = $item.ToString()
                if ([string]::IsNullOrWhiteSpace($line)) {
                    continue
                }
                $parts = $line -split "`t"
                if ($parts.Length -ge 10) {
                    $ageVal = -1
                    [void][int]::TryParse($parts[9], [ref]$ageVal)
                    $waits += [ordered]@{
                        requesting_trx_id = $parts[0]
                        blocking_trx_id = $parts[1]
                        req_table = $parts[2]
                        req_index = $parts[3]
                        req_mode = $parts[4]
                        req_data = $parts[5]
                        blk_table = $parts[6]
                        blk_index = $parts[7]
                        blk_mode = $parts[8]
                        wait_age_secs_at_sample_time = if ($ageVal -ge 0) { $ageVal } else { $null }
                    }
                }
            }
        }
    } catch {
        $queryOk = $false
        $errorMsg = $_.Exception.Message
    }

    $record = [ordered]@{
        tick = $tick
        sampled_at_utc = $ts
        query_ok = $queryOk
        error = $errorMsg
        active_wait_count = if ($queryOk) { $waits.Count } else { $null }
        waits = $waits
    }
    $json = $record | ConvertTo-Json -Compress -Depth 5
    [System.IO.File]::AppendAllText($OutFile, $json + "`n", [System.Text.UTF8Encoding]::new($false))

    Start-Sleep -Milliseconds $IntervalMs
}
