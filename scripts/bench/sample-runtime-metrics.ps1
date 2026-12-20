param(
    [Parameter(Mandatory = $true)][string]$OutFile,
    [Parameter(Mandatory = $true)][string]$StopFile,
    [string]$App1Url = "http://localhost:18091",
    [string]$App2Url = "http://localhost:18092",
    [int]$IntervalMs = 1000
)

$ErrorActionPreference = "Stop"
$utf8NoBom = [System.Text.UTF8Encoding]::new($false)

function Parse-Gauge {
    param([string]$Body, [string]$MetricName)
    foreach ($line in ($Body -split "`n")) {
        if ($line.StartsWith($MetricName)) {
            $trimmed = $line.Trim()
            if ($trimmed -match "^$([regex]::Escape($MetricName))(?:\{[^}]*\})?\s+([0-9eE.+\-]+)$") {
                return [double]$Matches[1]
            }
        }
    }
    return $null
}

function Scrape-Instance {
    param([string]$Url)
    try {
        $resp = Invoke-WebRequest -Uri "$Url/actuator/prometheus" -UseBasicParsing -TimeoutSec 3
        $body = $resp.Content
        return [ordered]@{
            ok = $true
            tomcat_busy = Parse-Gauge -Body $body -MetricName "tomcat_threads_busy_threads"
            tomcat_current = Parse-Gauge -Body $body -MetricName "tomcat_threads_current_threads"
            tomcat_max = Parse-Gauge -Body $body -MetricName "tomcat_threads_config_max_threads"
            hikari_active = Parse-Gauge -Body $body -MetricName "hikaricp_connections_active"
            hikari_pending = Parse-Gauge -Body $body -MetricName "hikaricp_connections_pending"
        }
    } catch {
        return [ordered]@{
            ok = $false
            error = $_.Exception.Message
        }
    }
}

$parent = Split-Path -Parent $OutFile
if ($parent -and -not (Test-Path $parent)) {
    New-Item -ItemType Directory -Path $parent -Force | Out-Null
}
if (Test-Path $OutFile) {
    Remove-Item -Path $OutFile -Force
}

while (-not (Test-Path $StopFile)) {
    $ts = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ss.fffZ")
    $rec = [ordered]@{
        ts = $ts
        app1 = Scrape-Instance -Url $App1Url
        app2 = Scrape-Instance -Url $App2Url
    }
    $line = ($rec | ConvertTo-Json -Compress -Depth 5) + "`n"
    [System.IO.File]::AppendAllText($OutFile, $line, $utf8NoBom)
    Start-Sleep -Milliseconds $IntervalMs
}
