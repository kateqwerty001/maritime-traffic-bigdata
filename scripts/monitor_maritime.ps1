param(
    [string]$RunId = "main",
    [int]$IntervalSeconds = 60,
    [switch]$DockerStats
)
if ($IntervalSeconds -lt 10) { throw "IntervalSeconds must be at least 10." }
if ($RunId -notmatch '^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$') { throw "Invalid run identifier." }

function Get-HdfsJson([string]$Path) {
    $raw = docker exec namenode hdfs dfs -cat $Path 2>$null
    if ($LASTEXITCODE -eq 0 -and $raw) {
        try { return ($raw -join "`n" | ConvertFrom-Json) } catch { return $null }
    }
}

function Get-HdfsDirs([string]$Path, [string]$Pattern) {
    $lines = docker exec namenode hdfs dfs -ls $Path 2>$null
    if ($LASTEXITCODE -ne 0) { return }
    foreach ($line in $lines) {
        if ($line -match '^d.* (\S+)$') {
            $name = ($Matches[1] -split '/')[-1]
            if ($name -match $Pattern) { $name }
        }
    }
}

while ($true) {
    Write-Host "`n========== $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss') ==========" -ForegroundColor Cyan
    Write-Host "Kafka end offsets:" -ForegroundColor Cyan
    foreach ($topic in @("ais_vessel_positions", "ais_vessel_static", "marine_weather", "meteoalarm_hazards")) {
        docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic $topic
    }

    Write-Host "`nHDFS archive (directory count, file count, bytes, path):" -ForegroundColor Cyan
    docker exec namenode hdfs dfs -count "/datalake/raw/*" "/datalake/curated/*" "/datalake/enriched/ais_positions_stream"

    $registry = "/datalake/models/manoeuvre_binary_full/final"
    $versions = @(Get-HdfsDirs $registry '^v[0-9]{3,}$' | Sort-Object { [long]($_.Substring(1)) } -Descending)
    $latest = $null
    foreach ($v in $versions) {
        docker exec namenode hdfs dfs -test -e "$registry/$v/_SUCCESS"
        if ($LASTEXITCODE -eq 0) { $latest = $v; break }
    }
    Write-Host "`nLatest completed model: $latest" -ForegroundColor Green
    if ($latest) {
        $manifest = Get-HdfsJson "$registry/$latest/manifest.json"
        if ($manifest) {
            $manifest | Select-Object model_version, parent_model_version, created_at_utc, training_rows, new_training_rows, decision_threshold, status, active | Format-List
        }
    }

    $pred = "/datalake/predictions/vessel_manoeuvres_stream/$RunId/batches"
    $ids = @(Get-HdfsDirs $pred '^[0-9]+$' | Sort-Object { [long]$_ })
    Write-Host "Prediction batches: $($ids.Count)" -ForegroundColor Cyan
    if ($ids.Count -gt 0) {
        $meta = Get-HdfsJson "$pred/$($ids[-1])/meta.json"
        if ($meta) {
            Write-Host ("Latest committed prediction batch: " + $ids[-1])
            $meta | Select-Object model_version, inference_mode, threshold, rows, statuses | ConvertTo-Json -Depth 5
        }
    } else { Write-Host "Waiting for first completed prediction batch." }

    $feat = "/datalake/features/vessel_manoeuvres_stream/$RunId/batches"
    $fids = @(Get-HdfsDirs $feat '^[0-9]+$' | Sort-Object { [long]$_ })
    if ($fids.Count -gt 0) {
        $meta = Get-HdfsJson "$feat/$($fids[-1])/meta.json"
        if ($meta) {
            Write-Host "Latest closed feature batch: $($fids[-1])"
            $meta | ConvertTo-Json -Depth 5
        }
    }
    $updates = "/datalake/features/vessel_manoeuvres_updates/$RunId"
    $uids = @(Get-HdfsDirs $updates '^auto_[0-9]+$' | Sort-Object)
    if ($uids.Count -gt 0) {
        $metrics = Get-HdfsJson "$updates/$($uids[-1])/metrics.json"
        if ($metrics) {
            Write-Host "Latest labelled update: $($uids[-1])"
            $metrics | Select-Object feature_rows, training_rows, label_counts, label_status_counts | ConvertTo-Json -Depth 5
        }
    }
    if ($DockerStats) { docker stats --no-stream }
    Start-Sleep -Seconds $IntervalSeconds
}
