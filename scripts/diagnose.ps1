# Read-only: explains the scheduler delay of every run folder under results\.
# Writes the report to diagnosis\schedcheck-<time>.txt (a NEW file); results\ is not touched.
#   .\scripts\diagnose.ps1
$ErrorActionPreference = "Stop"
New-Item -ItemType Directory -Force bin, diagnosis | Out-Null
go build -o bin\schedcheck.exe .\cmd\schedcheck
if ($LASTEXITCODE -ne 0) { throw "schedcheck build failed" }
go build -o bin\timerprobe.exe .\cmd\timerprobe
if ($LASTEXITCODE -ne 0) { throw "timerprobe build failed" }
$out = "diagnosis\schedcheck-$(Get-Date -Format yyyyMMdd-HHmmss).txt"
Get-ChildItem results -Directory | Where-Object { Test-Path "$($_.FullName)\enqueue.csv" } | Sort-Object Name | ForEach-Object {
  "=" * 100; .\bin\schedcheck.exe $_.FullName
  if ($LASTEXITCODE -ne 0) { throw "schedcheck failed for $($_.FullName)" }
} 2>&1 | Tee-Object -FilePath $out
Write-Host "`nsaved to $out"
