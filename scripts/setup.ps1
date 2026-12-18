# One-time setup on Windows. Run from the project folder in PowerShell:
#   .\scripts\setup.ps1
# Prompts for PGPASSWORD if unset, creates missing scratch databases and
# enables pg_stat_statements. Builds the local CLI and benchmark.
$ErrorActionPreference = "Stop"
if (-not $env:PGPASSWORD) {
  $sec = Read-Host "postgres password" -AsSecureString
  $env:PGPASSWORD = [Runtime.InteropServices.Marshal]::PtrToStringAuto([Runtime.InteropServices.Marshal]::SecureStringToBSTR($sec))
}
$psql = (Get-Command psql -ErrorAction SilentlyContinue)
if (-not $psql) { throw "psql not found on PATH. Add PostgreSQL's bin folder (e.g. C:\Program Files\PostgreSQL\19\bin) to PATH and reopen PowerShell." }
foreach ($d in "jobqueue_bench", "jobqueue_test") {
  $exists = psql -h 127.0.0.1 -U postgres -tAc "SELECT 1 FROM pg_database WHERE datname='$d'"
  if ($LASTEXITCODE -ne 0) { throw "Could not check database $d" }
  if (-not $exists) {
    psql -h 127.0.0.1 -U postgres -v ON_ERROR_STOP=1 -c "CREATE DATABASE $d"
    if ($LASTEXITCODE -ne 0) { throw "Could not create database $d" }
  }
  psql -h 127.0.0.1 -U postgres -d $d -v ON_ERROR_STOP=1 -c "CREATE EXTENSION IF NOT EXISTS pg_stat_statements" | Out-Null
  if ($LASTEXITCODE -ne 0) { throw "Could not enable extension in $d" }
}
$spl = psql -h 127.0.0.1 -U postgres -tAc "SHOW shared_preload_libraries"
if ($LASTEXITCODE -ne 0) { throw "Could not read shared_preload_libraries" }
if ($spl -notmatch "pg_stat_statements") {
  Write-Warning "pg_stat_statements is not in shared_preload_libraries ($spl). Add it in postgresql.conf and restart the PostgreSQL service, or the benchmark cannot count buffers."
}
go mod tidy
if ($LASTEXITCODE -ne 0) { throw "go mod tidy failed" }
New-Item -ItemType Directory -Force bin | Out-Null
go build -o bin\jq.exe .\cmd\jq
if ($LASTEXITCODE -ne 0) { throw "jq build failed" }
go build -o bin\bench.exe .\cmd\bench
if ($LASTEXITCODE -ne 0) { throw "bench build failed" }
go build -o bin\dbcheck.exe .\cmd\dbcheck
if ($LASTEXITCODE -ne 0) { throw "dbcheck build failed" }
Write-Host "Setup done. Next: .\scripts\verify.ps1"
