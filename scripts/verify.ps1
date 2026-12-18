# Local verification: unit tests and the conformance suite for both engines.
# Uses the SCRATCH database jobqueue_test (its jq_* tables are emptied).
#   .\scripts\verify.ps1
$ErrorActionPreference = "Stop"
if (-not $env:PGPASSWORD) { throw "set `$env:PGPASSWORD first" }
$env:DATABASE_URL = "host=127.0.0.1 port=5432 user=postgres dbname=jobqueue_test"
$env:TEST_DATABASE_URL = $env:DATABASE_URL
go vet ./...
if ($LASTEXITCODE -ne 0) { throw "go vet failed" }
go test -p 1 ./... -count=1
if ($LASTEXITCODE -ne 0) { throw "go test failed" }
# Rebuild the CLI so verification cannot accidentally run a stale executable.
New-Item -ItemType Directory -Force bin | Out-Null
go build -o bin\jq.exe .\cmd\jq
if ($LASTEXITCODE -ne 0) { throw "jq build failed" }
.\bin\jq.exe verify -engine both -yes
if ($LASTEXITCODE -ne 0) { throw "verification FAILED" }
Write-Host "VERIFIED: all checks passed on both engines."
