# Interactive demo of the CLI (uses jobqueue_bench; leaves jobs behind).
$ErrorActionPreference = "Stop"
$env:DATABASE_URL = "host=127.0.0.1 port=5432 user=postgres dbname=jobqueue_bench"
.\bin\jq.exe migrate
if ($LASTEXITCODE -ne 0) { throw "demo command failed" }
.\bin\jq.exe enqueue -engine log -kind echo -payload "hello" -n 3
if ($LASTEXITCODE -ne 0) { throw "demo command failed" }
.\bin\jq.exe enqueue -engine log -kind echo -key order-42 -payload "once only"
if ($LASTEXITCODE -ne 0) { throw "demo command failed" }
.\bin\jq.exe enqueue -engine log -kind echo -key order-42 -payload "once only"
if ($LASTEXITCODE -ne 0) { throw "demo command failed" }
.\bin\jq.exe enqueue -engine log -kind flaky -delay 5s
if ($LASTEXITCODE -ne 0) { throw "demo command failed" }
.\bin\jq.exe enqueue -engine log -kind boom -max-attempts 2
if ($LASTEXITCODE -ne 0) { throw "demo command failed" }
.\bin\jq.exe status -engine log
if ($LASTEXITCODE -ne 0) { throw "demo command failed" }
Write-Host "Starting a worker for 20 s ..."
$p = Start-Process -PassThru -NoNewWindow .\bin\jq.exe "work -engine log -concurrency 2"
Start-Sleep 20; Stop-Process $p
.\bin\jq.exe status -engine log
if ($LASTEXITCODE -ne 0) { throw "demo command failed" }
.\bin\jq.exe dead list -engine log
if ($LASTEXITCODE -ne 0) { throw "demo command failed" }
