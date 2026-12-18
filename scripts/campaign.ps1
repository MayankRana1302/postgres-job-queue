# Benchmark campaign on Windows. Each round runs every engine x scenario once,
# in random order. Results go to results\ (one folder per run, never overwritten).
#   .\scripts\campaign.ps1 -Profile smoke                 # ~35 s per run, pipeline check only
#   .\scripts\campaign.ps1 -Profile short -Rounds 2       # ~5 min per run
#   .\scripts\campaign.ps1 -Profile full  -Rounds 3       # 28 min per run (full experiment profile)
# Before a full campaign: close other programs, plug the laptop in, set the
# power plan to High performance, and keep it awake.
param([ValidateSet("smoke","short","full")][string]$Profile = "short", [int]$Rounds = 1, [int]$Rate = 200, [int]$Workers = 4)
$ErrorActionPreference = "Stop"
if (-not $env:PGPASSWORD) { throw "set `$env:PGPASSWORD first" }
$env:DATABASE_URL = "host=127.0.0.1 port=5432 user=postgres dbname=jobqueue_bench"
$p = switch ($Profile) {
  "smoke" { @("-warmup","3s","-baseline","6s","-condition","12s","-recovery","8s") }
  "short" { @("-warmup","20s","-baseline","60s","-condition","180s","-recovery","60s") }
  "full"  { @("-warmup","3m","-baseline","5m","-condition","15m","-recovery","5m") }
}
$label = "$env:COMPUTERNAME $(Get-Date -Format s)"
for ($r = 1; $r -le $Rounds; $r++) {
  $combos = "row:baseline","row:snapshot","row:idle-rc","log:baseline","log:snapshot","log:idle-rc" | Get-Random -Count 6
  foreach ($c in $combos) {
    $e, $s = $c.Split(":")
    Write-Host "=== round $r : $e / $s  ($(Get-Date -Format T))"
    .\bin\bench.exe run -engine $e -scenario $s -rate $Rate -workers $Workers @p -label $label -out results
    if ($LASTEXITCODE -ne 0) { throw "run execution failed: $e $s (earlier run folders retained)" }
  }
}
powercfg /getactivescheme | Out-File results\powercfg.txt
if ($LASTEXITCODE -ne 0) { throw "Could not record the active power plan" }
.\bin\bench.exe report -dir results
if ($LASTEXITCODE -ne 0) { throw "report generation failed" }
