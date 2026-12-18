<#
  Stepped concurrency runner for trino_benchmark.jmx (Windows / PowerShell).

  Example (customer burst reproduction, then a step series):
    .\run_steps.ps1 -JMeterHome C:\jmeter\apache-jmeter-5.6.3 `
        -DbUrl "jdbc:trino://trino.lab:443/iceberg?SSL=true" -DbUser bench `
        -Csv ..\queries_360.csv -Threads 50,100,200,350

  Session properties (added to the JDBC URL; no extra SET SESSION round trip per connection):
        -SessionProperties "iterative_optimizer_timeout:10m;join_distribution_type:BROADCAST"

  The password is asked once and written only to a temporary properties file (-q) that is
  deleted after each run, so it never appears on the command line or in the .jmx.
  Each step writes results\<tag>_<threads>t_<time>\{results.jtl, report\, jmeter.log}.
#>
param(
  [Parameter(Mandatory = $true)][string]$JMeterHome,
  [Parameter(Mandatory = $true)][string]$DbUrl,
  [Parameter(Mandatory = $true)][string]$DbUser,
  [Parameter(Mandatory = $true)][string]$Csv,
  [int[]]$Threads = @(50, 100, 200, 350),
  [int]$Ramp = 1,
  [string]$SessionProperties = "",
  [int]$SlaMs = 3600000,
  [int]$QueryTimeoutS = 0,
  [int]$CooldownSec = 300,
  [string]$Tag = "run",
  [string]$Jmx = "$PSScriptRoot\trino_benchmark.jmx",
  [string]$OutDir = "$PSScriptRoot\results"
)
$ErrorActionPreference = "Stop"
$jmeter = Join-Path $JMeterHome "bin\jmeter.bat"
if (-not (Test-Path $jmeter)) { throw "jmeter.bat not found under $JMeterHome" }
if (-not (Get-ChildItem (Join-Path $JMeterHome "lib") -Filter "trino-jdbc-*.jar" -ErrorAction SilentlyContinue)) {
  Write-Warning "trino-jdbc-*.jar not found in $JMeterHome\lib - copy it there first."
}
$csvPath = (Resolve-Path $Csv).Path
$rows = (Get-Content $csvPath | Measure-Object -Line).Lines - 1
$max = ($Threads | Measure-Object -Maximum).Maximum
if ($rows -lt $max) { Write-Warning "CSV has $rows queries but up to $max threads: extra threads will stop without running." }

$url = $DbUrl
if ($SessionProperties) {
  $sep = if ($url.Contains("?")) { "&" } else { "?" }
  $url = "$url${sep}sessionProperties=$SessionProperties"
}
$sec = Read-Host -AsSecureString "Trino password for $DbUser (Enter for none)"
$pw = [Runtime.InteropServices.Marshal]::PtrToStringAuto([Runtime.InteropServices.Marshal]::SecureStringToBSTR($sec))
function Esc([string]$s) { $s.Replace('\', '\\') }

New-Item -ItemType Directory -Force -Path $OutDir | Out-Null
$i = 0
foreach ($t in $Threads) {
  $i++
  $stamp = Get-Date -Format "yyyyMMdd_HHmmss"
  $run = Join-Path $OutDir "${Tag}_${t}t_$stamp"
  New-Item -ItemType Directory -Force -Path $run | Out-Null
  $props = Join-Path $env:TEMP "jmeter_bench_$([guid]::NewGuid().ToString('N')).properties"
  @(
    "db_url=$(Esc $url)", "db_user=$(Esc $DbUser)", "db_pass=$(Esc $pw)",
    "csv=$(Esc $csvPath)", "threads=$t", "ramp=$Ramp", "sla_ms=$SlaMs", "query_timeout_s=$QueryTimeoutS",
    "sample_variables=tier,gib,hours",
    "jmeter.save.saveservice.output_format=csv", "jmeter.save.saveservice.connect_time=true",
    "jmeter.save.saveservice.thread_counts=true", "jmeter.save.saveservice.response_message=true",
    "jmeter.save.saveservice.assertion_results_failure_message=true"
  ) | Set-Content -Encoding ASCII $props
  $since = (Get-Date).ToString("yyyy-MM-ddTHH:mm:ssK")
  Write-Host "`n=== [$i/$($Threads.Count)] $t threads, ramp ${Ramp}s, session='$SessionProperties' -> $run (since $since)"
  try {
    & $jmeter -n -t $Jmx -q $props -l "$run\results.jtl" -j "$run\jmeter.log" -e -o "$run\report"
  } finally {
    Remove-Item $props -Force -ErrorAction SilentlyContinue
  }
  "threads=$t`nramp=$Ramp`nsession=$SessionProperties`nsince=$since`nuntil=$((Get-Date).ToString('yyyy-MM-ddTHH:mm:ssK'))" |
    Set-Content "$run\run_info.txt"
  Write-Host "Collect Trino stats now (history expires): python ..\tools\collect_trino_stats.py --host <coordinator> --user $DbUser --ask-password --since $since -o $run\trino_stats.csv --details"
  if ($i -lt $Threads.Count) { Write-Host "cooldown ${CooldownSec}s"; Start-Sleep -Seconds $CooldownSec }
}
$pw = $null
Write-Host "`nCompare runs: python ..\tools\analyze_jtl.py $OutDir\${Tag}_*\results.jtl"
