# Capture d'ecran d'une interface web (Spark UI, MinIO...) avec Edge headless.
# Usage : .\scripts\capture.ps1 -Url http://localhost:8090 -Out report\captures\p1_master.png [-Width 1400 -Height 1000]
param(
  [Parameter(Mandatory)] [string]$Url,
  [Parameter(Mandatory)] [string]$Out,
  [int]$Width = 1400, [int]$Height = 1000, [int]$Budget = 6000
)
$edge = "C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
$profileDir = Join-Path $env:TEMP "fastfood-edge-capture"
$outPath = [IO.Path]::GetFullPath((Join-Path (Get-Location) $Out))
Start-Process -FilePath $edge -Wait -ArgumentList "--headless=new", "--disable-gpu", "--no-first-run",
  "--user-data-dir=`"$profileDir`"", "--hide-scrollbars", "--window-size=$Width,$Height",
  "--virtual-time-budget=$Budget", "--screenshot=`"$outPath`"", $Url
Get-Item $outPath | Select-Object Name, Length
