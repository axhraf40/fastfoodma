# Capture d'ecran pilotee par le protocole DevTools (Edge headless) : permet d'executer du
# JavaScript avant la capture (deplier le DAG Spark UI, se connecter a la console MinIO...).
# Usage : .\scripts\cdp_capture.ps1 -Url <url> -Out <png> [-Js "<script>"] [-WaitMs 4000] [-Width 1400 -Height 1000]
param(
  [Parameter(Mandatory)] [string]$Url,
  [Parameter(Mandatory)] [string]$Out,
  [string]$Js = "",
  [string]$Js2 = "",
  [int]$WaitMs = 4000,
  [int]$Width = 1400, [int]$Height = 1000,
  [int]$Port = 9333
)
$ErrorActionPreference = "Stop"
$edge = "C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
$profileDir = Join-Path $env:TEMP "fastfood-edge-cdp"

function Get-Targets { (Invoke-WebRequest -UseBasicParsing "http://127.0.0.1:$Port/json").Content | ConvertFrom-Json }
try { Get-Targets | Out-Null } catch {
  Start-Process -FilePath $edge -ArgumentList "--headless=new", "--disable-gpu", "--no-first-run",
    "--remote-debugging-port=$Port", "--user-data-dir=`"$profileDir`"", "--window-size=$Width,$Height", "about:blank"
  for ($i = 0; $i -lt 30; $i++) { try { Get-Targets | Out-Null; break } catch { Start-Sleep -Milliseconds 300 } }
}
$t = (Invoke-WebRequest -UseBasicParsing -Method Put "http://127.0.0.1:$Port/json/new?about:blank").Content | ConvertFrom-Json

$ws = New-Object System.Net.WebSockets.ClientWebSocket
$ws.Options.KeepAliveInterval = [TimeSpan]::FromSeconds(30)
$ws.ConnectAsync([Uri]$t.webSocketDebuggerUrl, [Threading.CancellationToken]::None).Wait()
$script:id = 0
function Send-Cdp([string]$method, $params = @{}) {
  $script:id++
  $msg = @{ id = $script:id; method = $method; params = $params } | ConvertTo-Json -Depth 10 -Compress
  $bytes = [Text.Encoding]::UTF8.GetBytes($msg)
  $ws.SendAsync([ArraySegment[byte]]::new($bytes), "Text", $true, [Threading.CancellationToken]::None).Wait()
  while ($true) {
    $sb = New-Object Text.StringBuilder
    do {
      $buf = New-Object byte[] 1048576
      $r = $ws.ReceiveAsync([ArraySegment[byte]]::new($buf), [Threading.CancellationToken]::None).Result
      [void]$sb.Append([Text.Encoding]::UTF8.GetString($buf, 0, $r.Count))
    } while (-not $r.EndOfMessage)
    $resp = $sb.ToString() | ConvertFrom-Json
    if ($resp.id -eq $script:id) { return $resp }
  }
}
[void](Send-Cdp "Emulation.setDeviceMetricsOverride" @{ width = $Width; height = $Height; deviceScaleFactor = 1; mobile = $false })
[void](Send-Cdp "Page.enable")
[void](Send-Cdp "Page.navigate" @{ url = $Url })
Start-Sleep -Milliseconds $WaitMs
if ($Js) { [void](Send-Cdp "Runtime.evaluate" @{ expression = $Js; awaitPromise = $true }); Start-Sleep -Milliseconds $WaitMs }
if ($Js2) { [void](Send-Cdp "Runtime.evaluate" @{ expression = $Js2; awaitPromise = $true }); Start-Sleep -Milliseconds $WaitMs }
$shot = Send-Cdp "Page.captureScreenshot" @{ format = "png"; captureBeyondViewport = $false }
$outPath = [IO.Path]::GetFullPath((Join-Path (Get-Location) $Out))
[IO.File]::WriteAllBytes($outPath, [Convert]::FromBase64String($shot.result.data))
[void](Invoke-WebRequest -UseBasicParsing "http://127.0.0.1:$Port/json/close/$($t.id)")
$ws.Dispose()
Get-Item $outPath | Select-Object Name, Length
