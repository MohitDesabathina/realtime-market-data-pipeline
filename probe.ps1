param([ValidateSet('evidence','target')][string]$Capture='evidence')
$ErrorActionPreference='Stop'
$run=[guid]::NewGuid().ToString('N')
$env:JAVA_TOOL_OPTIONS="-Dtick.probe=true -Dtick.testId=$run"
$id=[guid]::NewGuid().ToString()
foreach($round in 1,2){
 $start=Get-Date
 $log="evidence\$run-$round.log"
 $psi=New-Object System.Diagnostics.ProcessStartInfo
 $psi.FileName=$env:ComSpec
 $psi.Arguments="/d /c run.bat > $log 2>&1"
 $psi.WorkingDirectory=$pwd.Path
 $psi.UseShellExecute=$false
 $psi.CreateNoWindow=$true
 $proc=[Diagnostics.Process]::Start($psi)
 $signal=$null
 try {
  for($i=0;$i -lt 180;$i++){
   if($proc.HasExited){Get-Content $log -Tail 20; throw 'Launcher exited'}
   $signal=Get-ChildItem .runtime -Filter "probe-$run-*" | Where-Object {$_.LastWriteTime -gt $start -and $_.Name -match '^probe-[a-f0-9]+-\d+$' -and $_.Length} | Select-Object -First 1
   if($signal){break}
   Start-Sleep -Milliseconds 500
  }
  if(!$signal){throw 'Startup timeout'}
  $url="http://127.0.0.1:$(Get-Content $signal.FullName)"
  function Read-Feed {
   for($i=0;$i -lt 100;$i++){
    $state=Invoke-RestMethod "$url/api/state"
    if($state.online -and $state.feed.pending -eq 0){return $state.feed}
    Start-Sleep -Milliseconds 400
   }
   throw 'Drain timeout'
  }
  if($round -eq 1){
   Invoke-RestMethod "$url/api/burst" -Method Post -Headers @{'X-Lab'='local'} -ContentType application/json -Body '{"count":50,"seed":22}' | Out-Null
   try{Invoke-RestMethod "$url/api/burst" -Method Post -Headers @{'X-Lab'='local'} -ContentType application/json -Body '{"count":3000,"seed":22}';throw 'invalid batch'}catch{if([int]$_.Exception.Response.StatusCode -ne 400){throw}}
   $original=Read-Feed
   Invoke-RestMethod "$url/api/replay" -Method Post -Headers @{'X-Lab'='local'}|Out-Null
  }
  $d=Read-Feed
  if($d.summary.ticks -ne 48 -or $d.summary.duplicates -ne 4 -or $d.summary.gaps -ne 2 -or $d.summary.late -ne 3){throw 'sequence mismatch'}
  if(($d.bars|ConvertTo-Json) -ne ($original.bars|ConvertTo-Json)){throw 'bar mismatch'}
  Write-Output "Round $round 48 unique, 4 duplicates, 2 gaps, 3 late, identical bars"
  if($round -eq 2){
   foreach($mode in 'light','dark'){
    $edge='C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe'
    $argsList="--headless --disable-gpu --disable-background-networking --no-first-run --user-data-dir=""$pwd\.runtime\$run-$mode"" --window-size=1400,950 --virtual-time-budget=3000 --screenshot=""$pwd\$Capture\$mode.png"" $url/#$mode"
    $browser=Start-Process -FilePath $edge -WindowStyle Hidden -ArgumentList $argsList -PassThru
    if(!$browser.WaitForExit(30000) -or !(Test-Path "$Capture/$mode.png")){throw 'Capture failed'}
   }
  }
 } finally {
  if($signal){New-Item -ItemType File ($signal.FullName+'.stop') | Out-Null}
  if(!$proc.WaitForExit(30000)){throw 'Shutdown timeout'}
  Write-Output "Launcher exit $($proc.ExitCode) in $(((Get-Date)-$start).TotalSeconds)s $log"
  if($proc.ExitCode -ne 0){throw 'Launcher failed'}
 }
}
