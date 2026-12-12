# Creates an "SMW" shortcut on your Desktop (with the SMW icon) that starts the tool. Run once:
#   powershell -ExecutionPolicy Bypass -File Create-Desktop-Shortcut.ps1
$root = Split-Path -Parent $MyInvocation.MyCommand.Path
$link = Join-Path ([Environment]::GetFolderPath("Desktop")) "SMW.lnk"
$s = (New-Object -ComObject WScript.Shell).CreateShortcut($link)
$s.TargetPath = Join-Path $root "SMW.exe"
$s.WorkingDirectory = $root
$s.IconLocation = (Join-Path $root "assets\smw.ico") + ",0"
$s.WindowStyle = 7
$s.Description = "Sigcom Migration Workbench"
$s.Save()
Write-Host "Shortcut created: $link"
