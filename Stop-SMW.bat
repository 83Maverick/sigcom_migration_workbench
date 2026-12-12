@echo off
rem Stops the windowless SMW server (the one started by SMW.exe / the Desktop shortcut).
powershell -NoProfile -Command "$c = Get-NetTCPConnection -LocalPort 8765 -State Listen -ErrorAction SilentlyContinue; if ($c) { Stop-Process -Id $c.OwningProcess -Force; 'SMW stopped.' } else { 'SMW is not running.' }"
timeout /t 2 >nul
