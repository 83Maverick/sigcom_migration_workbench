@echo off
rem Double-click to start Sigcom Migration Workbench. Close this window to stop it.
title SMW - Sigcom Migration Workbench
cd /d "%~dp0"
if exist ".venv\Scripts\python.exe" (set "PY=.venv\Scripts\python.exe") else (set "PY=python")
echo Starting SMW on http://localhost:8765  (close this window to stop)
"%PY%" -m sigcom serve
if errorlevel 1 pause
