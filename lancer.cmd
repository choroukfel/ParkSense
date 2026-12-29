@echo off
rem Double-cliquer pour lancer ParkSense. Options : voir lancer.ps1
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0lancer.ps1" %*
pause
