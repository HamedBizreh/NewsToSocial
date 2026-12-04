@echo off
REM Stops all project containers. Data is kept for next time.
cd /d "%~dp0.."
docker compose --profile kibana stop
