@echo off
REM Deletes the project's Elasticsearch indices (and their data) and recreates them
REM from elasticsearch\mappings. Use it after changing a mapping file.
cd /d "%~dp0.."

echo This deletes ALL data in the indices: articles, posts, story-windows, alerts
set /p CONFIRM=Type YES to continue: 
if /i not "%CONFIRM%"=="YES" (
    echo Cancelled.
    exit /b 0
)

for %%i in (articles posts story-windows alerts) do (
    curl -s -X DELETE "http://localhost:9200/%%i" >nul
    echo deleted %%i
)

docker compose up es-init
