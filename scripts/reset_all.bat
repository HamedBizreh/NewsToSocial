@echo off
REM Fresh start: empties the Kafka topics, the Elasticsearch indices, the Spark
REM checkpoints and the story mapping. Kibana dashboards are kept.
REM   scripts\reset_all.bat        keep the collected raw data
REM   scripts\reset_all.bat full   also move data\raw to data\raw-old and clear the RSS seen list
setlocal
cd /d "%~dp0.."

echo This deletes all Kafka messages, all data in the indices
echo (articles, posts, story-windows, alerts), the Spark checkpoints and data\stories.
if /i "%~1"=="full" echo It also moves data\raw to data\raw-old and deletes data\state.
if /i "%~1"=="full" if exist data\raw-old (
    echo data\raw-old already exists - delete or rename it first.
    exit /b 1
)
echo Close every producer and Spark job window first.
set /p CONFIRM=Type YES to continue:
if /i not "%CONFIRM%"=="YES" (
    echo Cancelled.
    exit /b 0
)

docker compose --profile kibana down
call scripts\start_servers.bat kibana
call scripts\wait_servers.bat

for %%i in (articles posts story-windows alerts) do (
    curl -s -X DELETE "http://localhost:9200/%%i" >nul
    echo deleted index %%i
)
docker compose up es-init

if exist checkpoints rmdir /s /q checkpoints
if exist data\stories rmdir /s /q data\stories

if /i "%~1"=="full" (
    if exist data\state rmdir /s /q data\state
    if exist data\raw move data\raw data\raw-old >nul
    echo Moved data\raw to data\raw-old
)

echo.
echo Reset done. Kafka topics and indices are empty.
endlocal
