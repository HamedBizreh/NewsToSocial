@echo off
REM Runs the whole pipeline in order.
REM   scripts\run_all.bat live     collect live RSS + Bluesky data
REM   scripts\run_all.bat sample   replay the data sample in samples\
REM Long-running producers and Spark jobs open in their own windows.
setlocal
cd /d "%~dp0.."

set "MODE=%~1"
if /i not "%MODE%"=="live" if /i not "%MODE%"=="sample" (
    echo Usage: scripts\run_all.bat live ^| sample
    exit /b 1
)
set "PY=.venv\Scripts\python"

echo.
echo === 1/7 Starting the servers ===
call scripts\start_servers.bat kibana
call scripts\wait_servers.bat
timeout /t 10 /nobreak >nul

echo.
echo === 2/7 Building the Scala project ===
call sbt -batch package
if errorlevel 1 exit /b 1
set "NTS_SKIP_BUILD=1"

echo.
if /i "%MODE%"=="live" (
    echo === 3/7 Starting the producers ===
    start "RSS producer" cmd /k %PY% producers\rss_producer.py
    start "Bluesky producer" cmd /k %PY% producers\bluesky_producer.py --links-only
    echo Let the producers collect data for at least 30-60 minutes.
    echo Keep their windows open, then come back to this window.
    pause
) else (
    echo === 3/7 Replaying the data sample ===
    xcopy samples data\raw /E /I /Y >nul
    for %%f in (samples\news-articles\*.jsonl) do set "DAY=%%~nf"
)
if /i "%MODE%"=="sample" %PY% producers\replay.py --topic all --day %DAY%

echo.
echo === 4/7 Clustering articles into stories ===
if exist data\stories rmdir /s /q data\stories
call scripts\run_spark.bat nts.StoryClustering --json "data/raw/news-articles/*.jsonl" data\stories
if not exist data\stories (
    echo Clustering failed - see the output above.
    exit /b 1
)

echo.
echo === 5/7 Starting the streaming jobs ===
start "EsIndexer" cmd /k scripts\run_spark.bat nts.EsIndexer data\stories
timeout /t 20 /nobreak >nul
start "KafkaReader" cmd /k scripts\run_spark.bat nts.KafkaReader data\stories

if /i "%MODE%"=="sample" (
    echo Letting the streaming jobs read the replayed data...
    timeout /t 90 /nobreak
    echo Sending one minute of live posts to move the watermark forward...
    %PY% producers\bluesky_producer.py --links-only --seconds 60 --no-save
)

:check
echo.
echo Documents in Elasticsearch:
for %%i in (articles posts story-windows alerts) do (
    for /f "delims=" %%c in ('curl -s "http://localhost:9200/%%i/_count?filter_path=count"') do echo   %%i  %%c
)
choice /c YN /m "Have the counts stopped changing (run the analytics now)"
if errorlevel 2 (
    timeout /t 30 /nobreak
    goto check
)

echo.
echo === 6/7 Spark SQL analytics ===
call scripts\run_spark.bat nts.StoryAnalytics

echo.
echo === 7/7 Dashboard ===
start "" http://localhost:5601/app/dashboards
echo Open "News-to-Social Spread Tracker" and set the time range to cover your data.
echo.
echo The producers and streaming jobs keep running in their own windows.
echo To stop: close those windows, then run scripts\stop_servers.bat
endlocal
