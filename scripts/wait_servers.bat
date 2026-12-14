@echo off
REM Waits until Kafka and Elasticsearch report "healthy" in Docker.
for %%c in (nts-kafka nts-elasticsearch) do call :wait %%c
exit /b 0

:wait
echo Waiting for %1 ...
:loop
for /f %%s in ('docker inspect -f "{{.State.Health.Status}}" %1 2^>nul') do if "%%s"=="healthy" exit /b 0
timeout /t 3 /nobreak >nul
goto loop
