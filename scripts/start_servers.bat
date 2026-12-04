@echo off
REM Starts Kafka and Elasticsearch in Docker (Docker Desktop must be running).
REM Add "kibana" to also start Kibana:   scripts\start_servers.bat kibana
cd /d "%~dp0.."

if /i "%1"=="kibana" (
    docker compose --profile kibana up -d
) else (
    docker compose up -d
)

echo.
echo Waiting for the servers to become healthy...
docker compose ps
echo.
echo Kafka:          localhost:9092
echo Elasticsearch:  http://localhost:9200
if /i "%1"=="kibana" echo Kibana:         http://localhost:5601  (first start takes 1-2 minutes)
