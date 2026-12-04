@echo off
REM The topics are created automatically when the servers start.
REM Run this only if you deleted them or want to check them. Safe to run more than once.

for %%t in (news-articles social-posts) do (
    docker exec nts-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic %%t --partitions 3 --replication-factor 1
)

echo.
echo Topics on Kafka:
docker exec nts-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
