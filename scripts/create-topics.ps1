# Crea los topics de Kafka para el entorno local (Windows/PowerShell).
# Uso: powershell -ExecutionPolicy Bypass -File .\scripts\create-topics.ps1
# Opcional: $env:BOOTSTRAP="kafka-01:29092"; .\scripts\create-topics.ps1

$BS = if ($env:BOOTSTRAP) { $env:BOOTSTRAP } else { "kafka-01:29092" }

docker compose exec -T kafka-01 kafka-topics --bootstrap-server $BS --create --if-not-exists --topic ventas-raw        --partitions 3 --replication-factor 2 --config retention.ms=604800000
docker compose exec -T kafka-01 kafka-topics --bootstrap-server $BS --create --if-not-exists --topic ventas-validadas  --partitions 3 --replication-factor 2 --config retention.ms=259200000
docker compose exec -T kafka-01 kafka-topics --bootstrap-server $BS --create --if-not-exists --topic ventas-procesadas --partitions 3 --replication-factor 2 --config retention.ms=604800000
docker compose exec -T kafka-01 kafka-topics --bootstrap-server $BS --create --if-not-exists --topic ventas-rechazadas --partitions 3 --replication-factor 2 --config retention.ms=604800000
docker compose exec -T kafka-01 kafka-topics --bootstrap-server $BS --create --if-not-exists --topic ventas-raw-dlq    --partitions 1 --replication-factor 2 --config retention.ms=1209600000
docker compose exec -T kafka-01 kafka-topics --bootstrap-server $BS --create --if-not-exists --topic ventas-agregadas  --partitions 3 --replication-factor 2 --config retention.ms=604800000
