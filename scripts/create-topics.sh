#!/usr/bin/env bash
BS=${BOOTSTRAP:-kafka-01:29092}
EXEC="docker compose exec -T kafka-01 kafka-topics --bootstrap-server $BS --create --if-not-exists"

$EXEC --topic ventas-raw        --partitions 3 --replication-factor 2 --config retention.ms=604800000
$EXEC --topic ventas-validadas  --partitions 3 --replication-factor 2 --config retention.ms=259200000
$EXEC --topic ventas-procesadas --partitions 3 --replication-factor 2 --config retention.ms=604800000
$EXEC --topic ventas-rechazadas --partitions 3 --replication-factor 2 --config retention.ms=604800000
$EXEC --topic ventas-raw-dlq    --partitions 1 --replication-factor 2 --config retention.ms=1209600000
$EXEC --topic ventas-agregadas  --partitions 3 --replication-factor 2 --config retention.ms=604800000
