#!/bin/bash

cd "$(dirname "$0")"

docker compose exec kafka kafka-topics \
  --bootstrap-server kafka:29092 \
  --create --if-not-exists \
  --topic sensor-events \
  --partitions 1 \
  --replication-factor 1
