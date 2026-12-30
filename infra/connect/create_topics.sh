#!/bin/bash
# Création explicite des topics : partitions, rétention et compression sont versionnées.
set -e
K="/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --replication-factor 1"
WEEK=604800000
$K --topic parking.sensors.raw --partitions 4 --config retention.ms=$WEEK --config compression.type=zstd
for t in bays zones restrictions calendar weather; do
  $K --topic parking.reference.$t --partitions 1 --config retention.ms=$WEEK --config compression.type=zstd
done
/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
