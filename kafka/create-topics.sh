#!/bin/bash
# Lo ejecuta el servicio `kafka-init` de docker-compose, una vez Kafka está sano.
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka:9092}"
TOPIC="${KAFKA_TOPIC:-streaming-buscador-dev}"
GROUP="${KAFKA_GROUP_ID:-nifi-consumidor-prueba}"
BIN=/opt/kafka/bin

# Creamos el Topic
"$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" \
  --create --if-not-exists --topic "$TOPIC" \
  --partitions 1 --replication-factor 1

# Creamos el Group ID asociado al Topic, apuntando al inicio (así NiFi no pierde
# los primeros mensajes aunque ConsumeKafka use auto.offset.reset=latest).
# Si el grupo ya está activo (NiFi consumiendo) no se puede resetear: se ignora.
"$BIN/kafka-consumer-groups.sh" --bootstrap-server "$BOOTSTRAP" \
  --group "$GROUP" --topic "$TOPIC" \
  --reset-offsets --to-earliest --execute \
  || echo "Grupo $GROUP activo; se conservan sus offsets"

# Verificamos que sí se hayan creado
"$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --describe --topic "$TOPIC"
"$BIN/kafka-consumer-groups.sh" --bootstrap-server "$BOOTSTRAP" --list
