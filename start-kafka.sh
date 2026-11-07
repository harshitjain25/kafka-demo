#!/usr/bin/env bash
# Starts a single-node Kafka broker on localhost:9092 (KRaft mode, no ZooKeeper, no Docker).
# Needs Java 17+. Set KAFKA_HOME if your Kafka folder is somewhere else.
set -euo pipefail

KAFKA_HOME="${KAFKA_HOME:-$(cd "$(dirname "$0")/.." && pwd)/tools/kafka_2.13-4.4.0}"
DATA_DIR="${KAFKA_DATA_DIR:-$(dirname "$KAFKA_HOME")/kafka-data}"
CONFIG="$(dirname "$KAFKA_HOME")/server.properties"

if [ ! -x "$KAFKA_HOME/bin/kafka-server-start.sh" ]; then
  echo "Kafka not found at $KAFKA_HOME. Download it (see README) or set KAFKA_HOME." >&2
  exit 1
fi

# Use Kafka's default config, but keep the data in a folder we control (not /tmp).
sed "s#^log.dirs=.*#log.dirs=$DATA_DIR#" "$KAFKA_HOME/config/server.properties" > "$CONFIG"

# First run only: format the storage folder with a new cluster id.
if [ ! -f "$DATA_DIR/meta.properties" ]; then
  echo "First run: formatting $DATA_DIR"
  "$KAFKA_HOME/bin/kafka-storage.sh" format --standalone \
    -t "$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)" -c "$CONFIG"
fi

exec "$KAFKA_HOME/bin/kafka-server-start.sh" "$CONFIG"
