#!/bin/sh
# pipeline-watchdog: monitors producer (kafka) and spark consumer (spark-master)
# restarts them immediately if down, and writes Prometheus textfile metrics.

METRICS_DIR=/metrics
METRICS_FILE="$METRICS_DIR/pipeline_watchdog.prom"

PRODUCER_RESTARTS=0
SPARK_RESTARTS=0

write_metrics() {
  cat <<EOF > "${METRICS_FILE}.tmp"
# HELP pipeline_producer_restarts_total Number of times the producer was restarted by the watchdog
# TYPE pipeline_producer_restarts_total counter
pipeline_producer_restarts_total ${PRODUCER_RESTARTS}
# HELP pipeline_spark_restarts_total Number of times the spark consumer was restarted by the watchdog
# TYPE pipeline_spark_restarts_total counter
pipeline_spark_restarts_total ${SPARK_RESTARTS}
# HELP pipeline_watchdog_last_check_timestamp Unix timestamp of the last watchdog check
# TYPE pipeline_watchdog_last_check_timestamp gauge
pipeline_watchdog_last_check_timestamp $(date +%s)
EOF
  mv "${METRICS_FILE}.tmp" "${METRICS_FILE}"
}

echo "pipeline-watchdog started"
write_metrics

while true; do
  if ! docker exec kafka pgrep -f pharmacy_kafka_producer.py > /dev/null 2>&1; then
    echo "$(date '+%Y-%m-%d %H:%M:%S') - Producer down, restarting..."
    docker exec -d kafka python3 /app/pharmacy_kafka_producer.py
    PRODUCER_RESTARTS=$((PRODUCER_RESTARTS+1))
  fi

  if ! docker exec spark-master pgrep -f spark.py > /dev/null 2>&1; then
    echo "$(date '+%Y-%m-%d %H:%M:%S') - Spark consumer down, restarting..."
    docker exec -d spark-master /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1 /app/spark.py
    SPARK_RESTARTS=$((SPARK_RESTARTS+1))
  fi

  write_metrics
  sleep 2
done
