#!/usr/bin/env bash
set -Eeuo pipefail

mkdir -p preuves-docker/spark-events lake/bronze/history lake/silver
chmod -R a+rwX lake preuves-docker

spark_submit() {
  docker compose exec -T -u 185 -e SPARK_MASTER_URL=spark://spark-master:7077 spark-master \
    /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
    --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 \
    --conf spark.cores.max=4 --conf spark.executor.memory=1g \
    --conf spark.jars.ivy=/tmp/ivy --conf spark.jars.ivySettings=/project/.github/ci/ivysettings.xml "$@"
}

base_packages=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.hadoop:hadoop-aws:3.3.4
delta_packages="$base_packages,io.delta:delta-spark_2.12:3.0.0"
common_args=(--master spark://spark-master:7077 --bootstrap-servers kafka:9092 --lake s3a://lake --minio-endpoint http://minio:9000)

docker compose config > preuves-docker/compose-config.yml
docker image inspect bigdata-minio:2023-10-25 >/dev/null 2>&1 || docker compose build minio
docker compose up -d

for attempt in {1..90}; do
  if curl -fsS http://127.0.0.1:8080/json/ > preuves-docker/spark-master.json && \
     jq -e '[.workers[] | select(.state == "ALIVE")] | length == 2' preuves-docker/spark-master.json >/dev/null && \
     curl -fsS http://127.0.0.1:9000/minio/health/live >/dev/null && \
     docker compose exec -T kafka kafka-topics --bootstrap-server kafka:9092 --describe --topic orders > preuves-docker/kafka-topic.log 2>&1 && \
     grep -q 'PartitionCount: 3' preuves-docker/kafka-topic.log; then
    break
  fi
  if [ "$attempt" -eq 90 ]; then echo 'Services non disponibles'; exit 1; fi
  if docker compose ps --all --format json | jq -s -e 'flatten | any(.[]; .Service == "kafka" and .State == "exited")' >/dev/null; then
    docker compose logs kafka
    exit 1
  fi
  sleep 3
done

docker compose exec -T minio mc alias set local http://minio:9000 minioadmin minioadmin
docker compose exec -T minio mc mb --ignore-existing local/lake
docker compose ps -a | tee preuves-docker/services.log
curl -fsS http://127.0.0.1:8080/ > preuves-docker/spark-master.html
curl -fsS http://127.0.0.1:8888/api/status > preuves-docker/jupyter-status.json || true

spark_submit /project/partie1_cluster.py --master spark://spark-master:7077 | tee preuves-docker/partie1.log
python producer.py --mode file --n 50000 --output orders_history.jsonl
cp orders_history.jsonl lake/bronze/history/
event_args=(--conf spark.eventLog.enabled=true --conf spark.eventLog.dir=file:///project/preuves-docker/spark-events)
spark_submit "${event_args[@]}" /project/partie2_rdd.py | tee preuves-docker/partie2.log
spark_submit "${event_args[@]}" /project/partie3_dataframe.py | tee preuves-docker/partie3.log
docker compose exec -d -T -u 185 -e SPARK_HISTORY_OPTS='-Dspark.history.fs.logDirectory=file:///project/preuves-docker/spark-events' spark-master /opt/spark/bin/spark-class org.apache.spark.deploy.history.HistoryServer
python .github/ci/capture_spark_ui.py || echo 'Les journaux Spark restent disponibles si le navigateur échoue.'
docker compose cp lake/bronze/history/orders_history.jsonl minio:/tmp/orders_history.jsonl
docker compose cp lake/silver/orders_history minio:/tmp/orders_history
docker compose exec -T minio mc cp /tmp/orders_history.jsonl local/lake/bronze/history/orders_history.jsonl
docker compose exec -T minio mc cp --recursive /tmp/orders_history/ local/lake/silver/orders_history/

# Deux groupes de données permettent de contrôler la reprise et la fermeture des fenêtres.
python .github/ci/seed_orders.py before
spark_submit --packages "$delta_packages" /project/partie5_pipeline.py "${common_args[@]}" --stage silver --available-now | tee preuves-docker/partie5-avant.log
python .github/ci/seed_orders.py after
spark_submit --packages "$base_packages" /project/partie4_streaming.py "${common_args[@]}" --duration 45 | tee preuves-docker/partie4.log
spark_submit --packages "$delta_packages" /project/partie5_pipeline.py "${common_args[@]}" --available-now | tee preuves-docker/partie5-reprise.log
spark_submit --packages "$delta_packages" /project/partie5_pipeline.py "${common_args[@]}" --stage show | tee preuves-docker/partie5-verification.log
python - <<'PY'
import json
from pathlib import Path
line = next(line for line in Path('preuves-docker/partie5-verification.log').read_text().splitlines() if line.startswith('VERIFICATION_SILVER '))
data = json.loads(line.split(' ', 1)[1])
assert data['kafka_rows'] == 26 and data['silver_rows'] == 24, data
assert data['silver_duplicates'] == data['keys_missing_from_silver'] == data['keys_only_in_silver'] == 0, data
Path('preuves-docker/silver-verification.json').write_text(json.dumps(data, indent=2))
PY

docker compose exec -T -u root spark-master python3 -m pip install --target /tmp/graphframes-client graphframes-py==0.12.3 matplotlib typing_extensions
docker compose exec -T -u 185 -e PYTHONPATH=/tmp/graphframes-client -e MPLCONFIGDIR=/tmp/matplotlib spark-master \
  /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master \
  --conf spark.driver.bindAddress=0.0.0.0 --conf spark.cores.max=4 --conf spark.executor.memory=1g \
  --conf spark.jars.ivy=/tmp/ivy --conf spark.jars.ivySettings=/project/.github/ci/ivysettings.xml \
  --packages io.graphframes:graphframes-spark3_2.12:0.12.3,org.apache.hadoop:hadoop-aws:3.3.4 \
  /project/partie6_graphframes.py --master spark://spark-master:7077 --minio-endpoint http://minio:9000 \
  --visualization /project/preuves-docker/graphe_tenant_a.png | tee preuves-docker/partie6-graphframes.log
docker compose exec -T -u root spark-master sh -ec 'mkdir -p /tmp/graphx-classes; java -cp "/opt/spark/jars/*" scala.tools.nsc.Main -usejavacp -d /tmp/graphx-classes /project/Partie6GraphX.scala; cd /tmp/graphx-classes; python3 -m zipfile -c /tmp/partie6-graphx.jar ./*.class'
spark_submit --packages org.apache.hadoop:hadoop-aws:3.3.4 --class Partie6GraphX /tmp/partie6-graphx.jar s3a://lake http://minio:9000 | tee preuves-docker/partie6-graphx.log
grep -q 'COMPARISON: 114 vertices, 0 mismatches' preuves-docker/partie6-graphx.log

docker compose exec -T minio mc ls --recursive local/lake/ | tee preuves-docker/minio-objects.log
grep -q 'bronze/orders_raw/part-' preuves-docker/minio-objects.log
grep -q 'gold/kpi_city_10min/_delta_log/' preuves-docker/minio-objects.log
grep -q 'gold/graph_analysis/comparison_degrees/' preuves-docker/minio-objects.log
