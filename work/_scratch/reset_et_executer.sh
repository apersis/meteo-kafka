#!/bin/bash
set -e
export PYTHONPATH=/usr/local/spark/python:/usr/local/spark/python/lib/py4j-0.10.9.7-src.zip
cd /home/jovyan/work

python - <<'PY'
import shutil, time
from pathlib import Path
from hdfs import InsecureClient
from kafka import KafkaAdminClient
from kafka.errors import UnknownTopicOrPartitionError

TOPICS = ["weather_stream", "weather_transformed", "weather_history_raw",
          "weather_records", "weather_anomalies"]
admin = KafkaAdminClient(bootstrap_servers="kafka:9092")
try:
    admin.delete_topics(TOPICS); print("topics supprimes")
except UnknownTopicOrPartitionError:
    print("pas de topic a supprimer")
admin.close()
time.sleep(6)
c = InsecureClient("http://namenode:9870", user="root")
if c.status("/hdfs-data", strict=False):
    c.delete("/hdfs-data", recursive=True); print("hdfs efface")
for p in Path("/home/jovyan/work/checkpoints").glob("*"):
    shutil.rmtree(p, ignore_errors=True)
print("checkpoints effaces")
PY

jupyter nbconvert --to notebook --execute --inplace \
  --ExecutePreprocessor.timeout=900 --ExecutePreprocessor.kernel_name=python3 \
  TP_KAFKA.ipynb
echo "NBCONVERT_EXIT=$?"
