# --- Docker container setup 
open -a Docker                     # wait for the whale icon to stop animating
cd ~/Polymarket-coalition-detection/Polymarket-coalition-detection
source polymarket-coalition-venv/bin/activate
lsof -i :9092                      # must be empty (no Homebrew Kafka)
docker start kafka

# --- Pipeline stages 
polymarket-coalition-venv/bin/python -m ingest.fills_producer             # chain → polygon-orders
polymarket-coalition-venv/bin/python -m anomaly_detection.spark_features   # polygon-orders → features
polymarket-coalition-venv/bin/python -m anomaly_detection.anomaly_scorer   # features → flagged wallets

# --- Taker-maker pairs of one past market (free Data API, cached in analysis/data/fills/)
polymarket-coalition-venv/bin/python -m ingest.market_fills CONDITION_ID

# --- Check topics 
# fills 
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --topic polygon-orders --bootstrap-server localhost:9092 --max-messages 3
# features 
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --topic features --bootstrap-server localhost:9092 --max-messages 3

# --- For structured streaming visualization 
# Spark UI: http://localhost:4040 → Structured Streaming

# --- Reset after feature change
# WARNING: Kafka keeps fills for 7 days only, so older totals in the checkpoint can't be rebuilt.
# Prefer a new checkpoint folder in spark_features.py over deleting this one.
rm -rf anomaly_detection/state/features_v2_ckpt
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --delete --topic features --bootstrap-server localhost:9092