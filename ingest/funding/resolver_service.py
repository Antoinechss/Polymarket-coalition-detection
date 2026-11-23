"""Traces the wallets chosen by the picker, one at a time.

Reads Kafka topic `wallets-to-resolve`, writes Kafka topic `funding-edges`
and the local DuckDB store.

WHY commit the Kafka offset only after the work: if the service crashes midway,
it picks the same wallet up again on restart instead of silently losing it.

Run:  python -m ingest.funding.resolver_service
"""

import json

from kafka import KafkaConsumer, KafkaProducer

from ingest.funding import store
from ingest.funding.resolver import resolve_wallet
from ingest.funding.transfers import BudgetExceeded

INPUT_TOPIC = "wallets-to-resolve"
EDGES_TOPIC = "funding-edges"
CONSUMER_GROUP = "funding-resolver"
MAX_WORK_MS = 30 * 60 * 1000  # Tracing can be slow: Kafka must not assume we died


def process(job: dict, producer, edges_topic: str = EDGES_TOPIC) -> bool:
    """Handles one wallet. Returns True if it was traced, False if it was up to date.

    WHY publish before saving: if we crash in between, the wallet is traced
    again and consumers receive the same edge_id twice, which they can ignore.
    The opposite order could lose edges for good.
    """
    token_id, wallet = job["token_id"], job["wallet"]
    store.save_market_wallet(job)
    if not store.needs_resolving(token_id, wallet, job["last_buy_ts"]):
        return False

    result = resolve_wallet(wallet, job["first_buy_ts"], job["last_buy_ts"])
    edges = store.with_edge_ids(token_id, wallet, result["edges"])

    for edge in edges:
        message = {**edge, "token_id": token_id, "wallet": wallet}
        producer.send(edges_topic, key=wallet.encode(), value=json.dumps(message))
    producer.flush()

    store.save_resolution(token_id, wallet, job["last_buy_ts"], edges, result["warnings"])
    print(f"{wallet}: {len(edges)} edges, {len(result['warnings'])} warnings")
    return True


def run(input_topic: str = INPUT_TOPIC, edges_topic: str = EDGES_TOPIC,
        group: str = CONSUMER_GROUP, once: bool = False) -> int:
    """Main loop. `once` stops when the topic is drained, which is useful for tests."""
    store.init_db()
    consumer = KafkaConsumer(input_topic, bootstrap_servers="localhost:9092",
                             group_id=group,
                             auto_offset_reset="earliest",
                             enable_auto_commit=False,
                             max_poll_records=1,
                             max_poll_interval_ms=MAX_WORK_MS,
                             consumer_timeout_ms=15000 if once else float("inf"),
                             value_deserializer=lambda b: json.loads(b))
    producer = KafkaProducer(bootstrap_servers="localhost:9092", value_serializer=str.encode)

    traced = 0
    try:
        for message in consumer:
            job = message.value
            try:
                traced += process(job, producer, edges_topic)
            except BudgetExceeded:
                # Stop without committing: this wallet stays in Kafka for the next run
                print("Monthly API budget reached: stopping the resolver service")
                break
            except Exception as error:
                # One bad wallet must not stop the service. It stays unresolved, so the
                # picker's next proposal retries it. We print the type only because some
                # error messages contain a URL with our API key.
                print(f"{job['wallet']}: failed ({type(error).__name__}), will retry later")
            consumer.commit()
    finally:
        consumer.close()
        producer.close()
    return traced


if __name__ == "__main__":
    run()
