"""Chooses which wallets to put on the funding map, and in which order.

WHY no suspicion score here: the graph only maps who funded whom. Deciding what
looks suspicious is the job of the flag detector, which is built separately.

WHY largest first: our API budget may run out before every wallet is mapped,
so the wallets with the most money in a market go first.

Reads Kafka topic `features`, writes Kafka topic `wallets-to-resolve`.

Run:  python -m ingest.funding.wallet_picker
"""

import json
import time

from kafka import KafkaConsumer, KafkaProducer

FEATURES_TOPIC = "features"
OUTPUT_TOPIC = "wallets-to-resolve"

# Tunable choices
MIN_BUY_USDC = 500.0   # Below this, a position is too small to be worth an API trace
PICK_EVERY = 30        # Seconds between two rankings
RESEND_AFTER = 3600    # Seconds before proposing the same wallet again


def rank_market(rows: list[dict], min_buy: float = MIN_BUY_USDC) -> list[dict]:
    """Every wallet that put at least `min_buy` into this market, largest first.

    WHY keep wallets that already sold: they did bet on this market, and where
    their money went afterwards is part of the map.
    """
    eligible = [r for r in rows if r.get("first_buy_ts") is not None and r["buy_usdc"] >= min_buy]
    eligible.sort(key=lambda r: (-r["buy_usdc"], r["first_buy_ts"], r["maker"]))
    return [{**row, "rank": place} for place, row in enumerate(eligible, start=1)]


def pick(latest: dict, sent: dict, now: float) -> list[dict]:
    """Jobs to send now, largest position first across all markets."""
    jobs = []
    for token_id, wallets in latest.items():
        for row in rank_market(list(wallets.values())):
            key = (token_id, row["maker"])
            if now - sent.get(key, 0) < RESEND_AFTER:
                continue
            sent[key] = now
            jobs.append({
                "token_id": token_id,
                "wallet": row["maker"],
                "rank": row["rank"],
                "buy_usdc": row["buy_usdc"],
                "avg_buy_price": row["avg_buy_price"],
                "first_buy_ts": row["first_buy_ts"],
                "last_buy_ts": row["last_buy_ts"],
            })
    jobs.sort(key=lambda job: -job["buy_usdc"])
    return jobs


def run(features_topic: str = FEATURES_TOPIC, output_topic: str = OUTPUT_TOPIC, once: bool = False) -> int:
    """Main loop. `once` stops when the topic is drained, which is useful for tests.

    WHY no consumer group: positions live in memory, so after a restart we must
    re-read the topic from the start to rebuild them.
    """
    consumer = KafkaConsumer(features_topic, bootstrap_servers="localhost:9092",
                             auto_offset_reset="earliest",
                             value_deserializer=lambda b: json.loads(b))
    producer = KafkaProducer(bootstrap_servers="localhost:9092", value_serializer=str.encode)

    latest, sent = {}, {}  # token_id → {wallet → latest features}, (token_id, wallet) → last sent
    last_pick, idle_polls, total_sent = 0, 0, 0

    try:
        while True:
            batches = consumer.poll(timeout_ms=1000)
            idle_polls = 0 if batches else idle_polls + 1
            for records in batches.values():
                for message in records:
                    row = message.value
                    latest.setdefault(row["token_id"], {})[row["maker"]] = row

            finished = once and idle_polls >= 5 and latest
            if finished or (not once and time.time() - last_pick >= PICK_EVERY):
                jobs = pick(latest, sent, time.time())
                for job in jobs:
                    producer.send(output_topic, key=job["wallet"].encode(), value=json.dumps(job))
                producer.flush()
                total_sent += len(jobs)
                last_pick = time.time()
                print(f"{len(latest)} markets tracked, {len(jobs)} wallets sent to {output_topic}")

            if finished:
                return total_sent
    finally:
        consumer.close()
        producer.close()


if __name__ == "__main__":
    run()
