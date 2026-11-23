"""Chooses which wallets in each market are worth tracing.

WHY pick: tracing every wallet would burn our API quota. The most interesting
wallets are those with the most to gain if their bet is right, and that are
still holding it.

WHY this works live: potential profit is "shares held - money paid". It needs
only the trades seen so far, never the market's outcome.

Reads Kafka topic `features`, writes Kafka topic `wallets-to-resolve`.

Run:  python -m ingest.funding.wallet_picker
"""

import json
import time
from bisect import bisect_left, bisect_right

from kafka import KafkaConsumer, KafkaProducer

FEATURES_TOPIC = "features"
OUTPUT_TOPIC = "wallets-to-resolve"

# Tunable choices
TOP_K = 20             # Wallets traced per market
MIN_BUY_USDC = 500.0   # Ignore small bets: they can look "early and cheap" by chance
PICK_EVERY = 30        # Seconds between two rankings
RESEND_AFTER = 3600    # Seconds before proposing the same wallet again


def _percentiles(rows: list[dict], field: str) -> dict[str, float]:
    """Each wallet's standing in this market, from near 0 (lowest) to 1 (highest)."""
    ordered = sorted(row[field] for row in rows)
    return {row["maker"]: (bisect_left(ordered, row[field]) + bisect_right(ordered, row[field]) + 1)
                          / (2 * len(ordered))
            for row in rows}


def rank_market(rows: list[dict], top_k: int = TOP_K, min_buy: float = MIN_BUY_USDC) -> list[dict]:
    """The market's top wallets by potential profit x conviction.

    WHY a percentile: a $10,000 upside is huge in a small market and ordinary
    in a big one, so each wallet is compared with its own market.

    WHY conviction (share of bought shares still held): market makers buy and
    sell all day. A wallet that keeps its position is making a real bet.
    """
    eligible = [r for r in rows
                if r.get("first_buy_ts") is not None and r["buy_usdc"] >= min_buy and r["net_shares"] > 0]
    profit = _percentiles(eligible, "potential_profit")

    scored = [{**r, "score": profit[r["maker"]] * min(r["net_shares"] / r["buy_shares"], 1.0)}
              for r in eligible]
    scored.sort(key=lambda r: (-r["score"], r["first_buy_ts"], r["maker"]))
    return [{**row, "rank": place} for place, row in enumerate(scored[:top_k], start=1)]


def pick(latest: dict, sent: dict, now: float) -> list[dict]:
    """Jobs to send now: top wallets we haven't proposed recently."""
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
                "score": row["score"],
                "buy_usdc": row["buy_usdc"],
                "avg_buy_price": row["avg_buy_price"],
                "first_buy_ts": row["first_buy_ts"],
                "last_buy_ts": row["last_buy_ts"],
            })
    return jobs


def run(features_topic: str = FEATURES_TOPIC, output_topic: str = OUTPUT_TOPIC, once: bool = False) -> int:
    """Main loop. `once` stops when the topic is drained, which is useful for tests.

    WHY no consumer group: rankings live in memory, so after a restart we must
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
