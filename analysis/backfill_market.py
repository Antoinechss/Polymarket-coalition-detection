"""Fills the funding map with one past market, using the live picker and resolver.

WHY not through Kafka: replaying old trades would mix them into the live topics
and the anomaly model. Here the same code writes straight to the funding database.

WHY it's safe to stop: wallets already traced are skipped on the next run.

Run:  python -m analysis.backfill_market [MAX_UNITS_THIS_RUN]
"""

import sys
import time

import pandas as pd

from ingest.funding import resolver_service, store, transfers, wallet_picker

AXIOM_TRADES = "analysis/data/axiom_trades_full.csv"
AXIOM_REVEAL = int(pd.Timestamp("2026-02-26 13:41:18", tz="UTC").timestamp())
MAX_UNITS = 1_000_000  # Spending cap for one run of this script


class NoKafka:
    """Stands in for the Kafka producer: a backfill only writes to the database."""

    def send(self, *args, **kwargs):
        pass

    def flush(self):
        pass


def market_positions(trades: pd.DataFrame) -> dict:
    """token_id → {wallet → position}, with the same fields as the Spark features."""
    buys = trades[trades.side == "BUY"].assign(
        maker=lambda x: x.proxy_wallet.str.lower(),
        usdc=lambda x: x["size"] * x.price,
    )
    rows = buys.groupby(["token_id", "maker"]).agg(
        buy_usdc=("usdc", "sum"),
        buy_shares=("size", "sum"),
        first_buy_ts=("timestamp", "min"),
        last_buy_ts=("timestamp", "max"),
    ).reset_index()
    rows["avg_buy_price"] = rows.buy_usdc / rows.buy_shares

    latest = {}
    for row in rows.to_dict("records"):
        row["first_buy_ts"], row["last_buy_ts"] = int(row["first_buy_ts"]), int(row["last_buy_ts"])
        latest.setdefault(row["token_id"], {})[row["maker"]] = row
    return latest


def backfill(path: str = AXIOM_TRADES, until_ts: int = AXIOM_REVEAL, max_units: int = MAX_UNITS) -> None:
    transfers.MONTHLY_BUDGET = min(transfers.MONTHLY_BUDGET, transfers.units_spent() + max_units)
    store.init_db()

    trades = pd.read_csv(path, dtype={"token_id": str})
    jobs = wallet_picker.pick(market_positions(trades[trades.timestamp < until_ts]), {}, time.time())
    for job in jobs:  # All wallets appear on the map right away, even before being traced
        store.save_market_wallet(job)
    print(f"{len(jobs)} positions to map", flush=True)

    producer = NoKafka()
    traced = failed = 0
    for number, job in enumerate(jobs, start=1):
        try:
            traced += resolver_service.process(job, producer)
        except transfers.BudgetExceeded:
            print("Spending cap reached: run this script again later to continue", flush=True)
            break
        except Exception as error:  # Only the type: some messages contain our API key
            failed += 1
            print(f"{job['wallet']}: failed ({type(error).__name__})", flush=True)
        if number % 10 == 0:
            print(f"Progress: {number}/{len(jobs)} | {transfers.units_spent():,} units this month", flush=True)

    print(f"Done: {traced} traced, {failed} failed, {transfers.units_spent():,} units this month", flush=True)


if __name__ == "__main__":
    backfill(max_units=int(sys.argv[1]) if len(sys.argv) > 1 else MAX_UNITS)
