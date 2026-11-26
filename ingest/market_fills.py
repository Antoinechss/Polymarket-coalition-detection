"""Taker-maker pairs of one Polymarket market, from the free Data API.

In a notebook (started from the repo root):
    from ingest.market_fills import market_fills
    fills = market_fills("0x...")          # condition id of the market

From a terminal:
    python -m ingest.market_fills CONDITION_ID

HOW it works: each on-chain transaction is one taker order filled by one or
more resting maker orders. The API returns one row per wallet and per fill. A
second download with `taker_only=true` tells us which row is the taker's. Every
other row in the same transaction is a maker that traded with that taker, so
one transaction gives one pair per maker.

WHY "direction": a wallet is long (+1) when it buys the first outcome (Yes) or
sells the second (No), and short (-1) otherwise. The taker and the maker of a
pair always have opposite directions, whichever token each of them used.

The result is cached as a CSV, so a market is downloaded only once.
"""

import sys
import time
from pathlib import Path

import pandas as pd
import requests

URL = "https://data-api.polymarket.com/v2/trades"
CACHE_DIR = Path(__file__).resolve().parents[1] / "analysis" / "data" / "fills"
PAGE_SIZE = 1000
MAX_PAGES = 1000      # Safety stop, so a pagination bug can't run forever
MAX_RETRIES = 6
ROW_KEY = ["transaction_hash", "proxy_wallet", "side", "outcome", "size", "price"]


def get_page(params: dict) -> dict:
    """One page of results, waiting and retrying when the API is busy."""
    for attempt in range(MAX_RETRIES):
        try:
            response = requests.get(URL, params=params, timeout=30)
        except (requests.Timeout, requests.ConnectionError):
            time.sleep(2 ** attempt)
            continue
        if response.status_code in (429, 503):
            time.sleep(int(response.headers.get("Retry-After", 2 ** attempt)))
            continue
        response.raise_for_status()
        return response.json()
    raise RuntimeError(f"Data API still failing after {MAX_RETRIES} tries")


def download_rows(condition_id: str, taker_only: bool) -> pd.DataFrame:
    """Every row of one market, following the API's cursor to the last page."""
    params = {"condition": condition_id, "taker_only": str(taker_only).lower(), "limit": PAGE_SIZE}
    rows = []
    for _ in range(MAX_PAGES):
        page = get_page(params)
        rows += page["data"]
        cursor = page["pagination"]["next_cursor"]
        if cursor is None:
            return pd.DataFrame(rows)
        params["cursor"] = cursor
    raise RuntimeError(f"Stopped after {MAX_PAGES} pages: the download is incomplete")


def direction(side: pd.Series, outcome_index: pd.Series) -> pd.Series:
    """+1 for buy Yes / sell No (long), -1 for buy No / sell Yes (short)."""
    return (((side == "BUY") == (outcome_index == 0)) * 2 - 1).astype(int)


def pair_rows(rows: pd.DataFrame, taker_rows: pd.DataFrame) -> pd.DataFrame:
    """One line per (taker, maker) pair inside a transaction.

    Transactions without exactly one taker row are skipped, because we cannot
    tell who traded with whom there.
    """
    takers = taker_rows[ROW_KEY].drop_duplicates().assign(is_taker=True)
    rows = rows.merge(takers, on=ROW_KEY, how="left")
    rows["is_taker"] = rows.is_taker.fillna(False).astype(bool)
    rows["wallet"] = rows.proxy_wallet.str.lower()
    rows["direction"] = direction(rows.side, rows.outcome_index)

    takers_per_tx = rows.groupby("transaction_hash").is_taker.sum()
    rows = rows[rows.transaction_hash.isin(takers_per_tx[takers_per_tx == 1].index)]

    taker = rows[rows.is_taker][["transaction_hash", "wallet", "side", "outcome", "direction"]]
    maker = rows[~rows.is_taker]
    pairs = maker.merge(taker, on="transaction_hash", suffixes=("_maker", "_taker"))

    return pd.DataFrame({
        "tx": pairs.transaction_hash,
        "ts": pairs.timestamp.astype(int),
        "condition_id": pairs.condition_id,
        "title": pairs.title,
        "taker": pairs.wallet_taker,
        "maker": pairs.wallet_maker,
        "taker_side": pairs.side_taker,
        "taker_outcome": pairs.outcome_taker,
        "taker_direction": pairs.direction_taker,
        "maker_side": pairs.side_maker,
        "maker_outcome": pairs.outcome_maker,
        "maker_direction": pairs.direction_maker,
        "shares": pairs["size"],             # The maker's filled size is what changed hands
        "price": pairs.price,                # The maker's price, for the maker's outcome
        "usdc": pairs["size"] * pairs.price,
    }).sort_values(["ts", "tx", "maker"]).reset_index(drop=True)


def market_fills(condition_id: str, refresh: bool = False) -> pd.DataFrame:
    """Taker-maker pairs of one market. Downloads once, then reads the cached CSV."""
    path = CACHE_DIR / f"{condition_id}.csv"
    if path.exists() and not refresh:
        return pd.read_csv(path)

    rows = download_rows(condition_id, taker_only=False)
    taker_rows = download_rows(condition_id, taker_only=True)
    pairs = pair_rows(rows, taker_rows)

    path.parent.mkdir(parents=True, exist_ok=True)
    pairs.to_csv(path, index=False)
    return pairs


if __name__ == "__main__":
    fills = market_fills(sys.argv[1], refresh="--refresh" in sys.argv)
    wallets = pd.concat([fills.taker, fills.maker]).nunique()
    print(f"{len(fills):,} taker-maker pairs in {fills.tx.nunique():,} transactions, {wallets:,} wallets")
    print(fills.head())
