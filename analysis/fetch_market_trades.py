"""Downloads every fill of one market from Polymarket's Data API.

WHY `taker_only=false`: by default the API returns each fill only on its taker
side. A wallet that bets with resting limit orders is a maker, so most of its
bets would be missing.

WHY each fill can appear twice: with both sides included, the buyer and the
seller each get a row, from their own point of view. Summing per wallet is right.

Run:  python -m analysis.fetch_market_trades [CONDITION_ID] [OUTPUT_CSV]
"""

import sys
import time
from pathlib import Path

import pandas as pd
import requests

URL = "https://data-api.polymarket.com/v2/trades"
AXIOM_CONDITION = "0x804bc34275d7d610dea3293c06105e925ebfcd6e454813aa27d59a882d50e86d"
AXIOM_OUTPUT = Path("analysis/data/axiom_trades_full.csv")
PAGE_SIZE = 1000
MAX_PAGES = 1000     # Safety stop, so a pagination bug can't run forever
MAX_RETRIES = 6


def get_page(params: dict) -> dict:
    """One page, waiting and retrying when the API says it is busy."""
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


def fetch_trades(condition_id: str) -> list[dict]:
    """Follows the API's cursor until the last page."""
    params = {"condition": condition_id, "taker_only": "false", "limit": PAGE_SIZE}
    rows = []
    for page_number in range(1, MAX_PAGES + 1):
        page = get_page(params)
        rows += page["data"]
        print(f"Page {page_number}: {len(rows)} rows")

        cursor = page["pagination"]["next_cursor"]
        if cursor is None:
            return rows
        params["cursor"] = cursor
    raise RuntimeError(f"Stopped after {MAX_PAGES} pages: the download is incomplete")


if __name__ == "__main__":
    condition = sys.argv[1] if len(sys.argv) > 1 else AXIOM_CONDITION
    output = Path(sys.argv[2]) if len(sys.argv) > 2 else AXIOM_OUTPUT

    trades = pd.DataFrame(fetch_trades(condition))
    output.parent.mkdir(parents=True, exist_ok=True)
    trades.to_csv(output, index=False)
    print(f"Saved {len(trades)} rows to {output}")
