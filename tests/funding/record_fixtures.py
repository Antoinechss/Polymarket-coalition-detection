"""Records the real API answers for the Axiom wallets, so tests can replay them.

WHY: tests should give the same result every time, work offline, and spend no
API quota. Run this again only when the resolver needs new data, for example
after enabling a new chain on Alchemy.

Run:  python -m tests.funding.record_fixtures
"""

import json
from pathlib import Path

import pandas as pd

from ingest.funding import resolver

CSV_PATH = Path("analysis/data/axiom_trades.csv")
OUTPUT = Path(__file__).parent / "recorded" / "axiom.json"
YES_TOKEN = "103085646832854751469717081566514513444624814137586278494175134470235906780198"
WALLETS = [
    "0x1d9af60c679cd0b577c3c4ccb4b1a4be4174426d",  # predictorxyz
    "0xb3768b87f4dcb77a92f2e73f5a54ef2d01ab8817",
    "0x581f34349babaf03b2d3c8f5f60cf44ffbe19a3a",
    "0xf8b6702ec7cfa90cbd57924acd82a6c2e68085a1",
]

recorded = {"windows": {}, "transfers": {}, "fills": {}, "deposits": {}, "hubs": {}, "unavailable": []}


def recording(name: str, real_function):
    """Wraps an API function to save each answer, including "this chain is unavailable"."""
    def wrapper(*args):
        key = "|".join(args)
        try:
            answer = real_function(*args)
        except RuntimeError:
            recorded["unavailable"].append(f"{name}:{key}")
            raise
        recorded[name][key] = answer
        return answer
    return wrapper


if __name__ == "__main__":
    resolver.get_transfers = recording("transfers", resolver.get_transfers)
    resolver.hub_info = recording("hubs", resolver.hub_info)
    resolver.by_fill_tx = recording("fills", resolver.by_fill_tx)
    resolver.by_deposit_tx = recording("deposits", resolver.by_deposit_tx)

    trades = pd.read_csv(CSV_PATH, dtype={"token_id": str})
    buys = trades[(trades["token_id"] == YES_TOKEN) & (trades["side"] == "BUY")]

    for wallet in WALLETS:
        times = buys[buys["proxy_wallet"].str.lower() == wallet]["timestamp"]
        window = {"first_buy_ts": int(times.min()), "last_buy_ts": int(times.max())}
        recorded["windows"][wallet] = window
        result = resolver.resolve_wallet(wallet, window["first_buy_ts"], window["last_buy_ts"])
        print(f"{wallet}: {len(result['edges'])} edges, {len(result['warnings'])} warnings")

    recorded["unavailable"] = sorted(set(recorded["unavailable"]))
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text(json.dumps(recorded))
    print(f"Saved {OUTPUT} ({OUTPUT.stat().st_size / 1_000_000:.2f} MB)")
