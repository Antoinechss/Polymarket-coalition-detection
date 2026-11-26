"""Run:  python -m pytest tests/test_market_fills.py -v"""

import pandas as pd

from ingest.market_fills import pair_rows


def row(tx, wallet, side, outcome, size, price):
    return {"transaction_hash": tx, "proxy_wallet": wallet, "side": side, "outcome": outcome,
            "outcome_index": 0 if outcome == "Yes" else 1, "size": size, "price": price,
            "timestamp": 100, "condition_id": "0xc", "title": "Test market"}


def test_one_taker_is_paired_with_each_maker():
    rows = pd.DataFrame([
        row("0x1", "0xTaker", "BUY", "Yes", 30, 0.6),
        row("0x1", "0xMaker1", "SELL", "Yes", 10, 0.6),   # Sold Yes to the taker
        row("0x1", "0xMaker2", "BUY", "No", 20, 0.4),     # Bought the opposite outcome
    ])
    pairs = pair_rows(rows, rows.iloc[[0]])
    assert pairs.set_index("maker").shares.to_dict() == {"0xmaker1": 10, "0xmaker2": 20}
    assert set(pairs.taker) == {"0xtaker"}
    assert (pairs.taker_direction == 1).all() and (pairs.maker_direction == -1).all()


def test_transaction_without_a_clear_taker_is_skipped():
    rows = pd.DataFrame([row("0x1", "0xA", "BUY", "Yes", 10, 0.5), row("0x1", "0xB", "SELL", "Yes", 10, 0.5)])
    assert pair_rows(rows, rows.iloc[[]]).empty
