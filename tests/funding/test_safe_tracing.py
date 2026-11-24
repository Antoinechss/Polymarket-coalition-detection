"""Tests that one huge address can't block a trace or burn the API quota.

Run:  python -m pytest tests/funding/test_safe_tracing.py -v
"""

import json

import pytest

from ingest.funding import hubs, resolver, resolver_service, store, transfers

WALLET = "0x" + "a" * 40
BUSY = "0x" + "b" * 40


def raw_transfer(number, src=BUSY, dst=WALLET):
    return {"uniqueId": f"id{number}", "hash": f"0xtx{number}", "blockNum": hex(number), "asset": "USDC", "from": src, "to": dst,
            "rawContract": {"value": hex(5_000_000), "decimal": "0x6", "address": "0x" + "c" * 40},
            "metadata": {"blockTimestamp": "2026-02-24T00:00:00Z"}}


class FakeChain:
    """Answers like Alchemy for an address with endless transfers. One block = one second."""

    def __init__(self, head=100_000):
        self.head = head
        self.calls = []

    def __call__(self, method, params=None, url=None, timeout=None):
        self.calls.append((method, params))
        if method == "eth_blockNumber":
            return hex(self.head)
        if method == "eth_getBlockByNumber":
            return {"timestamp": hex(int(params[0], 16))}
        return {"transfers": [raw_transfer(len(self.calls))], "pageKey": "more"}


@pytest.fixture
def chain(tmp_path, monkeypatch):
    fake = FakeChain()
    monkeypatch.setattr(transfers, "rpc", fake)
    monkeypatch.setattr(transfers, "CACHE_DIR", tmp_path / "transfers")
    monkeypatch.setattr(transfers, "WINDOW_DIR", tmp_path / "transfers" / "windows")
    monkeypatch.setattr(transfers, "USAGE_PATH", tmp_path / "usage.json")
    monkeypatch.setattr(transfers, "_block_of_hour", {})
    return fake


def page_calls(fake):
    return sum(method == "alchemy_getAssetTransfers" for method, _ in fake.calls)


def test_huge_history_stops_at_the_page_limit(chain):
    with pytest.raises(transfers.HistoryTooLarge):
        transfers.get_transfers(BUSY)
    assert page_calls(chain) == transfers.MAX_HISTORY_PAGES


def test_huge_history_is_remembered(chain):
    with pytest.raises(transfers.HistoryTooLarge):
        transfers.get_transfers(BUSY)
    calls_before = len(chain.calls)

    with pytest.raises(transfers.HistoryTooLarge):
        transfers.get_transfers(BUSY)
    assert len(chain.calls) == calls_before


def test_window_reads_one_page_and_is_cached(chain):
    transfers.get_window(BUSY, "polygon", "in", to_ts=20_000)
    assert page_calls(chain) == 1
    calls_before = len(chain.calls)

    transfers.get_window(BUSY, "polygon", "in", to_ts=20_000)
    assert len(chain.calls) == calls_before


def test_funding_window_reads_newest_first_and_cashouts_oldest_first(chain):
    transfers.get_window(BUSY, "polygon", "in", to_ts=20_000)
    transfers.get_window(BUSY, "polygon", "out", from_ts=20_000)
    orders = [params[0]["order"] for method, params in chain.calls if method == "alchemy_getAssetTransfers"]
    assert orders == ["desc", "asc"]


def test_block_search_lands_just_after_the_target(chain):
    block = transfers.block_after(20_000, "polygon")
    assert 20_000 <= block <= 21_600 + 3600


def test_budget_blocks_the_call_before_it_is_made(chain):
    transfers.USAGE_PATH.write_text(json.dumps({transfers.datetime.now(transfers.timezone.utc).strftime("%Y-%m"): transfers.MONTHLY_BUDGET}))
    with pytest.raises(transfers.BudgetExceeded):
        transfers.chain_rpc("eth_blockNumber", [], "polygon")
    assert chain.calls == []


def test_units_are_counted(chain):
    transfers.chain_rpc("alchemy_getAssetTransfers", [{}], "polygon")
    assert sum(json.loads(transfers.USAGE_PATH.read_text()).values()) == 120


def test_legacy_polymarket_exchange_is_never_a_funder():
    # Found in the Axiom backfill: it paid only 103 addresses in its last 1,000
    # transfers, so the activity rule alone did not catch it
    info = hubs.hub_info("0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E")
    assert info["category"] in resolver.SKIPPED_CATEGORIES


def test_only_the_largest_funders_are_followed(monkeypatch):
    monkeypatch.setattr(resolver, "hub_info", lambda address, chain="polygon": None)
    money = {(f"0x{i}", "polygon"): 10.0 for i in range(9)}
    assert len(resolver._largest_funders(money, [])) == resolver.MAX_PARENTS


def test_following_stops_once_most_money_is_covered(monkeypatch):
    monkeypatch.setattr(resolver, "hub_info", lambda address, chain="polygon": None)
    money = {("0xbig", "polygon"): 950.0, ("0xsmall", "polygon"): 50.0}
    assert resolver._largest_funders(money, []) == [("0xbig", "polygon")]


def test_oversized_wallet_falls_back_to_a_window_and_warns(monkeypatch):
    def too_large(address, chain):
        raise transfers.HistoryTooLarge("huge")
    row = {"id": "1", "chain": "polygon", "tx_hash": "0xtx", "block": 1, "ts": 50, "token": "USDC", "token_address": "0xc",
           "src": BUSY, "dst": WALLET, "amount": 500.0, "direction": "in"}
    monkeypatch.setattr(resolver, "get_transfers", too_large)
    monkeypatch.setattr(resolver, "get_window", lambda address, chain, direction, a, b: [row] if direction == "in" and address == WALLET else [])
    monkeypatch.setattr(resolver, "hub_info", lambda address, chain="polygon": None)

    result = resolver.resolve_wallet(WALLET, 0, 100)
    assert [(e["src"], e["amount_usd"]) for e in result["edges"]] == [(BUSY, 500.0)]
    assert any("very large" in warning for warning in result["warnings"])


def test_wallet_with_many_funders_keeps_the_largest(monkeypatch):
    rows = [{"id": str(i), "chain": "polygon", "tx_hash": f"0xtx{i}", "block": i, "ts": 50, "token": "USDC", "token_address": "0xc",
             "src": f"0x{i:040x}", "dst": WALLET, "amount": 10.0 + i, "direction": "in"} for i in range(30)]
    monkeypatch.setattr(resolver, "get_transfers", lambda address, chain: rows if address == WALLET else [])
    monkeypatch.setattr(resolver, "hub_info", lambda address, chain="polygon": None)

    edges = [e for e in resolver.resolve_wallet(WALLET, 1000, 100)["edges"] if e["kind"] == "direct"]
    assert len(edges) == resolver.MAX_EDGES_PER_WALLET
    assert min(e["amount_usd"] for e in edges) == 20.0


def test_budget_stop_leaves_the_wallet_unresolved(tmp_path, monkeypatch):
    monkeypatch.setattr(store, "DB_PATH", tmp_path / "funding.duckdb")
    store.init_db()
    def no_budget(wallet, first, last):
        raise transfers.BudgetExceeded("done")
    monkeypatch.setattr(resolver_service, "resolve_wallet", no_budget)
    job = {"token_id": "1", "wallet": WALLET, "rank": 1, "buy_usdc": 1000.0, "avg_buy_price": 0.1,
           "first_buy_ts": 100, "last_buy_ts": 200}

    with pytest.raises(transfers.BudgetExceeded):
        resolver_service.process(job, producer=None)
    assert store.needs_resolving("1", WALLET, 200) is True
