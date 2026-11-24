"""Tests for the picker, the store and the resolver service, without Kafka or APIs.

Run:  python -m pytest tests/funding -v
"""

import json
import time

import pytest

from ingest.funding import resolver_service, store, wallet_picker

TOKEN = "123"
WALLET = "0x" + "a" * 40
SOLANA_FUNDER = "FYeqw1FPpDpAPkGjyGp463LtTuC7WJ5ALj4xd7i4yZCa"


def features(maker, first_buy_ts, price, buy_usdc=1000.0, sold=0.0):
    shares = buy_usdc / price
    net = shares - sold
    return {"token_id": TOKEN, "maker": maker, "first_buy_ts": first_buy_ts, "last_buy_ts": first_buy_ts + 10,
            "avg_buy_price": price, "buy_usdc": buy_usdc, "buy_shares": shares, "net_shares": net,
            "potential_profit": net - buy_usdc}


def job(last_buy_ts=200):
    return {"token_id": TOKEN, "wallet": WALLET, "rank": 1, "buy_usdc": 1000.0,
            "avg_buy_price": 0.1, "first_buy_ts": 100, "last_buy_ts": last_buy_ts}


def edge(src=SOLANA_FUNDER, tx_hash="0xtx", amount=500.0):
    return {"src": src, "dst": WALLET, "kind": "relay_in", "chain": "polygon", "token": "USDCE",
            "amount_usd": amount, "ts": 90, "tx_hash": tx_hash, "via": "relay:solana:req"}


class FakeProducer:
    def __init__(self):
        self.sent = []

    def send(self, topic, key=None, value=None):
        self.sent.append((topic, json.loads(value)))

    def flush(self):
        pass


@pytest.fixture
def database(tmp_path, monkeypatch):
    monkeypatch.setattr(store, "DB_PATH", tmp_path / "funding.duckdb")
    store.init_db()


def test_largest_position_is_mapped_first():
    rows = [features("small", 100, 0.1, buy_usdc=600.0), features("large", 300, 0.9, buy_usdc=9000.0),
            features("middle", 200, 0.5, buy_usdc=2000.0)]
    assert [r["maker"] for r in wallet_picker.rank_market(rows)] == ["large", "middle", "small"]


def test_wallet_that_exited_is_still_mapped():
    rows = [features("exited", 100, 0.1, sold=10_000.0), features("holder", 200, 0.5)]
    assert {r["maker"] for r in wallet_picker.rank_market(rows)} == {"exited", "holder"}


def test_largest_position_goes_first_across_markets():
    small = {**features("small", 1, 0.1, buy_usdc=600.0), "token_id": "1"}
    large = {**features("large", 1, 0.1, buy_usdc=9000.0), "token_id": "2"}
    latest = {"1": {"small": small}, "2": {"large": large}}
    assert [job["wallet"] for job in wallet_picker.pick(latest, {}, now=10_000)] == ["large", "small"]


def test_small_bets_and_old_rows_are_not_picked():
    old_row = {"token_id": TOKEN, "maker": "old", "avg_buy_price": 0.01, "buy_usdc": 9000.0}
    rows = [features("small", 1, 0.01, buy_usdc=10.0), old_row, features("real", 100, 0.5)]
    assert [r["maker"] for r in wallet_picker.rank_market(rows)] == ["real"]


def test_every_meaningful_position_is_kept():
    rows = [features(f"w{i}", i, 0.1 + i / 100) for i in range(30)]
    assert len(wallet_picker.rank_market(rows)) == 30


def test_picker_does_not_resend_too_soon():
    latest = {TOKEN: {"w": features("w", 100, 0.1)}}
    sent = {}
    assert len(wallet_picker.pick(latest, sent, now=10_000)) == 1
    assert wallet_picker.pick(latest, sent, now=10_001) == []
    assert len(wallet_picker.pick(latest, sent, now=10_000 + wallet_picker.RESEND_AFTER)) == 1


def test_new_resolution_replaces_old_edges(database):
    store.save_market_wallet(job())
    first = store.with_edge_ids(TOKEN, WALLET, [edge(tx_hash="0xold")])
    second = store.with_edge_ids(TOKEN, WALLET, [edge(tx_hash="0xnew")])
    store.save_resolution(TOKEN, WALLET, 200, first, [])
    store.save_resolution(TOKEN, WALLET, 200, second, [])

    with store.connection(read_only=True) as con:
        assert con.execute("SELECT tx_hash FROM edges").fetchall() == [("0xnew",)]


def test_two_identical_transfers_stay_two_edges(database):
    edges = store.with_edge_ids(TOKEN, WALLET, [edge(), edge()])
    assert len({e["edge_id"] for e in edges}) == 2


def test_edge_ids_are_stable():
    assert store.with_edge_ids(TOKEN, WALLET, [edge()]) == store.with_edge_ids(TOKEN, WALLET, [edge()])


def test_solana_address_keeps_case_in_database(database):
    store.save_market_wallet(job())
    store.save_resolution(TOKEN, WALLET, 200, store.with_edge_ids(TOKEN, WALLET, [edge()]), [])
    with store.connection(read_only=True) as con:
        assert con.execute("SELECT src FROM edges").fetchone()[0] == SOLANA_FUNDER


def test_shared_funder_is_a_candidate_but_hubs_are_not(database):
    other = "0x" + "b" * 40
    for wallet in (WALLET, other):
        store.save_market_wallet({**job(), "wallet": wallet})
        edges = [{**edge(), "dst": wallet}, {**edge(src="0xhub"), "dst": wallet, "kind": "direct", "via": "hub:Exchange"}]
        store.save_resolution(TOKEN, wallet, 200, store.with_edge_ids(TOKEN, wallet, edges), [])

    candidates = store.shared_funders()
    assert [(c[1], c[2]) for c in candidates] == [(SOLANA_FUNDER, 2)]


def test_service_traces_once_then_again_after_a_new_bet(database, monkeypatch):
    calls = []
    def fake_resolve(wallet, first, last):
        calls.append(last)
        return {"wallet": wallet, "edges": [edge()], "warnings": []}
    monkeypatch.setattr(resolver_service, "resolve_wallet", fake_resolve)
    producer = FakeProducer()

    assert resolver_service.process(job(200), producer) is True
    assert resolver_service.process(job(200), producer) is False
    assert resolver_service.process(job(300), producer) is False  # New bet, but traced moments ago

    later = time.time() + store.MIN_RETRACE_AGE + 1
    monkeypatch.setattr(store.time, "time", lambda: later)
    assert resolver_service.process(job(300), producer) is True
    assert calls == [200, 300]
    assert all(topic == "funding-edges" for topic, _ in producer.sent)
    assert producer.sent[0][1]["token_id"] == TOKEN


def test_wallet_is_traced_again_after_ttl(database, monkeypatch):
    monkeypatch.setattr(resolver_service, "resolve_wallet",
                        lambda wallet, first, last: {"wallet": wallet, "edges": [], "warnings": []})
    resolver_service.process(job(), FakeProducer())
    assert store.needs_resolving(TOKEN, WALLET, 200) is False

    monkeypatch.setattr(store.time, "time", lambda: time.monotonic() + 10**12)
    assert store.needs_resolving(TOKEN, WALLET, 200) is True


def test_failed_trace_is_not_marked_resolved(database, monkeypatch):
    def broken(wallet, first, last):
        raise RuntimeError("API down")
    monkeypatch.setattr(resolver_service, "resolve_wallet", broken)

    with pytest.raises(RuntimeError):
        resolver_service.process(job(), FakeProducer())
    assert store.needs_resolving(TOKEN, WALLET, 200) is True
