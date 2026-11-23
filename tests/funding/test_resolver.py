"""Tests for the funding resolver.

The first group replays real recorded answers for the Axiom case. The second
group uses tiny invented examples for situations Axiom doesn't contain.

Run:  python -m pytest tests/funding -v
"""

import json
from pathlib import Path

import pytest

from ingest.funding import hubs, resolver

RECORDED = json.loads((Path(__file__).parent / "recorded" / "axiom.json").read_text())

PREDICTOR = "0x1d9af60c679cd0b577c3c4ccb4b1a4be4174426d"
WALLET_B = "0xb3768b87f4dcb77a92f2e73f5a54ef2d01ab8817"
WALLET_D = "0xf8b6702ec7cfa90cbd57924acd82a6c2e68085a1"
FUNDER_5398 = "0x5398df60986177a6b42301b80433ce8b9017e1e5"
FUNDER_SOLANA = "FYeqw1FPpDpAPkGjyGp463LtTuC7WJ5ALj4xd7i4yZCa"
CASHOUT_SOLANA = "H9BiFiEHrZeMQuXHJbbHgomoyTND229e5w2VPDHtQ9xx"
SAFE_RELAYER = "0x9071c7c588740eA5fC0b1AeEF9a8EEf4b905b22e"
LOOKALIKE = "0xb37a388759981ad9e6c95ca73905da241c6b8817"
WRAPPED_COLLATERAL = "0x3a3bd7bb9528e159577f7c2e685cc81a765002e2"
HUB_EE7A = "0xee7ae85f2fe2239e27d9c1e23fffe168d63b4055"


@pytest.fixture
def replay(monkeypatch):
    """Answers every API call from the recording."""
    def answer_from(name):
        def answer(*args):
            key = "|".join(args)
            if f"{name}:{key}" in RECORDED["unavailable"]:
                raise RuntimeError("unavailable when recorded")
            return RECORDED[name][key]
        return answer

    monkeypatch.setattr(resolver, "get_transfers", answer_from("transfers"))
    monkeypatch.setattr(resolver, "hub_info", answer_from("hubs"))
    monkeypatch.setattr(resolver, "by_fill_tx", answer_from("fills"))
    monkeypatch.setattr(resolver, "by_deposit_tx", answer_from("deposits"))


def axiom(wallet):
    window = RECORDED["windows"][wallet]
    return resolver.resolve_wallet(wallet, window["first_buy_ts"], window["last_buy_ts"])


def test_predictorxyz_has_its_four_relay_deposits(replay):
    edges = [e for e in axiom(PREDICTOR)["edges"] if e["kind"] == "relay_in" and e["dst"] == PREDICTOR]
    found = {(e["src"], round(e["amount_usd"], 2), e["via"].split(":")[1]) for e in edges}
    assert found == {
        (FUNDER_5398, 30548.14, "arbitrum"),
        (FUNDER_5398, 19885.58, "polygon"),
        (FUNDER_SOLANA, 6757.22, "solana"),
        (FUNDER_SOLANA, 13308.37, "solana"),
    }


def test_predictorxyz_bets_right_after_being_funded(replay):
    edges = {round(e["amount_usd"]): e for e in axiom(PREDICTOR)["edges"] if e["kind"] == "relay_in"}
    first_bet = RECORDED["windows"][PREDICTOR]["first_buy_ts"]
    assert 2 <= (first_bet - edges[30548]["ts"]) / 60 < 3

    second_bet = 1771970378  # 2026-02-24 21:59:38 UTC
    assert 17 <= (second_bet - edges[19886]["ts"]) / 60 < 18


def test_solana_address_keeps_its_case(replay):
    assert FUNDER_SOLANA in {e["src"] for e in axiom(PREDICTOR)["edges"]}


def test_wallet_d_funding_and_cashout(replay):
    edges = axiom(WALLET_D)["edges"]

    funding = [e for e in edges if e["kind"] == "relay_in"]
    assert len(funding) == 1
    assert funding[0]["src"] == "0x3069ffc4111e9001796e8f32c0c7570ba6861a78"
    assert funding[0]["amount_usd"] == pytest.approx(6144.978062)
    assert funding[0]["via"].startswith("relay:base:")

    cashouts = [e for e in edges if e["kind"] == "relay_out"]
    assert len(cashouts) == 1
    assert cashouts[0]["dst"] == CASHOUT_SOLANA
    assert cashouts[0]["amount_usd"] == pytest.approx(26744.535264)
    assert cashouts[0]["via"].startswith("relay:solana:")


def test_predictorxyz_large_cashout_goes_to_ethereum(replay):
    cashouts = [e for e in axiom(PREDICTOR)["edges"] if e["kind"] == "relay_out" and e["amount_usd"] > 400_000]
    assert len(cashouts) == 1
    assert cashouts[0]["amount_usd"] == pytest.approx(477427.997328)
    assert cashouts[0]["via"].startswith("relay:ethereum:")


def test_polymarket_payout_is_not_funding(replay):
    assert all(WRAPPED_COLLATERAL not in (e["src"], e["dst"]) for e in axiom(WALLET_D)["edges"])


def test_safe_relayer_is_a_hub_and_never_a_funder(replay):
    assert hubs.hub_info(SAFE_RELAYER)["category"] == "relayer"
    for wallet in RECORDED["windows"]:
        for edge in axiom(wallet)["edges"]:
            assert SAFE_RELAYER.lower() not in (edge["src"], edge["dst"])


def test_dust_from_lookalike_is_ignored(replay):
    dust = {"src": LOOKALIKE, "dst": WALLET_B, "amount": 1e-18}
    assert hubs.ignore_reason(dust, WALLET_B) == "poisoning"
    assert all(LOOKALIKE not in (e["src"], e["dst"]) for e in axiom(WALLET_B)["edges"])


def test_second_hop_stops_at_a_hub(replay):
    edges = axiom(PREDICTOR)["edges"]
    to_funder = [e for e in edges if e["kind"] == "parent" and e["dst"] == FUNDER_5398 and e["src"] == HUB_EE7A]
    assert to_funder and all(e["via"].startswith("hub:") for e in to_funder)
    assert all(e["dst"] != HUB_EE7A for e in edges)


# --- Invented examples ---

WALLET = "0x" + "a" * 40
FRIEND = "0x" + "b" * 40
GRANDPARENT = "0x" + "c" * 40
GREAT_GRANDPARENT = "0x" + "d" * 40
SOLVER = "0x" + "e" * 40
SOLVER_HUB = {"is_hub": True, "category": "relay", "label": "Relay: Solver"}


def transfer(src, dst, amount, ts, tx, chain="polygon"):
    return {"id": f"{tx}:{src}", "chain": chain, "tx_hash": tx, "block": ts, "ts": ts,
            "token": "USDC", "token_address": "0x0", "src": src, "dst": dst, "amount": amount}


def relay_request(user, recipient, amount, origin=42161, status="success"):
    return {"id": f"req-{user[:4]}-{amount}", "status": status, "user": user, "sender": user, "recipient": recipient,
            "origin_chain": origin, "destination_chain": 137, "deposit_ts": 40, "amount_in": amount, "amount_out": amount}


def build_world(monkeypatch, rows, hub_map=None, fills=None, broken_chains=()):
    """Replaces the APIs with a small invented blockchain."""
    def history(address, chain):
        if chain in broken_chains:
            raise RuntimeError("chain unavailable")
        return [{**r, "direction": "in" if r["dst"] == address else "out"}
                for r in rows if r["chain"] == chain and address in (r["src"], r["dst"])]

    monkeypatch.setattr(resolver, "get_transfers", history)
    monkeypatch.setattr(resolver, "hub_info", lambda address, chain="polygon": (hub_map or {}).get(address))
    monkeypatch.setattr(resolver, "by_fill_tx", lambda tx: (fills or {}).get(tx, []))
    monkeypatch.setattr(resolver, "by_deposit_tx", lambda tx: [])


def test_one_transaction_with_several_relay_requests(monkeypatch):
    rows = [transfer(SOLVER, WALLET, 500, 50, "0xtx")]
    fills = {"0xtx": [relay_request(GRANDPARENT, FRIEND, 500), relay_request(FRIEND, WALLET, 500)]}
    build_world(monkeypatch, rows, {SOLVER: SOLVER_HUB}, fills)
    edges = resolver.resolve_wallet(WALLET, 0, 100, max_hops=1)["edges"]
    assert [e["src"] for e in edges] == [FRIEND]


def test_unresolved_relay_transfer_stays_visible(monkeypatch):
    build_world(monkeypatch, [transfer(SOLVER, WALLET, 500, 50, "0xtx")], {SOLVER: SOLVER_HUB})
    edges = resolver.resolve_wallet(WALLET, 0, 100)["edges"]
    assert [(e["src"], e["via"]) for e in edges] == [(SOLVER, "relay:unresolved")]


def test_refunded_relay_request_is_not_funding(monkeypatch):
    rows = [transfer(SOLVER, WALLET, 500, 50, "0xtx")]
    fills = {"0xtx": [relay_request(FRIEND, WALLET, 500, status="refund")]}
    build_world(monkeypatch, rows, {SOLVER: SOLVER_HUB}, fills)
    edges = resolver.resolve_wallet(WALLET, 0, 100)["edges"]
    assert [e["via"] for e in edges] == ["relay:unresolved"]


def test_money_after_the_last_bet_is_ignored(monkeypatch):
    build_world(monkeypatch, [transfer(FRIEND, WALLET, 500, 200, "0xtx")])
    assert resolver.resolve_wallet(WALLET, 0, 100)["edges"] == []


def test_trace_stops_after_two_hops(monkeypatch):
    rows = [transfer(GREAT_GRANDPARENT, GRANDPARENT, 500, 10, "0x1"),
            transfer(GRANDPARENT, FRIEND, 500, 20, "0x2"),
            transfer(FRIEND, WALLET, 500, 30, "0x3")]
    build_world(monkeypatch, rows)
    edges = resolver.resolve_wallet(WALLET, 40, 100)["edges"]
    assert {(e["src"], e["dst"], e["kind"]) for e in edges} == {
        (FRIEND, WALLET, "direct"),
        (GRANDPARENT, FRIEND, "parent"),
    }


def test_unavailable_chain_warns_instead_of_crashing(monkeypatch):
    rows = [transfer(SOLVER, WALLET, 500, 50, "0xtx")]
    fills = {"0xtx": [relay_request(FRIEND, WALLET, 500)]}
    build_world(monkeypatch, rows, {SOLVER: SOLVER_HUB}, fills, broken_chains={"arbitrum"})
    result = resolver.resolve_wallet(WALLET, 0, 100)
    assert [e["src"] for e in result["edges"]] == [FRIEND]
    assert any("arbitrum" in warning for warning in result["warnings"])


def test_bridging_to_yourself_traces_the_other_chain(monkeypatch):
    rows = [transfer(SOLVER, WALLET, 500, 50, "0xtx"),
            transfer(FRIEND, WALLET, 500, 30, "0xarb", chain="arbitrum")]
    fills = {"0xtx": [relay_request(WALLET, WALLET, 500)]}
    build_world(monkeypatch, rows, {SOLVER: SOLVER_HUB}, fills)
    edges = resolver.resolve_wallet(WALLET, 0, 100)["edges"]
    assert [(e["src"], e["dst"], e["chain"]) for e in edges] == [(FRIEND, WALLET, "arbitrum")]
