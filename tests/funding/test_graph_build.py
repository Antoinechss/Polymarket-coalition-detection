"""Tests for turning stored edges into the 3D page's nodes and links.

Run:  python -m pytest tests/funding/test_graph_build.py -v
"""

from front.graph.build import build_graph

A = "0x" + "a" * 40
B = "0x" + "b" * 40
FUNDER = "0x" + "f" * 40
GRANDPARENT = "0x" + "9" * 40
SOLVER = "0xf70da97812cb96acdf810712aa562db8dfa3dbef"
SOLANA = "FYeqw1FPpDpAPkGjyGp463LtTuC7WJ5ALj4xd7i4yZCa"


def wallet(address, resolved=True, warnings=""):
    return {"wallet": address, "buy_usdc": 1000.0, "resolved_at": 1.0 if resolved else None,
            "warnings": warnings, "market_rank": 1}


def edge(src, dst, wallet_address, kind="direct", amount=100.0, tx="0xtx", via="direct", chain="polygon", number=1):
    return {"edge_id": f"{wallet_address}{tx}{number}", "wallet": wallet_address, "src": src, "dst": dst, "kind": kind,
            "amount_usd": amount, "ts": 50, "tx_hash": tx, "via": via, "chain": chain}


def by_id(graph):
    return {n["id"]: n for n in graph["nodes"]}


def test_transfers_between_the_same_addresses_become_one_link():
    edges = [edge(FUNDER, A, A, tx="0x1"), edge(FUNDER, A, A, tx="0x2", amount=50.0)]
    links = build_graph([wallet(A)], edges)["links"]
    assert [(l["amount_usd"], l["transfers"]) for l in links] == [(150.0, 2)]


def test_money_seen_in_two_traces_is_counted_once():
    shared_funding = [edge(GRANDPARENT, FUNDER, w, kind="parent", tx="0xgp", amount=900.0) for w in (A, B)]
    graph = build_graph([wallet(A), wallet(B)], shared_funding)
    assert [l["amount_usd"] for l in graph["links"]] == [900.0]


def test_two_identical_transfers_in_one_transaction_stay_two():
    edges = [edge(FUNDER, A, A, number=1), edge(FUNDER, A, A, number=2)]
    assert build_graph([wallet(A)], edges)["links"][0]["amount_usd"] == 200.0


def test_funder_of_two_wallets_is_shared_but_a_hub_is_not():
    edges = [edge(FUNDER, A, A), edge(FUNDER, B, B),
             edge(SOLVER, A, A, via="relay:unresolved"), edge(SOLVER, B, B, via="relay:unresolved")]
    graph = build_graph([wallet(A), wallet(B)], edges)
    nodes = by_id(graph)
    assert nodes[FUNDER]["shared"] and nodes[FUNDER]["funds"] == 2
    assert nodes[SOLVER]["role"] == "hub" and not nodes[SOLVER]["shared"]
    assert [s["id"] for s in graph["shared"]] == [FUNDER]


def test_same_cashout_address_for_two_wallets_is_shared():
    edges = [edge(A, FUNDER, A), edge(B, FUNDER, B)]
    node = by_id(build_graph([wallet(A), wallet(B)], edges))[FUNDER]
    assert node["shared"] and node["cashouts"] == 2 and node["funds"] == 0


def test_hub_gets_its_label_and_its_link_is_marked():
    edges = [edge(SOLVER, A, A, via="relay:unresolved")]
    graph = build_graph([wallet(A)], edges)
    assert by_id(graph)[SOLVER]["label"] == "Relay: Solver"
    assert graph["links"][0]["hub"] is True


def test_bridged_funder_is_on_its_own_chain_with_the_right_explorer():
    edges = [edge(SOLANA, A, A, kind="relay_in", via="relay:solana:0xreq")]
    funder = by_id(build_graph([wallet(A)], edges))[SOLANA]
    assert funder["chain"] == "solana"
    assert funder["url"] == f"https://solscan.io/account/{SOLANA}"


def test_cashout_through_relay_is_on_the_destination_chain():
    edges = [edge(A, FUNDER, A, kind="relay_out", via="relay:ethereum:0xreq")]
    graph = build_graph([wallet(A)], edges)
    assert by_id(graph)[FUNDER]["url"].startswith("https://etherscan.io/address/")
    assert graph["links"][0]["tx_url"].startswith("https://polygonscan.com/tx/")  # The transfer we saw


def test_untraced_and_partial_wallets_are_visible():
    graph = build_graph([wallet(A, resolved=False), wallet(B, warnings="0xb has a very large polygon history")], [])
    nodes = by_id(graph)
    assert nodes[A]["traced"] is False and nodes[B]["partial"] is True
    assert graph["stats"]["traced"] == 1 and graph["stats"]["partial"] == 1


def test_edge_saved_before_a_service_was_known_shows_it_as_a_service():
    exchange = "0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e"  # Was stored as a "direct" funder
    graph = build_graph([wallet(A), wallet(B)], [edge(exchange, A, A), edge(exchange, B, B)])
    assert by_id(graph)[exchange]["role"] == "hub"
    assert graph["shared"] == []


def groups_of(graph):
    return [sorted(g["wallets"]) for g in graph["groups"]]


def test_wallets_with_a_shared_funder_form_a_group():
    graph = build_graph([wallet(A), wallet(B)], [edge(FUNDER, A, A), edge(FUNDER, B, B, tx="0x2")])
    assert groups_of(graph) == [[A, B]]
    assert by_id(graph)[FUNDER]["group"] == min(A, B)


def test_common_funder_of_funders_links_wallets():
    p1, p2 = "0x" + "1" * 40, "0x" + "2" * 40
    edges = [edge(p1, A, A), edge(GRANDPARENT, p1, A, kind="parent", tx="0x2"),
             edge(p2, B, B, tx="0x3"), edge(GRANDPARENT, p2, B, kind="parent", tx="0x4")]
    assert groups_of(build_graph([wallet(A), wallet(B)], edges)) == [[A, B]]


def test_wallet_paying_another_wallet_links_them():
    assert groups_of(build_graph([wallet(A), wallet(B)], [edge(A, B, B)])) == [[A, B]]


def test_wallets_linked_only_through_a_service_are_not_a_group():
    edges = [edge(SOLVER, A, A, via="relay:unresolved"), edge(SOLVER, B, B, via="relay:unresolved", tx="0x2")]
    assert build_graph([wallet(A), wallet(B)], edges)["groups"] == []


def test_one_wallet_with_its_funders_is_not_a_group():
    assert build_graph([wallet(A)], [edge(FUNDER, A, A), edge(GRANDPARENT, FUNDER, A, kind="parent")])["groups"] == []


def test_nothing_is_flagged_until_the_detector_exists():
    graph = build_graph([wallet(A)], [edge(FUNDER, A, A)])
    assert not any(n["flagged"] for n in graph["nodes"])
