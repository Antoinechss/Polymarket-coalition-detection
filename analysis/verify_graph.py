"""Checks the funding map against sources it was not built from.

1. Blockchain: each sampled link matches a successful transfer in the
   transaction receipt itself, not in Alchemy's transfer index we built it from.
2. Relay: each sampled bridge link is confirmed again by Relay, skipping our cache.
3. Page: the 3D page shows exactly what the database holds, recomputed in SQL.
4. Hand checks: facts verified by hand on Axiom appear on the map.

WHY a sample: checking every link would cost API quota for little extra
confidence. Pass a different seed to check other links.

Run:  python -m analysis.verify_graph [SEED]
"""

import random
import sys

from common.params import STABLECOINS
from front.graph.build import build_graph
from ingest.funding import relay, store
from ingest.funding.hubs import KNOWN_HUBS
from ingest.funding.resolver import AMOUNT_TOLERANCE, _chain_key
from ingest.funding.transfers import chain_rpc

SAMPLE_PER_KIND = 10
TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
DECIMALS = 6  # USDC, USDC.e and pUSD
RELAY_HUBS = {address for address, (category, _) in KNOWN_HUBS.items() if category == "relay"}

# Verified by hand on Polygonscan and Relay: (wallet, kind, start of the other address, end, amount)
HAND_CHECKED = [
    ("0x1d9af60c679cd0b577c3c4ccb4b1a4be4174426d", "relay_in", "0x5398df60", "e1e5", 30548.14),
    ("0x1d9af60c679cd0b577c3c4ccb4b1a4be4174426d", "relay_in", "0x5398df60", "e1e5", 19885.58),
    ("0x1d9af60c679cd0b577c3c4ccb4b1a4be4174426d", "relay_in", "FYeqw1FP", "yZCa", 6757.22),
    ("0x1d9af60c679cd0b577c3c4ccb4b1a4be4174426d", "relay_in", "FYeqw1FP", "yZCa", 13308.37),
    ("0x1d9af60c679cd0b577c3c4ccb4b1a4be4174426d", "relay_out", "0x906f29", "ca3a", 477428.00),
    ("0x1d9af60c679cd0b577c3c4ccb4b1a4be4174426d", "relay_out", "JBth", "xZPM", 3500.00),
    ("0x581f34349babaf03b2d3c8f5f60cf44ffbe19a3a", "relay_out", "ALZNfee1", "3fJh", 51083.10),
    ("0xf8b6702ec7cfa90cbd57924acd82a6c2e68085a1", "relay_in", "0x3069ffc4", "1a78", 6144.98),
    ("0xf8b6702ec7cfa90cbd57924acd82a6c2e68085a1", "relay_out", "H9BiFiEH", "Q9xx", 26744.54),
]


def close(a: float, b: float, tolerance: float) -> bool:
    return abs(a - b) <= tolerance * max(abs(b), 1.0)


def is_relayed(edge: dict) -> bool:
    return edge["via"].startswith("relay:") and edge["via"] != "relay:unresolved"


def receipt_transfers(tx_hash: str, chain: str) -> tuple[bool, list[tuple]]:
    """(succeeded, [(from, to, amount)]) for the stablecoin transfers in a receipt."""
    receipt = chain_rpc("eth_getTransactionReceipt", [tx_hash], chain)
    if not receipt:
        return False, []
    moves = []
    for log in receipt["logs"]:
        topics = log["topics"]
        if log["address"].lower() in STABLECOINS[chain] and len(topics) == 3 and topics[0] == TRANSFER_TOPIC:
            moves.append(("0x" + topics[1][-40:], "0x" + topics[2][-40:], int(log["data"], 16) / 10 ** DECIMALS))
    return receipt["status"] == "0x1", moves


def onchain_match(edge: dict, moves: list[tuple]) -> bool:
    """Is there a transfer in the receipt that this link describes?

    Through a bridge, one side on-chain is Relay, and the real person is on
    the other chain: that's what check 2 confirms.
    """
    for sender, receiver, amount in moves:
        if not close(amount, edge["amount_usd"], 1e-6):
            continue
        if edge["kind"] == "relay_out":
            if sender == edge["src"] and receiver in RELAY_HUBS:
                return True
        elif is_relayed(edge):
            if receiver == edge["dst"] and sender in RELAY_HUBS:
                return True
        elif sender == edge["src"] and receiver == edge["dst"]:
            return True
    return False


def sample_by_kind(edges: list[dict], rng: random.Random) -> list[dict]:
    picked = []
    for kind in ("direct", "relay_in", "relay_out", "parent"):
        of_kind = [e for e in edges if e["kind"] == kind]
        picked += rng.sample(of_kind, min(SAMPLE_PER_KIND, len(of_kind)))
    return picked


def check_blockchain(edges: list[dict], rng: random.Random) -> list[str]:
    problems = []
    sample = sample_by_kind(edges, rng)
    for edge in sample:
        try:
            succeeded, moves = receipt_transfers(edge["tx_hash"], edge["chain"])
        except RuntimeError:
            problems.append(f"could not read {edge['chain']} receipt {edge['tx_hash']}")
            continue
        if not succeeded:
            problems.append(f"{edge['tx_hash']}: transaction FAILED on-chain, but is on the map")
        elif not onchain_match(edge, moves):
            problems.append(f"{edge['tx_hash']}: no matching transfer for {edge['kind']} {edge['amount_usd']:,.2f}")
    print(f"1. Blockchain receipts: {len(sample) - len(problems)}/{len(sample)} sampled links confirmed")
    return problems


def check_relay(edges: list[dict], rng: random.Random) -> list[str]:
    relayed = [e for e in edges if is_relayed(e)]
    sample = rng.sample(relayed, min(2 * SAMPLE_PER_KIND, len(relayed)))
    problems = []
    for edge in sample:
        _, other_chain, request_id = edge["via"].split(":")
        field = "depositTxHash" if edge["kind"] == "relay_out" else "fillTxHash"
        fresh = [relay._clean(q) for q in relay._fetch_all({field: edge["tx_hash"]}) if q["id"] == request_id]
        if not fresh:
            problems.append(f"{request_id}: Relay no longer returns this request")
            continue
        q = fresh[0]
        if edge["kind"] == "relay_out":
            ok = (q["recipient"] == edge["dst"] and edge["src"] in (q["user"], q["sender"])
                  and _chain_key(q["destination_chain"]) == other_chain
                  and close(q["amount_in"], edge["amount_usd"], AMOUNT_TOLERANCE))
        else:
            ok = (q["user"] == edge["src"] and q["recipient"] == edge["dst"]
                  and _chain_key(q["origin_chain"]) == other_chain
                  and close(q["amount_out"], edge["amount_usd"], AMOUNT_TOLERANCE))
        if q["status"] != "success" or not ok:
            problems.append(f"{request_id}: Relay says {q['status']}, {q['user']} -> {q['recipient']}, "
                            f"{q['amount_in']} in / {q['amount_out']} out")
    print(f"2. Relay, asked again: {len(sample) - len(problems)}/{len(sample)} sampled bridge links confirmed")
    return problems


def check_page(tokens: list[str]) -> list[str]:
    problems = []
    for token in tokens:
        wallets, edges = store.market_rows(token)
        graph = build_graph(wallets, edges)
        node_ids = {n["id"] for n in graph["nodes"]}

        if {n["id"] for n in graph["nodes"] if n["role"] == "wallet"} != {w["wallet"] for w in wallets}:
            problems.append(f"{token[:10]}: wallets on the page differ from the database")
        if any(e["src"] not in node_ids or e["dst"] not in node_ids for e in edges):
            problems.append(f"{token[:10]}: a stored link has an address missing from the page")

        # Money, recomputed in SQL: a transfer seen in several traces counts once
        with store.connection(read_only=True) as con:
            expected = con.execute("""
                SELECT COALESCE(SUM(amount_usd * copies), 0) FROM (
                    SELECT src, dst, kind, tx_hash, amount_usd, MAX(n) AS copies FROM (
                        SELECT src, dst, kind, tx_hash, amount_usd, wallet, COUNT(*) AS n
                        FROM edges WHERE token_id = ? GROUP BY ALL)
                    GROUP BY src, dst, kind, tx_hash, amount_usd)
            """, [token]).fetchone()[0]
        shown = sum(link["amount_usd"] for link in graph["links"])
        if not close(shown, expected, 1e-9):
            problems.append(f"{token[:10]}: page shows ${shown:,.2f}, database holds ${expected:,.2f}")

        sql_shared = {src for t, src, _, _ in store.shared_funders(limit=100_000) if t == token and src not in KNOWN_HUBS}
        page_shared = {s["id"] for s in graph["shared"] if s["funds"] >= 2}
        if sql_shared != page_shared:
            problems.append(f"{token[:10]}: shared funders differ, SQL {len(sql_shared)} vs page {len(page_shared)}")
    print(f"3. Page vs database: {len(tokens)} market outcomes compared, {len(problems)} difference(s)")
    return problems


def check_hand_facts(edges: list[dict], traced: set[str]) -> list[str]:
    problems, checked = [], 0
    for wallet, kind, start, end, amount in HAND_CHECKED:
        if wallet not in traced:
            continue
        checked += 1
        other = "src" if kind == "relay_in" else "dst"
        found = any(e["wallet"] == wallet and e["kind"] == kind and e[other].startswith(start)
                    and e[other].endswith(end) and close(e["amount_usd"], amount, 0.001) for e in edges)
        if not found:
            problems.append(f"{wallet[:10]}: missing {kind} {start}…{end} ${amount:,.2f}")
    skipped = len(HAND_CHECKED) - checked
    print(f"4. Hand-checked facts: {checked - len(problems)}/{checked} found"
          + (f" ({skipped} skipped: wallet not traced yet)" if skipped else ""))
    return problems


if __name__ == "__main__":
    rng = random.Random(int(sys.argv[1]) if len(sys.argv) > 1 else 0)
    tokens = [m["token_id"] for m in store.market_summaries()]
    all_edges, traced = [], set()
    for token in tokens:
        wallets, edges = store.market_rows(token)
        all_edges += edges
        traced |= {w["wallet"] for w in wallets if w["resolved_at"] is not None}
    print(f"Checking {len(all_edges)} stored links from {len(traced)} traced wallets\n")

    problems = (check_blockchain(all_edges, rng) + check_relay(all_edges, rng)
                + check_page(tokens) + check_hand_facts(all_edges, traced))
    print("\nAll checks passed" if not problems else f"\n{len(problems)} problem(s):")
    for problem in problems:
        print(f"  - {problem}")
