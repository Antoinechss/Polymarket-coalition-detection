"""Turns the stored funding edges of one market into nodes and links for the 3D page.

WHY merge links: one funder can send ten transfers. Drawing one line per pair
of addresses, with the total, keeps the picture readable.

WHY count each transfer once: when two wallets share a funder, both traces
contain the funder's own funding. Summing both would double the money.

WHY "shared" is a fact and not a verdict: it only says an address is linked to
2+ mapped wallets. Judging what is suspicious is the flag detector's job.

WHY linked groups: two wallets can be connected without sharing a direct
funder, for example through a common funder's funder. A group gathers every
wallet that money connects, so the coalition is visible as one unit.
"""

from collections import Counter, defaultdict
from urllib.parse import quote

from ingest.funding.hubs import KNOWN_HUBS

ADDRESS_PAGES = {
    "polygon": "https://polygonscan.com/address/",
    "arbitrum": "https://arbiscan.io/address/",
    "base": "https://basescan.org/address/",
    "ethereum": "https://etherscan.io/address/",
    "solana": "https://solscan.io/account/",
}
TX_PAGES = {
    "polygon": "https://polygonscan.com/tx/",
    "arbitrum": "https://arbiscan.io/tx/",
    "base": "https://basescan.org/tx/",
    "ethereum": "https://etherscan.io/tx/",
    "solana": "https://solscan.io/tx/",
}
FUNDING_KINDS = {"direct", "relay_in", "parent"}


def explorer_url(pages: dict, chain: str, value: str) -> str | None:
    """Block explorer page, or None for chains we have no explorer for."""
    base = pages.get(chain)
    return base + quote(value, safe="") if base else None


def _other_chain(via: str) -> str | None:
    """The bridge's other chain, from via = "relay:<chain>:<request id>"."""
    parts = via.split(":")
    return parts[1] if parts[0] == "relay" and len(parts) == 3 else None


def _is_cashout(edge: dict) -> bool:
    return edge["src"] == edge["wallet"]


def _hub_of(edge: dict) -> str | None:
    """The service address on this edge, if one side is a service.

    WHY check KNOWN_HUBS here too: edges saved before an address was added to
    the list would otherwise show it as a person until the wallet is re-traced.
    """
    for address in (edge["src"], edge["dst"]):
        if address in KNOWN_HUBS:
            return address
    if edge["via"].startswith("hub:") or edge["via"] == "relay:unresolved":
        return edge["dst"] if _is_cashout(edge) else edge["src"]
    return None


def _hub_label(edge: dict, address: str) -> str:
    if address in KNOWN_HUBS:
        return KNOWN_HUBS[address][1]
    if edge["via"].startswith("hub:"):
        return edge["via"][len("hub:"):]
    return "Relay (no matching request)"


def _linked_groups(nodes: dict, links: list[dict]) -> list[dict]:
    """Wallets connected by money, through people only (never through a service).

    WHY skip services: thousands of unrelated people use the same exchange, so
    going through one would merge everybody into a single fake group.

    Each group's key is its smallest wallet address, so it stays the same when
    new data arrives, even if its number in the list changes.
    """
    parent = {}

    def root(address: str) -> str:
        parent.setdefault(address, address)
        while parent[address] != address:
            parent[address] = parent[parent[address]]
            address = parent[address]
        return address

    for link in links:
        if not link["hub"]:
            parent[root(link["source"])] = root(link["target"])

    members = defaultdict(list)
    for address in parent:
        members[root(address)].append(address)

    groups = []
    for addresses in members.values():
        bettors = [a for a in addresses if nodes[a]["role"] == "wallet"]
        if len(bettors) < 2:
            continue
        key = min(bettors)
        for address in addresses:
            nodes[address]["group"] = key
        bettors.sort(key=lambda a: -nodes[a]["buy_usdc"])
        groups.append({"key": key, "wallets": bettors, "addresses": len(addresses),
                       "buy_usdc": sum(nodes[a]["buy_usdc"] for a in bettors)})

    groups.sort(key=lambda g: (-len(g["wallets"]), -g["buy_usdc"], g["key"]))
    for number, group in enumerate(groups, start=1):
        group["number"] = number
    return groups


def build_graph(wallets: list[dict], edges: list[dict]) -> dict:
    """Nodes, links, summary counts and the shared-address table for one market outcome."""
    nodes = {}

    def node(address: str, chain: str) -> dict:
        return nodes.setdefault(address, {"id": address, "role": "funder", "chain": chain, "label": None,
                                          "buy_usdc": 0.0, "traced": True, "partial": False, "group": None,
                                          "funds": set(), "cashouts": set(), "flagged": False})

    for wallet in wallets:
        n = node(wallet["wallet"], "polygon")  # Polymarket wallets live on Polygon
        n.update(role="wallet", buy_usdc=wallet["buy_usdc"], traced=wallet["resolved_at"] is not None,
                 partial="very large" in (wallet["warnings"] or ""), rank=wallet["market_rank"])

    links, counted, seen = {}, set(), Counter()
    for edge in sorted(edges, key=lambda e: (e["wallet"], e["edge_id"])):
        src, dst, wallet = edge["src"], edge["dst"], edge["wallet"]
        hub = _hub_of(edge)
        hub_edge = hub is not None
        other = _other_chain(edge["via"])
        node(src, other if other and edge["kind"] in ("relay_in", "parent") else edge["chain"])
        node(dst, other if other and edge["kind"] == "relay_out" else edge["chain"])

        if hub_edge:
            if nodes[hub]["role"] != "wallet":
                nodes[hub].update(role="hub", label=_hub_label(edge, hub))
        elif _is_cashout(edge):
            nodes[dst]["cashouts"].add(wallet)
        elif edge["kind"] in FUNDING_KINDS:
            nodes[src]["funds"].add(wallet)

        identity = (src, dst, edge["kind"], edge["tx_hash"], edge["amount_usd"])
        seen[(wallet, identity)] += 1
        if (identity, seen[(wallet, identity)]) in counted:
            continue
        counted.add((identity, seen[(wallet, identity)]))

        link = links.setdefault((src, dst, edge["kind"]), {
            "source": src, "target": dst, "kind": edge["kind"], "via": edge["via"], "hub": False,
            "amount_usd": 0.0, "transfers": 0, "first_ts": edge["ts"], "last_ts": edge["ts"],
            "largest_usd": -1.0, "tx_url": None,
        })
        link["amount_usd"] += edge["amount_usd"]
        link["transfers"] += 1
        link["first_ts"] = min(link["first_ts"], edge["ts"])
        link["last_ts"] = max(link["last_ts"], edge["ts"])
        link["hub"] = link["hub"] or hub_edge
        if edge["amount_usd"] > link["largest_usd"]:  # Click opens the largest transfer
            link["largest_usd"] = edge["amount_usd"]
            link["tx_url"] = explorer_url(TX_PAGES, edge["chain"], edge["tx_hash"])

    sent, received = Counter(), Counter()
    for link in links.values():
        sent[link["source"]] += link["amount_usd"]
        received[link["target"]] += link["amount_usd"]

    for n in nodes.values():
        n["funds"], n["cashouts"] = len(n["funds"]), len(n["cashouts"])
        n["shared"] = n["role"] != "hub" and max(n["funds"], n["cashouts"]) >= 2
        n["sent_usd"], n["received_usd"] = sent[n["id"]], received[n["id"]]
        n["url"] = explorer_url(ADDRESS_PAGES, n["chain"], n["id"])

    groups = _linked_groups(nodes, list(links.values()))
    for link in links.values():
        link["group"] = None if link["hub"] else nodes[link["source"]]["group"]

    shared = sorted((n for n in nodes.values() if n["shared"]),
                    key=lambda n: (-max(n["funds"], n["cashouts"]), -n["sent_usd"] - n["received_usd"], n["id"]))
    market = [n for n in nodes.values() if n["role"] == "wallet"]
    traced = [w for w in wallets if w["resolved_at"] is not None]
    return {
        "version": f"{len(traced)}:{len(edges)}:{max((w['resolved_at'] for w in traced), default=0)}",
        "nodes": list(nodes.values()),
        "links": [{key: value for key, value in link.items() if key != "largest_usd"} for link in links.values()],
        "stats": {
            "wallets": len(market),
            "traced": len(traced),
            "partial": sum(n["partial"] for n in market),
            "shared": len(shared),
            "groups": len(groups),
            "hubs": sum(n["role"] == "hub" for n in nodes.values()),
            "links": sum(not link["hub"] for link in links.values()),
        },
        "groups": groups,
        "shared": [{"id": n["id"], "role": n["role"], "funds": n["funds"], "cashouts": n["cashouts"],
                    "url": n["url"]} for n in shared],
    }
