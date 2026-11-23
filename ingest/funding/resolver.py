"""Follows the money back from a wallet to whoever really funded it.

WHY this exists: this is where the previous modules come together. For each
incoming transfer we decide what the sender really is, and we write the answer
as a simple "edge": this address sent this much money to that address.

Edge kinds:
  direct     a normal wallet paid the wallet, or the wallet paid it directly
  relay_in   a real sender funded the wallet through the Relay bridge
  relay_out  the wallet cashed out through Relay to this recipient
  parent     a funder of a funder (second hop)

The `via` field says how we know:
  direct                     plain on-chain transfer
  relay:<chain>:<request>    confirmed by Relay; <chain> is the other side of the bridge
  relay:unresolved           came through Relay, but Relay has no matching request
  hub:<label>                the other side is infrastructure, so the trail stops

Run:  python -m ingest.funding.resolver 0xWALLET [FIRST_BUY_TS LAST_BUY_TS]
"""

import sys
import time
from datetime import datetime, timezone

from common.params import STABLECOINS
from ingest.funding.hubs import KNOWN_HUBS, hub_info, ignore_reason
from ingest.funding.relay import by_deposit_tx, by_fill_tx
from ingest.funding.transfers import BudgetExceeded, HistoryTooLarge, get_transfers, get_window

MAX_HOPS = 2
MAX_FUNDERS_PER_PARENT = 5  # On hop 2, keep the largest funders to protect our API quota
MAX_EDGES_PER_WALLET = 20   # In each direction: enough to map a wallet, and a cap on hub checks
MAX_PARENTS = 5             # Funders we follow one step further, largest first
EXPLAINED_SHARE = 0.9       # Stop following funders once they cover 90% of the money
AMOUNT_TOLERANCE = 0.01     # A Relay request must match the on-chain amount within 1%

# Money from these is not funding: it's the wallet's own trades and payouts
SKIPPED_CATEGORIES = {"polymarket", "mint_burn"}

CHAIN_KEYS = {1: "ethereum", 137: "polygon", 8453: "base", 42161: "arbitrum", 792703809: "solana"}


def _chain_key(chain_id: int) -> str:
    return CHAIN_KEYS.get(chain_id, f"chain_{chain_id}")


def _edge(src: str, dst: str, kind: str, transfer: dict, via: str) -> dict:
    """One normalized link. `chain` and `tx_hash` always describe the on-chain transfer we saw."""
    return {
        "src": src,
        "dst": dst,
        "kind": kind,
        "chain": transfer["chain"],
        "token": transfer["token"],
        "amount_usd": transfer["amount"],  # Stablecoins, so 1 token is about $1
        "ts": transfer["ts"],
        "tx_hash": transfer["tx_hash"],
        "via": via,
    }


def _history(address: str, chain: str, warnings: list, direction: str,
             from_ts: int = 0, to_ts: int | None = None) -> list[dict]:
    """Transfers of an address, or [] if we can't read this chain.

    WHY warn instead of crash: one unavailable chain shouldn't lose everything
    we learned on the others, but the gap must stay visible.

    WHY BudgetExceeded goes through: the trace is incomplete and must be
    retried next month, not saved as if the wallet had no funders.
    """
    if chain not in STABLECOINS:  # Solana and others: the trail ends here for now
        return []
    try:
        try:
            return get_transfers(address, chain)
        except HistoryTooLarge:
            warnings.append(f"{address} has a very large {chain} history: "
                            f"read only the 1,000 '{direction}' transfers closest to the bet")
            return get_window(address, chain, direction, from_ts, to_ts)
    except BudgetExceeded:
        raise
    except RuntimeError:
        warnings.append(f"Could not read {chain} history of {address}")
        return []


def _hub(address: str, chain: str, warnings: list) -> dict | None:
    """hub_info(), without letting an unavailable chain stop the trace."""
    if address.lower() not in KNOWN_HUBS and chain not in STABLECOINS:
        return None
    try:
        return hub_info(address, chain)
    except BudgetExceeded:
        raise
    except RuntimeError:
        warnings.append(f"Could not check whether {address} is a hub on {chain}")
        return None


def _relay_requests(lookup, tx_hash: str, warnings: list) -> list[dict]:
    try:
        return lookup(tx_hash)
    except RuntimeError:
        warnings.append(f"Relay lookup failed for {tx_hash}")
        return []


def _closest(requests: list[dict], field: str, amount: float) -> dict | None:
    """The request whose amount matches this transfer.

    WHY: one transaction can carry several Relay requests, so a matching
    recipient alone isn't enough to know which request paid for this transfer.
    """
    if not requests:
        return None
    best = min(requests, key=lambda q: abs(q[field] - amount))
    return best if abs(best[field] - amount) <= amount * AMOUNT_TOLERANCE else None


def _find_delivery(transfer: dict, address: str, warnings: list) -> dict | None:
    """The successful Relay request that delivered this incoming transfer, if any."""
    requests = [q for q in _relay_requests(by_fill_tx, transfer["tx_hash"], warnings)
                if q["status"] == "success" and q["recipient"] == address and q["amount_out"] is not None]
    return _closest(requests, "amount_out", transfer["amount"])


def _find_cashout(transfer: dict, address: str, warnings: list) -> dict | None:
    """The successful Relay request paid by this outgoing transfer, if any."""
    requests = [q for q in _relay_requests(by_deposit_tx, transfer["tx_hash"], warnings)
                if q["status"] == "success" and address in (q["user"], q["sender"]) and q["amount_in"] is not None]
    return _closest(requests, "amount_in", transfer["amount"])


def _contacts(history: list[dict], address: str) -> set[str]:
    """Everyone this address transacted with, so we can spot addresses imitating them."""
    return {t["dst"] if t["src"] == address else t["src"] for t in history}


def _funders_of(address: str, chain: str, until_ts: int, hop: int, warnings: list) -> tuple[list, list]:
    """Classifies the money received by `address` up to `until_ts`.

    Returns (edges, parents). Parents are the real senders we may trace next.

    WHY `until_ts`: money received after the last bet can't have funded it.
    """
    history = _history(address, chain, warnings, "in", to_ts=until_ts)
    contacts = _contacts(history, address)
    inbound = [t for t in history
               if t["direction"] == "in" and t["ts"] <= until_ts and not ignore_reason(t, address, contacts)]

    inbound.sort(key=lambda t: t["amount"], reverse=True)  # If we must stop, we keep the largest
    max_edges = MAX_EDGES_PER_WALLET if hop == 1 else MAX_FUNDERS_PER_PARENT
    direct_kind = "direct" if hop == 1 else "parent"
    relay_kind = "relay_in" if hop == 1 else "parent"

    edges, parents = [], []
    for transfer in inbound:
        if len(edges) >= max_edges:
            if hop == 1:
                warnings.append(f"{address} has more funders than shown: kept the {max_edges} largest")
            break

        sender = transfer["src"]
        hub = _hub(sender, chain, warnings)
        if hub and hub["category"] in SKIPPED_CATEGORIES:
            continue

        if not hub:  # A normal wallet: a real funder we can trace further
            edges.append(_edge(sender, address, direct_kind, transfer, "direct"))
            parents.append((sender, chain, transfer["ts"], transfer["amount"]))
            continue

        request = _find_delivery(transfer, address, warnings)
        if request:
            origin = _chain_key(request["origin_chain"])
            if request["user"] != address:  # Someone bridging to themselves isn't a new funder
                via = f"relay:{origin}:{request['id']}"
                edges.append(_edge(request["user"], address, relay_kind, transfer, via))
            parents.append((request["user"], origin, request["deposit_ts"] or transfer["ts"], transfer["amount"]))
        elif hub["category"] == "relay":
            edges.append(_edge(sender, address, direct_kind, transfer, "relay:unresolved"))
        else:  # Kept visible so we can later measure funding that doesn't use Relay
            edges.append(_edge(sender, address, direct_kind, transfer, f"hub:{hub['label']}"))

    return edges, parents


def _cashouts_of(wallet: str, chain: str, first_buy_ts: int, warnings: list) -> list[dict]:
    """Where the wallet's money went after it started betting.

    WHY: two wallets cashing out to the same address is a strong sign that
    the same person controls both.
    """
    history = _history(wallet, chain, warnings, "out", from_ts=first_buy_ts)
    contacts = _contacts(history, wallet)
    outbound = [t for t in history
                if t["direction"] == "out" and t["ts"] >= first_buy_ts and not ignore_reason(t, wallet, contacts)]
    outbound.sort(key=lambda t: t["amount"], reverse=True)  # If we must stop, we keep the largest

    edges = []
    for transfer in outbound:
        if len(edges) >= MAX_EDGES_PER_WALLET:
            warnings.append(f"{wallet} has more cash-outs than shown: kept the {MAX_EDGES_PER_WALLET} largest")
            break

        receiver = transfer["dst"]
        hub = _hub(receiver, chain, warnings)
        if hub and hub["category"] in SKIPPED_CATEGORIES:
            continue  # Buying shares, not cashing out

        if not hub:
            edges.append(_edge(wallet, receiver, "direct", transfer, "direct"))
            continue

        request = _find_cashout(transfer, wallet, warnings)
        if request:
            if request["recipient"] != wallet:
                destination = _chain_key(request["destination_chain"])
                via = f"relay:{destination}:{request['id']}"
                edges.append(_edge(wallet, request["recipient"], "relay_out", transfer, via))
        elif hub["category"] == "relay":
            edges.append(_edge(wallet, receiver, "direct", transfer, "relay:unresolved"))
        else:
            edges.append(_edge(wallet, receiver, "direct", transfer, f"hub:{hub['label']}"))
    return edges


def _largest_funders(money: dict, warnings: list) -> list[tuple]:
    """Which funders to follow next: the biggest first, until most of the money is covered.

    WHY: a funder who sent 90% of the money is worth a trace. One who sent 1%
    costs the same API calls and tells us little.
    """
    total = sum(money.values())
    chosen, covered = [], 0.0
    for key, amount in sorted(money.items(), key=lambda item: (-item[1], item[0])):
        if len(chosen) == MAX_PARENTS or covered >= total * EXPLAINED_SHARE:
            break
        covered += amount
        address, chain = key
        if not _hub(address, chain, warnings):
            chosen.append(key)
    return chosen


def resolve_wallet(wallet: str, first_buy_ts: int = 0, last_buy_ts: int | None = None,
                   chain: str = "polygon", max_hops: int = MAX_HOPS) -> dict:
    """Funding edges of one wallet: who paid it, who paid them, and where it cashed out.

    WHY up to `last_buy_ts` and not just around the first bet: predictorxyz
    received new Relay deposits from a second funder a day after its first bet.
    """
    wallet = wallet.lower()
    if last_buy_ts is None:
        last_buy_ts = int(time.time())

    edges, warnings = [], []
    to_visit = {(wallet, chain): last_buy_ts}
    visited = set()

    for hop in range(1, max_hops + 1):
        next_visit, money = {}, {}
        for (address, on_chain), until_ts in to_visit.items():
            visited.add((address, on_chain))
            new_edges, parents = _funders_of(address, on_chain, until_ts, hop, warnings)
            edges += new_edges

            if hop == max_hops:  # These parents won't be traced, so don't pay to check them
                continue
            for parent, parent_chain, ts, amount in parents:
                key = (parent, parent_chain)
                if key not in visited:
                    next_visit[key] = max(ts, next_visit.get(key, 0))
                    money[key] = money.get(key, 0) + amount
        to_visit = {key: next_visit[key] for key in _largest_funders(money, warnings)}

    edges += _cashouts_of(wallet, chain, first_buy_ts, warnings)
    return {"wallet": wallet, "edges": edges, "warnings": list(dict.fromkeys(warnings))}


def _short(address: str) -> str:
    return f"{address[:8]}…{address[-4:]}"


if __name__ == "__main__":
    if len(sys.argv) not in (2, 4):
        sys.exit(__doc__)

    first, last = (int(sys.argv[2]), int(sys.argv[3])) if len(sys.argv) == 4 else (0, None)
    result = resolve_wallet(sys.argv[1], first, last)

    print(f"{result['wallet']}: {len(result['edges'])} funding edges\n")
    for e in sorted(result["edges"], key=lambda e: e["ts"]):
        when = datetime.fromtimestamp(e["ts"], timezone.utc).strftime("%Y-%m-%d %H:%M")
        how = ":".join(e["via"].split(":")[:2])
        print(f"{when}  {e['kind']:<9} {e['amount_usd']:>12,.2f}  {_short(e['src'])} -> {_short(e['dst'])}  {how}")

    if result["warnings"]:
        print(f"\n{len(result['warnings'])} warning(s):")
        for warning in result["warnings"]:
            print(f"  {warning}")
