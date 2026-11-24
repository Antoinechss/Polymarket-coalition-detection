"""Stablecoin transfers of one address, in and out.

WHY this exists: to know who funded a wallet, we must see the money that
arrived on it (and later, where it left). Alchemy's alchemy_getAssetTransfers
returns this directly, so we don't have to scan the chain ourselves.

WHY a cache: each call costs 120 compute units from a shared monthly quota.
Past transfers never change, so we keep them on disk and only ask for new blocks.

WHY limits: one busy service address can have millions of transfers. We stop
downloading it, and read only the part closest to the bet instead.

Run:  python -m ingest.funding.transfers 0xADDRESS [polygon|arbitrum] [--refresh]
"""

import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

from common.params import CHAIN_URLS, STABLECOINS
from common.rpc import rpc

CACHE_DIR = Path(__file__).parent / "state" / "transfers"
WINDOW_DIR = CACHE_DIR / "windows"
USAGE_PATH = Path(__file__).parent / "state" / "api_usage.json"
CACHE_MAX_AGE = 3600  # Seconds before we ask Alchemy for newer blocks
SAFETY_GAP = 5        # Stay behind the head to avoid reorged blocks (same as fills_producer)
PAGE_SIZE = hex(1000) # Alchemy's maximum page size
MAX_RETRIES = 5
MAX_HISTORY_PAGES = 10       # Above 10,000 transfers in one direction, stop the full download
MONTHLY_BUDGET = 3_000_000   # Funding graph's share: 10% of Alchemy's free 30M monthly units
COMPUTE_UNITS = {            # From Alchemy's compute unit cost table
    "alchemy_getAssetTransfers": 120,
    "eth_blockNumber": 10,
    "eth_getBlockByNumber": 20,
    "eth_getTransactionCount": 20,
    "eth_getTransactionReceipt": 20,
}

_block_of_hour = {}  # (chain, hour) → block, so we search each hour only once


class HistoryTooLarge(RuntimeError):
    """This address has too many transfers to download in full."""


class BudgetExceeded(RuntimeError):
    """The funding graph has used its Alchemy budget for this month."""


def units_spent() -> int:
    """Alchemy units the funding graph has used this month."""
    month = datetime.now(timezone.utc).strftime("%Y-%m")
    usage = json.loads(USAGE_PATH.read_text()) if USAGE_PATH.exists() else {}
    return usage.get(month, 0)


def _spend(method: str) -> None:
    """Counts a call's units, and refuses it once the monthly budget is used.

    WHY on disk: restarting the service must not reset what we already spent.
    """
    month = datetime.now(timezone.utc).strftime("%Y-%m")
    usage = json.loads(USAGE_PATH.read_text()) if USAGE_PATH.exists() else {}
    if usage.get(month, 0) >= MONTHLY_BUDGET:
        raise BudgetExceeded(f"Used the {MONTHLY_BUDGET:,} unit budget for {month}")

    usage[month] = usage.get(month, 0) + COMPUTE_UNITS[method]
    USAGE_PATH.parent.mkdir(parents=True, exist_ok=True)
    temporary = USAGE_PATH.with_suffix(".tmp")
    temporary.write_text(json.dumps(usage))
    temporary.replace(USAGE_PATH)


def chain_rpc(method: str, params: list, chain: str):
    """rpc() on the right chain, retrying rate limits (429) and network errors.

    WHY `from None`: network errors include the request URL, and our Alchemy
    key is part of that URL, so the original error must never reach the logs.
    """
    for attempt in range(MAX_RETRIES):
        _spend(method)  # Outside the `try`: running out of budget must not be retried
        try:
            return rpc(method, params, url=CHAIN_URLS[chain], timeout=30)
        except requests.RequestException:
            if attempt == MAX_RETRIES - 1:
                raise RuntimeError(f"{chain} RPC unreachable after {MAX_RETRIES} tries") from None
        except RuntimeError as e:
            error = e.args[0]
            is_rate_limit = isinstance(error, dict) and error.get("code") == 429
            if not is_rate_limit or attempt == MAX_RETRIES - 1:
                raise
        time.sleep(2 ** attempt)


def _clean(raw: dict, chain: str) -> dict:
    """Keeps the fields we use, in simple types.

    WHY rawContract: it holds the exact integer amount, while `value` can be
    null when Alchemy doesn't know the token's decimals.
    """
    contract = raw["rawContract"]
    amount_hex = contract["value"]
    amount = int(amount_hex, 16) if amount_hex not in (None, "0x") else 0
    decimals = int(contract["decimal"], 16)
    timestamp = raw["metadata"]["blockTimestamp"].replace("Z", "+00:00")

    return {
        "id": raw["uniqueId"],  # One per transfer: a single tx can contain several
        "chain": chain,
        "tx_hash": raw["hash"],
        "block": int(raw["blockNum"], 16),
        "ts": int(datetime.fromisoformat(timestamp).timestamp()),
        "token": raw["asset"],
        "token_address": contract["address"].lower(),
        "src": raw["from"].lower(),
        "dst": raw["to"].lower(),
        "amount": amount / 10 ** decimals,
    }


def _query(chain: str, address: str, direction: str, from_block: int, to_block: int, order: str) -> dict:
    """WHY two directions: Alchemy treats from AND to as a filter on the same
    transfer, so "in" and "out" must be requested separately.
    """
    return {
        "fromBlock": hex(from_block),
        "toBlock": hex(to_block),
        direction: address,
        "category": ["erc20"],
        "contractAddresses": STABLECOINS[chain],
        "withMetadata": True,
        "excludeZeroValue": False,  # Keep zero transfers: hubs.py will identify them as poisoning
        "order": order,
        "maxCount": PAGE_SIZE,
    }


def _fetch(chain: str, address: str, direction: str, from_block: int, to_block: int) -> list[dict]:
    """All transfers for one direction ("fromAddress" or "toAddress"), up to the page limit."""
    query = _query(chain, address, direction, from_block, to_block, "asc")

    rows = []
    for _ in range(MAX_HISTORY_PAGES):
        result = chain_rpc("alchemy_getAssetTransfers", [query], chain)
        rows += [_clean(t, chain) for t in result["transfers"]]
        page_key = result.get("pageKey")
        if not page_key:
            return rows
        query["pageKey"] = page_key
    raise HistoryTooLarge(f"{address} has over {MAX_HISTORY_PAGES} pages of transfers on {chain}")


def _load_cache(path: Path) -> dict:
    if path.exists():
        return json.loads(path.read_text())
    return {"to_block": -1, "fetched_at": 0, "transfers": []}


def _save_cache(path: Path, cache: dict) -> None:
    """WHY the temporary file: if we crash mid-write, the old cache stays valid."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(cache))
    temporary.replace(path)


def _with_direction(rows: list[dict], address: str) -> list[dict]:
    """Marks each transfer as in, out or self from this address's point of view."""
    marked = []
    for row in rows:
        if row["src"] == address and row["dst"] == address:
            direction = "self"
        elif row["dst"] == address:
            direction = "in"
        else:
            direction = "out"
        marked.append({**row, "direction": direction})
    return marked


def get_transfers(address: str, chain: str = "polygon", refresh: bool = False) -> list[dict]:
    """Stablecoin history of `address`, oldest first, each row marked in/out/self.

    Raises HistoryTooLarge for very busy addresses. We remember that answer, so
    we pay to discover it only once.
    """
    address = address.lower()
    path = CACHE_DIR / f"{chain}_{address}.json"
    cache = _load_cache(path)
    if cache.get("too_large"):
        raise HistoryTooLarge(f"{address} has over {MAX_HISTORY_PAGES} pages of transfers on {chain}")

    if refresh or time.time() - cache["fetched_at"] > CACHE_MAX_AGE:
        head = int(chain_rpc("eth_blockNumber", [], chain), 16) - SAFETY_GAP
        from_block = cache["to_block"] + 1

        if from_block <= head:
            try:
                new_rows = (_fetch(chain, address, "toAddress", from_block, head)
                            + _fetch(chain, address, "fromAddress", from_block, head))
            except HistoryTooLarge:
                _save_cache(path, {**cache, "too_large": True})
                raise
            # A transfer to oneself comes back in both directions: keep it once
            by_id = {row["id"]: row for row in cache["transfers"] + new_rows}
            cache["transfers"] = sorted(by_id.values(), key=lambda row: (row["block"], row["id"]))
            cache["to_block"] = head

        cache["fetched_at"] = time.time()
        _save_cache(path, cache)

    return _with_direction(cache["transfers"], address)


def _block_time(block: int, chain: str) -> int:
    return int(chain_rpc("eth_getBlockByNumber", [hex(block), False], chain)["timestamp"], 16)


def block_after(ts: int, chain: str) -> int:
    """A block from at most about an hour after `ts`.

    WHY not the exact block: the resolver filters by timestamp afterwards, and
    stopping within an hour saves several calls per search.
    """
    hour = ts // 3600 + 1
    if (chain, hour) in _block_of_hour:
        return _block_of_hour[(chain, hour)]

    target = hour * 3600
    low = 0
    high = int(chain_rpc("eth_blockNumber", [], chain), 16) - SAFETY_GAP
    high_time = _block_time(high, chain)
    if target >= high_time:  # Too recent to remember: the head keeps moving
        return high

    while high - low > 1 and high_time - target > 3600:
        middle = (low + high) // 2
        middle_time = _block_time(middle, chain)
        if middle_time < target:
            low = middle
        else:
            high, high_time = middle, middle_time

    _block_of_hour[(chain, hour)] = high
    return high


def get_window(address: str, chain: str, direction: str, from_ts: int = 0, to_ts: int | None = None) -> list[dict]:
    """One page of an oversized address: the 1,000 transfers closest to the bet.

    WHY the order differs: funding is the money received just BEFORE `to_ts`,
    so "in" reads newest first. A cash-out comes just AFTER `from_ts`, so "out"
    reads oldest first.
    """
    address = address.lower()
    end_key = to_ts // 3600 if to_ts is not None else "latest"
    path = WINDOW_DIR / f"{chain}_{address}_{direction}_{from_ts // 3600}_{end_key}.json"
    if path.exists():
        saved = json.loads(path.read_text())
        if to_ts is not None or time.time() - saved["fetched_at"] <= CACHE_MAX_AGE:
            return _with_direction(saved["transfers"], address)

    to_block = (block_after(to_ts, chain) if to_ts is not None
                else int(chain_rpc("eth_blockNumber", [], chain), 16) - SAFETY_GAP)
    # Two hours earlier, because block_after can land up to an hour after its target
    from_block = block_after(from_ts - 2 * 3600, chain) if from_ts else 0

    field, order = ("toAddress", "desc") if direction == "in" else ("fromAddress", "asc")
    query = _query(chain, address, field, from_block, to_block, order)
    result = chain_rpc("alchemy_getAssetTransfers", [query], chain)
    rows = [_clean(t, chain) for t in result["transfers"]]

    _save_cache(path, {"fetched_at": time.time(), "transfers": rows})
    return _with_direction(rows, address)


if __name__ == "__main__":
    args = [a for a in sys.argv[1:] if a != "--refresh"]
    if not args:
        sys.exit(__doc__)

    wallet = args[0]
    network = args[1] if len(args) > 1 else "polygon"
    history = get_transfers(wallet, network, refresh="--refresh" in sys.argv)

    inbound = [t for t in history if t["direction"] == "in"]
    outbound = [t for t in history if t["direction"] == "out"]
    print(f"{wallet} on {network}: {len(inbound)} in, {len(outbound)} out")

    print("\nFirst 5 inbound:")
    for t in inbound[:5]:
        when = datetime.fromtimestamp(t["ts"], timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        print(f"  {when}  {t['amount']:>14,.2f} {t['token']:<6} from {t['src']}")
