"""Full stablecoin transfer history of one address, in and out.

WHY this exists: to know who funded a wallet, we must see the money that
arrived on it (and later, where it left). Alchemy's alchemy_getAssetTransfers
returns this directly, so we don't have to scan the chain ourselves.

WHY a cache: each call costs 120 compute units from a shared monthly quota.
Past transfers never change, so we keep them on disk and only ask for new blocks.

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
CACHE_MAX_AGE = 3600  # Seconds before we ask Alchemy for newer blocks
SAFETY_GAP = 5        # Stay behind the head to avoid reorged blocks (same as fills_producer)
PAGE_SIZE = hex(1000) # Alchemy's maximum page size
MAX_RETRIES = 5


def chain_rpc(method: str, params: list, chain: str):
    """rpc() on the right chain, retrying rate limits (429) and network errors.

    WHY `from None`: network errors include the request URL, and our Alchemy
    key is part of that URL, so the original error must never reach the logs.
    """
    for attempt in range(MAX_RETRIES):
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


def _fetch(chain: str, address: str, direction: str, from_block: int, to_block: int) -> list[dict]:
    """All transfers for one direction ("fromAddress" or "toAddress"), following pages.

    WHY two directions: Alchemy treats from AND to as a filter on the same
    transfer, so "in" and "out" must be requested separately.
    """
    query = {
        "fromBlock": hex(from_block),
        "toBlock": hex(to_block),
        direction: address,
        "category": ["erc20"],
        "contractAddresses": STABLECOINS[chain],
        "withMetadata": True,
        "excludeZeroValue": False,  # Keep zero transfers: hubs.py will identify them as poisoning
        "order": "asc",
        "maxCount": PAGE_SIZE,
    }

    rows = []
    while True:
        result = chain_rpc("alchemy_getAssetTransfers", [query], chain)
        rows += [_clean(t, chain) for t in result["transfers"]]
        page_key = result.get("pageKey")
        if not page_key:
            return rows
        query["pageKey"] = page_key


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


def get_transfers(address: str, chain: str = "polygon", refresh: bool = False) -> list[dict]:
    """Stablecoin history of `address`, oldest first, each row marked in/out/self."""
    address = address.lower()
    path = CACHE_DIR / f"{chain}_{address}.json"
    cache = _load_cache(path)

    if refresh or time.time() - cache["fetched_at"] > CACHE_MAX_AGE:
        head = int(chain_rpc("eth_blockNumber", [], chain), 16) - SAFETY_GAP
        from_block = cache["to_block"] + 1

        if from_block <= head:
            new_rows = (_fetch(chain, address, "toAddress", from_block, head)
                        + _fetch(chain, address, "fromAddress", from_block, head))
            # A transfer to oneself comes back in both directions: keep it once
            by_id = {row["id"]: row for row in cache["transfers"] + new_rows}
            cache["transfers"] = sorted(by_id.values(), key=lambda row: (row["block"], row["id"]))
            cache["to_block"] = head

        cache["fetched_at"] = time.time()
        _save_cache(path, cache)

    rows = []
    for row in cache["transfers"]:
        if row["src"] == address and row["dst"] == address:
            direction = "self"
        elif row["dst"] == address:
            direction = "in"
        else:
            direction = "out"
        rows.append({**row, "direction": direction})
    return rows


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
