"""Asks Relay who really sent the money behind a bridge transfer.

WHY this exists: on-chain, a bridged deposit looks like it comes from
"Relay: Solver", which is infrastructure and not a person. Only Relay knows
the link between that delivery and the real sender on the origin chain.

WHY /published-requests: it is Relay's public view across all apps. Some
/requests/v3 filters only cover your own app's requests.

Run:  python -m ingest.funding.relay fill 0xTX_HASH
      python -m ingest.funding.relay deposit 0xTX_HASH
      python -m ingest.funding.relay user ADDRESS
"""

import hashlib
import json
import sys
import time
from pathlib import Path

import requests

from common.params import RELAY_API_KEY

URL = "https://api.relay.link/published-requests"
CACHE_DIR = Path(__file__).parent / "state" / "relay"
CACHE_MAX_AGE = 3600             # Seconds before re-asking about something that can still change
PAGE_SIZE = 100                  # Relay's maximum page size
MAX_PAGES = 20                   # At most 2,000 requests for one lookup
MIN_SECONDS_BETWEEN_CALLS = 0.35 # About 170 calls/min, under Relay's default 200/min
MAX_RETRIES = 5

CHAIN_NAMES = {1: "Ethereum", 137: "Polygon", 8453: "Base", 42161: "Arbitrum", 792703809: "Solana"}

_last_call = 0.0


def _normal(value: str | None) -> str | None:
    """Lowercases EVM values only.

    WHY: 0xABC and 0xabc are the same EVM address, but Solana addresses are
    case-sensitive, so lowercasing one would turn it into a different address.
    """
    if value and value.startswith("0x"):
        return value.lower()
    return value


def _wait_for_turn() -> None:
    """Spaces out our calls so we rarely hit Relay's rate limit at all."""
    global _last_call
    wait = MIN_SECONDS_BETWEEN_CALLS - (time.time() - _last_call)
    if wait > 0:
        time.sleep(wait)
    _last_call = time.time()


def _retry_delay(response: requests.Response, attempt: int) -> int:
    """Uses Relay's Retry-After if it sends one, else waits 1s, 2s, 4s..."""
    header = response.headers.get("Retry-After", "")
    return int(header) if header.isdigit() else 2 ** attempt


def _get(params: dict) -> dict:
    """One API call, retrying when Relay is rate limiting or temporarily failing."""
    if not RELAY_API_KEY:
        raise RuntimeError("RELAY_API_KEY is missing from .env")

    problem = None
    for attempt in range(MAX_RETRIES):
        _wait_for_turn()
        try:
            r = requests.get(URL, params=params, headers={"x-api-key": RELAY_API_KEY}, timeout=30)
        except (requests.Timeout, requests.ConnectionError):
            problem = "network error"
            time.sleep(2 ** attempt)
            continue

        if r.status_code == 404:  # Relay's way of saying "no request matches"
            return {"requests": []}
        if r.status_code == 429 or r.status_code >= 500:
            problem = f"HTTP {r.status_code}"
            time.sleep(_retry_delay(r, attempt))
            continue
        r.raise_for_status()
        return r.json()

    raise RuntimeError(f"Relay still failing after {MAX_RETRIES} tries ({problem})")


def _fetch_all(params: dict, page_size: int = PAGE_SIZE) -> list[dict]:
    """Follows Relay's `continuation` cursor until there are no more pages.

    WHY MAX_PAGES: an address with thousands of requests is a service, not a
    person, and reading all of it would block the pipeline for a long time.
    """
    query = {**params, "limit": page_size}
    by_id = {}

    for _ in range(MAX_PAGES):
        body = _get(query)
        seen_before = len(by_id)
        for request in body.get("requests", []):
            by_id[request["id"]] = request

        continuation = body.get("continuation")
        if not continuation or len(by_id) == seen_before:  # Second test: never loop forever
            return list(by_id.values())
        query["continuation"] = continuation

    print(f"Relay: stopped after {MAX_PAGES} pages for {params}, results are incomplete")
    return list(by_id.values())


def _lookup(field: str, value: str, final_once_found: bool) -> list[dict]:
    """Raw Relay requests for one filter, from the cache when possible.

    WHY final_once_found: a transaction's request never changes once Relay
    has published it, so we keep it forever. A wallet can make new requests,
    and a very recent transaction may not be published yet, so those expire.

    WHY a hash as filename: Solana addresses are case-sensitive but the macOS
    filesystem usually isn't, so two addresses could share one file otherwise.
    """
    name = hashlib.sha256(f"{field}={value}".encode()).hexdigest()
    path = CACHE_DIR / f"{name}.json"

    if path.exists():
        cached = json.loads(path.read_text())
        is_final = final_once_found and cached["requests"]
        if is_final or time.time() - cached["fetched_at"] < CACHE_MAX_AGE:
            return cached["requests"]

    rows = _fetch_all({field: value})

    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")  # If we crash mid-write, the old cache stays valid
    temporary.write_text(json.dumps({"fetched_at": time.time(), "requests": rows}))
    temporary.replace(path)
    return rows


def _token(side: dict | None) -> tuple[str | None, float | None]:
    """(symbol, amount) of one side of the route, or (None, None) if Relay has none."""
    if not side:
        return None, None
    return side["currency"]["symbol"], float(side["amountFormatted"])


def _clean(raw: dict) -> dict:
    """Keeps the fields we use.

    WHY `user` and not the transaction's sender: the sender is often a bundler
    or relayer that executes the transaction for someone else.
    """
    in_txs = raw["data"].get("inTxs") or []
    out_txs = raw["data"].get("outTxs") or []
    route = (raw["data"].get("route") or {}).get("actual") or {}
    origin = route.get("origin") or {}
    destination = route.get("destination") or {}

    token_in, amount_in = _token(origin.get("inputCurrency"))
    # Same-chain swaps have no destination side: Relay's docs say to fall back on origin
    token_out, amount_out = _token(destination.get("outputCurrency") or origin.get("outputCurrency"))

    return {
        "id": raw["id"],
        "status": raw["status"],
        "user": _normal(raw.get("user")),
        "sender": _normal(raw.get("sender")),
        "recipient": _normal(raw.get("recipient")),
        "origin_chain": in_txs[0]["chainId"] if in_txs else None,
        "destination_chain": out_txs[0]["chainId"] if out_txs else None,
        "deposit_txs": [_normal(t["txHash"]) for t in in_txs],
        "fill_txs": [_normal(t["txHash"]) for t in out_txs],
        "deposit_ts": in_txs[0]["timestamp"] if in_txs else None,
        "fill_ts": out_txs[0]["timestamp"] if out_txs else None,
        "token_in": token_in,
        "amount_in": amount_in,
        "token_out": token_out,
        "amount_out": amount_out,
    }


def by_fill_tx(tx_hash: str) -> list[dict]:
    """Requests delivered by this transaction (money ARRIVING on a wallet).

    Returns a list because one transaction can deliver several requests.
    """
    return [_clean(q) for q in _lookup("fillTxHash", _normal(tx_hash), final_once_found=True)]


def by_deposit_tx(tx_hash: str) -> list[dict]:
    """Requests paid by this transaction (money LEAVING a wallet: cash-outs)."""
    return [_clean(q) for q in _lookup("depositTxHash", _normal(tx_hash), final_once_found=True)]


def by_user(address: str) -> list[dict]:
    """All published requests sent by this address."""
    return [_clean(q) for q in _lookup("user", _normal(address), final_once_found=False)]


if __name__ == "__main__":
    lookups = {"fill": by_fill_tx, "deposit": by_deposit_tx, "user": by_user}
    if len(sys.argv) != 3 or sys.argv[1] not in lookups:
        sys.exit(__doc__)

    results = lookups[sys.argv[1]](sys.argv[2])
    print(f"{len(results)} Relay request(s)")
    for q in results:
        origin = CHAIN_NAMES.get(q["origin_chain"], q["origin_chain"])
        destination = CHAIN_NAMES.get(q["destination_chain"], q["destination_chain"])
        print(f"\n  status:   {q['status']}")
        print(f"  from:     {q['user']} ({origin})")
        print(f"  to:       {q['recipient']} ({destination})")
        print(f"  sent:     {q['amount_in']} {q['token_in']}")
        print(f"  received: {q['amount_out']} {q['token_out']}")
