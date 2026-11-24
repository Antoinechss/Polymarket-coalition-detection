"""Tells infrastructure apart from people, and ignores fake "dust" transfers.

WHY hubs matter: if two wallets both received money from a bridge or an
exchange, that says nothing about who controls them. Treating such an address
as a funder would link thousands of unrelated wallets into one fake coalition.

WHY dust matters: scammers send tiny transfers from addresses that look like
yours, hoping you copy the wrong one later. These are not real funding.

Run:  python -m ingest.funding.hubs check 0xADDRESS [polygon|arbitrum]
      python -m ingest.funding.hubs lookalike 0xADDRESS_A 0xADDRESS_B
"""

import json
import sys
import time
from pathlib import Path

from common.params import STABLECOINS
from ingest.funding.transfers import chain_rpc

REGISTRY_PATH = Path(__file__).parent / "state" / "hubs.json"

# Thresholds, calibrated on the Axiom market's real addresses
MAX_NONCE = 100_000        # A person doesn't send 100k transactions from one address
MAX_RECIPIENTS = 200       # Distinct recipients among an address's last 1,000 stablecoin transfers
RECHECK_AFTER = 7 * 86400  # A normal wallet can become a hub later, a hub stays one

MIN_AMOUNT = 1.0           # Below $1, a transfer is not meaningful funding
POISON_MAX_AMOUNT = 10.0   # A lookalike sending more than this is moving real money
LOOKALIKE_START = 3        # Characters compared after "0x"
LOOKALIKE_END = 4          # Characters compared at the end

# Addresses we know are infrastructure. Polymarket's come from its official
# contracts page, except those marked "legacy" which it no longer lists. The
# legacy CTF Exchange is listed in github.com/Polymarket/ctf-exchange.
_KNOWN = {
    "0xf70da97812cb96acdf810712aa562db8dfa3dbef": ("relay", "Relay: Solver"),
    "0x4cd00e387622c35bddb9b4c962c136462338bc31": ("relay", "Relay: Depository"),

    "0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E": ("polymarket", "Polymarket: CTF Exchange (legacy)"),
    "0xC5d563A36AE78145C45a50134d48A1215220f80a": ("polymarket", "Polymarket: Neg Risk Exchange (legacy)"),
    "0x3A3BD7bb9528E159577F7C2e685CC81A765002E2": ("polymarket", "Polymarket: Wrapped Collateral (legacy)"),
    "0xE111180000d2663C0091e4f400237545B87B996B": ("polymarket", "Polymarket: CTF Exchange"),
    "0xe2222d279d744050d28e00520010520000310F59": ("polymarket", "Polymarket: Neg Risk CTF Exchange"),
    "0xe3333700cA9d93003F00f0F71f8515005F6c00Aa": ("polymarket", "Polymarket: Exchange V3"),
    "0xd91E80cF2E7be2e162c6513ceD06f1dD0dA35296": ("polymarket", "Polymarket: Neg Risk Adapter"),
    "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045": ("polymarket", "Polymarket: Conditional Tokens"),
    "0x006F54F7f9A22e0000CC2AB60031000000ae9fEF": ("polymarket", "Polymarket: Position Manager"),
    "0x12121212006e4CD160D18e3f00711DA5c3372600": ("polymarket", "Polymarket: Router"),
    "0x1000008dD9001B968442c1000017eaE6E0dA00Ba": ("polymarket", "Polymarket: Binary Module"),
    "0x200000900045e3B6259600682756002200028933": ("polymarket", "Polymarket: Neg Risk Module"),
    "0x30000034706C7d8e12009DAB006Be20000c031A8": ("polymarket", "Polymarket: Combinatorial Module"),
    "0xa1200000d0002264C9a1698e001292D00E1b00af": ("polymarket", "Polymarket: Auto Redeemer"),
    "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB": ("polymarket", "Polymarket: pUSD"),
    "0x93070a847efEf7F70739046A929D47a521F5B8ee": ("polymarket", "Polymarket: Collateral Onramp"),
    "0x2957922Eb93258b93368531d39fAcCA3B4dC5854": ("polymarket", "Polymarket: Collateral Offramp"),
    "0xAdA100Db00Ca00073811820692005400218FcE1f": ("polymarket", "Polymarket: CTF Collateral Adapter"),
    "0xadA2005600Dec949baf300f4C6120000bDB6eAab": ("polymarket", "Polymarket: Neg Risk Collateral Adapter"),

    "0x9071c7c588740eA5fC0b1AeEF9a8EEf4b905b22e": ("relayer", "Polymarket: Safe relayer"),
    "0x4337084d9e255ff0702461cf8895ce9e3b5ff108": ("account_abstraction", "ERC-4337 EntryPoint"),
    "0x0000000000000000000000000000000000000000": ("mint_burn", "Token mint or burn"),
}
KNOWN_HUBS = {address.lower(): info for address, info in _KNOWN.items()}

_registry: dict | None = None


def _load_registry() -> dict:
    """Past measurements, so we pay for each address's check only once."""
    global _registry
    if _registry is None:
        _registry = json.loads(REGISTRY_PATH.read_text()) if REGISTRY_PATH.exists() else {}
    return _registry


def _save_registry() -> None:
    REGISTRY_PATH.parent.mkdir(parents=True, exist_ok=True)
    temporary = REGISTRY_PATH.with_suffix(".tmp")  # If we crash mid-write, the old file stays valid
    temporary.write_text(json.dumps(_registry))
    temporary.replace(REGISTRY_PATH)


def _measure(address: str, chain: str) -> dict:
    """Applies the two activity rules to an address we don't know.

    WHY only the last 1,000 transfers: one API call is enough to see that an
    address pays hundreds of different people, without reading its full history.
    """
    nonce = int(chain_rpc("eth_getTransactionCount", [address, "latest"], chain), 16)
    recipients = 0

    if nonce < MAX_NONCE:  # Already a hub otherwise: skip the more expensive call
        result = chain_rpc("alchemy_getAssetTransfers", [{
            "fromBlock": "0x0",
            "toBlock": "latest",
            "fromAddress": address,
            "category": ["erc20"],
            "contractAddresses": STABLECOINS[chain],
            "excludeZeroValue": True,
            "order": "desc",
            "maxCount": hex(1000),
        }], chain)
        recipients = len({t["to"] for t in result["transfers"]})

    label = None
    if nonce >= MAX_NONCE:
        label = f"Very active address ({nonce:,} transactions)"
    elif recipients >= MAX_RECIPIENTS:
        label = f"Distributor ({recipients} recipients in its last 1,000 transfers)"

    return {
        "is_hub": label is not None,
        "category": "detected" if label else None,
        "label": label,
        "nonce": nonce,
        "recipients": recipients,
        "checked_at": time.time(),
    }


def hub_info(address: str, chain: str = "polygon") -> dict | None:
    """Details if `address` is infrastructure, None if it looks like a normal wallet.

    WHY Solana returns None: these rules read EVM data. We can't measure a
    Solana address, so it stays a visible end node rather than being hidden.
    """
    if not address.startswith("0x"):
        return None

    address = address.lower()
    if address in KNOWN_HUBS:
        category, label = KNOWN_HUBS[address]
        return {"is_hub": True, "category": category, "label": label}

    registry = _load_registry()
    key = f"{chain}:{address}"
    entry = registry.get(key)
    expired = entry and not entry["is_hub"] and time.time() - entry["checked_at"] > RECHECK_AFTER

    if entry is None or expired:
        entry = _measure(address, chain)
        registry[key] = entry
        _save_registry()

    return entry if entry["is_hub"] else None


def is_lookalike(a: str, b: str) -> bool:
    """True if two different EVM addresses share their first and last characters.

    WHY: wallets usually display only the start and end of an address, which
    is exactly the part a poisoning scammer imitates.
    """
    if not (a.startswith("0x") and b.startswith("0x")):
        return False
    a, b = a.lower()[2:], b.lower()[2:]
    return (a != b
            and a[:LOOKALIKE_START] == b[:LOOKALIKE_START]
            and a[-LOOKALIKE_END:] == b[-LOOKALIKE_END:])


def ignore_reason(transfer: dict, wallet: str, known_addresses=()) -> str | None:
    """Why a transfer is not real funding ("poisoning" or "dust"), or None if it is.

    `known_addresses` are the wallet's other counterparties, because scammers
    imitate those too. A lookalike moving a large amount is kept on purpose:
    poisoning costs the scammer money, so it never involves large amounts.
    """
    wallet = wallet.lower()
    other = transfer["src"] if transfer["dst"] == wallet else transfer["dst"]

    if transfer["amount"] < POISON_MAX_AMOUNT:
        if is_lookalike(other, wallet) or any(is_lookalike(other, known) for known in known_addresses):
            return "poisoning"
    if transfer["amount"] < MIN_AMOUNT:
        return "dust"
    return None


if __name__ == "__main__":
    command = sys.argv[1] if len(sys.argv) > 1 else None

    if command == "check" and len(sys.argv) in (3, 4):
        network = sys.argv[3] if len(sys.argv) == 4 else "polygon"
        info = hub_info(sys.argv[2], network)
        print(f"HUB: {info['label']}" if info else "Not a hub: looks like a normal wallet")
    elif command == "lookalike" and len(sys.argv) == 4:
        print("Lookalike addresses" if is_lookalike(sys.argv[2], sys.argv[3]) else "Not lookalikes")
    else:
        sys.exit(__doc__)
