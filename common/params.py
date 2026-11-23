import os 
from dotenv import load_dotenv

load_dotenv()

ENDPOINT_URL = os.environ["ENDPOINT_URL"]
RELAY_API_KEY = os.environ.get("RELAY_API_KEY")  # Only the funding graph needs it

EXCHANGES = ["0xE111180000d2663C0091e4f400237545B87B996B", # CTF 
             "0xe2222d279d744050d28e00520010520000310F59", # Neg Risk 
             "0xe3333700cA9d93003F00f0F71f8515005F6c00Aa"  # V2
             ] 

EXCHANGES_LOWER = [a.lower() for a in EXCHANGES]

ORDER_FILLED_HASH = "0xd543adfd945773f1a62f74f0ee55a5e3b9b1a28262980ba90b1a89f2ea84d8ee"

# --- Funding graph: one Alchemy key works on every chain, only the host changes
CHAIN_URLS = {
    "polygon": ENDPOINT_URL,
    "arbitrum": ENDPOINT_URL.replace("polygon-mainnet", "arb-mainnet"),
    "base": ENDPOINT_URL.replace("polygon-mainnet", "base-mainnet"),
}

# Stablecoins people use to fund a Polymarket wallet, per chain (lowercase)
STABLECOINS = {
    "polygon": [
        "0x2791bca1f2de4661ed88a30c99a7a9449aa84174",  # USDC.e (collateral in Feb 2026)
        "0x3c499c542cef5e3811e1192ce70d8cc03d5c3359",  # native USDC
        "0xc011a7e12a19f7b1f670d46f03b03f3342e82dfb",  # pUSD
    ],
    "arbitrum": [
        "0xaf88d065e77c8cc2239327c5edb3a432268e5831",  # native USDC
    ],
    "base": [
        "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913",  # native USDC
    ],
}
