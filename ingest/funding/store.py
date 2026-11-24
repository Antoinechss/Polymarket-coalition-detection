"""Local database of each market's wallets and their funding edges.

WHY DuckDB: it's a single local file that can answer the graph's SQL queries,
with no database server to run.

WHY short connections: while one process has the file open for writing, no
other process can open it. So we open, do one job, and close right away.

Run:  python -m ingest.funding.store
"""

import hashlib
import time
from collections import Counter
from contextlib import contextmanager
from pathlib import Path

import duckdb

DB_PATH = Path(__file__).parent / "state" / "funding.duckdb"
RESOLVE_TTL = 7 * 86400     # Trace a wallet again after 7 days, to catch new cash-outs
MIN_RETRACE_AGE = 6 * 3600  # A new bet triggers a new trace, at most once every 6h
LOCK_RETRIES = 50
LOCK_WAIT = 0.2         # Seconds between attempts when another process holds the file

SCHEMA = """
CREATE TABLE IF NOT EXISTS market_wallets (
    token_id VARCHAR,
    wallet VARCHAR,
    buy_usdc DOUBLE,
    avg_buy_price DOUBLE,
    first_buy_ts BIGINT,
    last_buy_ts BIGINT,
    market_rank INTEGER,
    resolved_at DOUBLE,
    resolved_last_buy_ts BIGINT,
    warnings VARCHAR,
    PRIMARY KEY (token_id, wallet)
);
CREATE TABLE IF NOT EXISTS edges (
    edge_id VARCHAR,
    token_id VARCHAR,
    wallet VARCHAR,
    src VARCHAR,
    dst VARCHAR,
    kind VARCHAR,
    chain VARCHAR,
    token VARCHAR,
    amount_usd DOUBLE,
    ts BIGINT,
    tx_hash VARCHAR,
    via VARCHAR
);
"""


@contextmanager
def connection(read_only: bool = False):
    """Opens the database briefly, waiting if another process is using it."""
    for attempt in range(LOCK_RETRIES):
        try:
            con = duckdb.connect(str(DB_PATH), read_only=read_only)
            break
        except duckdb.IOException:
            if attempt == LOCK_RETRIES - 1:
                raise
            time.sleep(LOCK_WAIT)
    try:
        yield con
    finally:
        con.close()


def init_db() -> None:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    with connection() as con:
        con.execute(SCHEMA)


def save_market_wallet(job: dict) -> None:
    """Updates a wallet's latest position and rank, keeping its resolution status."""
    with connection() as con:
        con.execute("""
            INSERT INTO market_wallets
                (token_id, wallet, buy_usdc, avg_buy_price, first_buy_ts, last_buy_ts, market_rank)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (token_id, wallet) DO UPDATE SET
                buy_usdc = EXCLUDED.buy_usdc,
                avg_buy_price = EXCLUDED.avg_buy_price,
                first_buy_ts = EXCLUDED.first_buy_ts,
                last_buy_ts = EXCLUDED.last_buy_ts,
                market_rank = EXCLUDED.market_rank
        """, [job["token_id"], job["wallet"], job["buy_usdc"], job["avg_buy_price"],
              job["first_buy_ts"], job["last_buy_ts"], job["rank"]])


def needs_resolving(token_id: str, wallet: str, last_buy_ts: int) -> bool:
    """True if this wallet was never traced for this market, or the answer may be outdated.

    WHY per market: the funding that counts depends on when the wallet bet in
    that market. Tracing it again for a second market is nearly free, because
    the API answers are already in the disk caches.
    """
    with connection() as con:
        row = con.execute("""
            SELECT resolved_at, resolved_last_buy_ts FROM market_wallets
            WHERE token_id = ? AND wallet = ?
        """, [token_id, wallet]).fetchone()

    if row is None or row[0] is None:
        return True
    resolved_at, resolved_last_buy = row
    age = time.time() - resolved_at
    return age >= RESOLVE_TTL or (last_buy_ts > resolved_last_buy and age >= MIN_RETRACE_AGE)


def with_edge_ids(token_id: str, wallet: str, edges: list[dict]) -> list[dict]:
    """Gives each edge a stable ID, so consumers can recognize a re-sent edge.

    WHY the counter: one transaction can contain two identical transfers, and
    they must stay two separate edges.
    """
    seen = Counter()
    result = []
    for edge in edges:
        base = "|".join(str(edge[f]) for f in ("src", "dst", "kind", "tx_hash", "amount_usd", "via"))
        seen[base] += 1
        text = f"{token_id}|{wallet}|{base}|{seen[base]}"
        result.append({**edge, "edge_id": hashlib.sha256(text.encode()).hexdigest()})
    return result


def save_resolution(token_id: str, wallet: str, last_buy_ts: int, edges: list[dict], warnings: list[str]) -> None:
    """Replaces this wallet's edges for this market, all at once.

    WHY a transaction: if something fails midway, the old edges stay intact
    and the wallet isn't wrongly marked as resolved.
    """
    rows = [[e["edge_id"], token_id, wallet, e["src"], e["dst"], e["kind"], e["chain"],
             e["token"], e["amount_usd"], e["ts"], e["tx_hash"], e["via"]] for e in edges]

    with connection() as con:
        con.execute("BEGIN TRANSACTION")
        try:
            con.execute("DELETE FROM edges WHERE token_id = ? AND wallet = ?", [token_id, wallet])
            if rows:
                con.executemany("INSERT INTO edges VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
            con.execute("""
                UPDATE market_wallets
                SET resolved_at = ?, resolved_last_buy_ts = ?, warnings = ?
                WHERE token_id = ? AND wallet = ?
            """, [time.time(), last_buy_ts, " | ".join(warnings), token_id, wallet])
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise


def shared_funders(limit: int = 10) -> list[tuple]:
    """Real funders of at least 2 wallets in one market: candidate coalitions."""
    with connection(read_only=True) as con:
        return con.execute("""
            SELECT token_id, src, COUNT(DISTINCT wallet) AS wallets, SUM(amount_usd) AS usd
            FROM edges
            WHERE kind IN ('direct', 'relay_in', 'parent')
              AND src <> wallet
              AND via NOT LIKE 'hub:%'
              AND via <> 'relay:unresolved'
            GROUP BY token_id, src
            HAVING COUNT(DISTINCT wallet) >= 2
            ORDER BY wallets DESC, usd DESC
            LIMIT ?
        """, [limit]).fetchall()


def _as_dicts(cursor) -> list[dict]:
    columns = [column[0] for column in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def market_summaries() -> list[dict]:
    """One row per mapped market outcome, for the graph's market list."""
    if not DB_PATH.exists():
        return []
    with connection(read_only=True) as con:
        return _as_dicts(con.execute("""
            SELECT token_id, COUNT(*) AS wallets, COUNT(resolved_at) AS traced, SUM(buy_usdc) AS buy_usdc
            FROM market_wallets
            GROUP BY token_id
            ORDER BY buy_usdc DESC
        """))


def market_rows(token_id: str) -> tuple[list[dict], list[dict]]:
    """A market's wallets and funding edges, as stored."""
    if not DB_PATH.exists():
        return [], []
    with connection(read_only=True) as con:
        wallets = _as_dicts(con.execute("SELECT * FROM market_wallets WHERE token_id = ?", [token_id]))
        edges = _as_dicts(con.execute("SELECT * FROM edges WHERE token_id = ?", [token_id]))
    return wallets, edges


if __name__ == "__main__":
    if not DB_PATH.exists():
        raise SystemExit("No funding database yet: start the resolver service first")

    with connection(read_only=True) as con:
        markets, wallets, resolved = con.execute("""
            SELECT COUNT(DISTINCT token_id), COUNT(*), COUNT(resolved_at) FROM market_wallets
        """).fetchone()
        edge_count = con.execute("SELECT COUNT(*) FROM edges").fetchone()[0]

    print(f"{markets} markets, {wallets} wallets picked, {resolved} traced, {edge_count} funding edges")

    candidates = shared_funders()
    print(f"\nFunders shared by 2+ wallets in a market: {len(candidates)}")
    for token_id, funder, count, usd in candidates:
        print(f"  {funder}  funds {count} wallets (${usd:,.0f})  token {token_id[:12]}…")
