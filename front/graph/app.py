"""Small web server for the 3D funding map.

WHY a server and not a static file: the page asks for fresh data every 10 s,
and only Python can read the DuckDB database.

Run:  python -m uvicorn front.graph.app:app --port 8000
Then open http://127.0.0.1:8000
"""

from pathlib import Path

import duckdb
import requests
from fastapi import FastAPI, HTTPException
from fastapi.staticfiles import StaticFiles

from common.markets import token_details
from front.graph.build import build_graph
from ingest.funding import store

STATIC_DIR = Path(__file__).parent / "static"

app = FastAPI(title="Polymarket funding map")


@app.get("/markets")
def markets() -> list[dict]:
    """Mapped market outcomes, with their question when Polymarket's API answers."""
    try:
        rows = store.market_summaries()
    except duckdb.IOException:
        raise HTTPException(503, "The database is busy, try again in a moment")

    try:
        details = token_details([row["token_id"] for row in rows])
    except requests.RequestException:  # Titles are a nice-to-have: show token IDs instead
        details = {}
    return [{**row,
             "title": details.get(row["token_id"], {}).get("title"),
             "outcome": details.get(row["token_id"], {}).get("outcome")} for row in rows]


@app.get("/graph")
def graph(token_id: str) -> dict:
    """Nodes and links of one market outcome."""
    try:
        wallets, edges = store.market_rows(token_id)
    except duckdb.IOException:
        raise HTTPException(503, "The database is busy, try again in a moment")
    if not wallets:
        raise HTTPException(404, "No wallets mapped for this market yet")
    return build_graph(wallets, edges)


app.mount("/", StaticFiles(directory=STATIC_DIR, html=True), name="static")
