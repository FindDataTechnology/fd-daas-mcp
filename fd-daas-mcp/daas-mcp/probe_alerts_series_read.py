#!/usr/bin/env python3
"""Probe: alerts_get_series_latest must execute in the deployed server.

Why this exists (2026-11-29): the tool's documented shape
(``source_table=scraw_<code>_daily``) raised ``ModuleNotFoundError: No module
named 'series_ref'`` on every call, because the consolidated loader pops the
group dir from sys.path *and* evicts the group modules. Every unit test passed
(the modules were imported with the path present), so nothing was red while the
primary price-read path was dead. This probe asks the deployed server, over
MCP, the same question a customer would.

Judged, not just executed:
  rows > 0                      -> the read actually returns data
  result has series_ref         -> the caliber reference rides along
  error text absent             -> no "Error calling tool" payload

Exit codes (four states):
  0 ok / 1 violation / 2 cannot_run (transport or protocol) / 3 not_configured

Usage:
    python3 probe_alerts_series_read.py --url http://127.0.0.1:8311/mcp
    python3 probe_alerts_series_read.py --url http://fd-daas-mcp:8311/mcp --json
"""
from __future__ import annotations

import argparse
import json
import sys
import urllib.error
import urllib.request

PROTOCOL_VERSION = "2024-11-05"


def _post(url: str, payload: dict, session: str | None = None) -> tuple[int, dict, str | None]:
    headers = {
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
    }
    if session:
        headers["mcp-session-id"] = session
    req = urllib.request.Request(
        url, data=json.dumps(payload).encode(), headers=headers, method="POST"
    )
    with urllib.request.urlopen(req, timeout=20) as response:
        body = response.read().decode("utf-8", "replace")
        return response.status, _parse_sse(body), response.headers.get("mcp-session-id")


def _parse_sse(body: str) -> dict:
    for line in body.splitlines():
        if line.startswith("data:"):
            try:
                return json.loads(line[5:].strip())
            except ValueError:
                continue
    try:
        return json.loads(body)
    except ValueError:
        return {}


def run(url: str, table: str, date_col: str, value_col: str) -> dict:
    _, init, session = _post(
        url,
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": {"name": "series-read-probe", "version": "1"},
            },
        },
    )
    if not session:
        return {"state": "cannot_run", "reason": "no mcp-session-id from initialize"}
    _post(
        url,
        {"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}},
        session,
    )
    _, reply, _ = _post(
        url,
        {
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "alerts_get_series_latest",
                "arguments": {
                    "source_table": table,
                    "date_column": date_col,
                    "value_column": value_col,
                    "limit": 2,
                },
            },
        },
        session,
    )
    result = (reply or {}).get("result") or {}
    content = result.get("content") or []
    text = content[0].get("text") if content and isinstance(content[0], dict) else ""
    if result.get("isError") or "Error calling tool" in str(text):
        return {"state": "violation", "reason": "tool returned an error", "detail": str(text)[:400]}
    try:
        payload = json.loads(text) if text else {}
    except ValueError:
        return {"state": "violation", "reason": "tool result was not JSON", "detail": str(text)[:400]}
    rows = payload.get("rows") or []
    if not rows:
        return {"state": "violation", "reason": "no rows returned", "payload_keys": list(payload)}
    if not payload.get("series_ref"):
        return {
            "state": "violation",
            "reason": "rows returned without series_ref",
            "withheld": payload.get("series_ref_withheld"),
        }
    return {
        "state": "ok",
        "rows": len(rows),
        "as_of_max": payload["series_ref"].get("as_of_max"),
    }


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--url", required=True, help="MCP endpoint, e.g. http://fd-daas-mcp:8311/mcp")
    ap.add_argument("--table", default="scraw_600519_daily")
    ap.add_argument("--date-column", default="date")
    ap.add_argument("--value-column", default="Close")
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args()
    try:
        verdict = run(args.url, args.table, args.date_column, args.value_column)
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        verdict = {"state": "cannot_run", "reason": f"{type(exc).__name__}: {exc}"}
    print(json.dumps(verdict, ensure_ascii=False) if args.json else verdict)
    return {"ok": 0, "violation": 1, "cannot_run": 2}.get(verdict["state"], 2)


if __name__ == "__main__":
    raise SystemExit(main())
