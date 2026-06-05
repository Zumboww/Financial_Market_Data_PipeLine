#!/usr/bin/env python3
"""
Nerkh ALL Price Fetcher (JSON Saver)
===================================

- Fetches ALL categories (gold, currency, crypto) using the Nerkh "ALL" endpoint
- Saves the *entire response document* to a JSON file in the current directory

Env (.env):
  API_URL=... (e.g. https://nerkh.io/v1/prices/json/all)
  API_KEY=...

Run:
  python3 fetch_all.py
  python3 fetch_all.py --debug
  python3 fetch_all.py --out nerkh_all.json
  python3 fetch_all.py --also-latest
"""

from __future__ import annotations

import argparse
import json
import os
import time
from datetime import datetime, timezone
from typing import Any, Dict

import requests
from dotenv import load_dotenv


def _require_env(name: str) -> str:
    val = os.getenv(name, "").strip()
    if not val:
        raise ValueError(f"{name} is not set. Put it in .env ({name}=...)")
    return val


class NerkhAllFetcher:
    def __init__(self, api_url: str, api_key: str, *, timeout: int = 30, debug: bool = False):
        self.api_url = api_url
        self.debug = debug
        self.timeout = timeout

        self.session = requests.Session()
        self.session.headers.update(
            {
                "Accept": "application/json",
                "Authorization": f"Bearer {api_key}",
            }
        )

        # optional connection pooling
        adapter = requests.adapters.HTTPAdapter(pool_connections=10, pool_maxsize=20, max_retries=2)
        self.session.mount("https://", adapter)
        self.session.mount("http://", adapter)

    def fetch_all(self) -> Dict[str, Any]:
        resp = self.session.get(self.api_url, timeout=self.timeout)

        if self.debug:
            print("HTTP:", resp.status_code)
            print("BODY (first 2000 chars):")
            print(resp.text[:2000])

        resp.raise_for_status()

        try:
            data = resp.json()
        except json.JSONDecodeError:
            raise ValueError(f"API did not return JSON. First 300 chars:\n{resp.text[:300]}")

        # Basic sanity check (don’t enforce too hard, just helpful)
        if not isinstance(data, dict):
            raise ValueError(f"Unexpected JSON type: {type(data)} (expected dict/object)")
        if "data" not in data:
            raise KeyError(f"Response missing 'data'. Top-level keys: {list(data.keys())}")

        return data

    @staticmethod
    def save_full_document(doc: Dict[str, Any], *, filename: str) -> str:
        """
        Save the *entire* response doc to ./filename (pretty-printed JSON).
        Returns written path.
        """
        path = os.path.join(os.getcwd(), filename)
        with open(path, "w", encoding="utf-8") as f:
            json.dump(doc, f, ensure_ascii=False, indent=2)
        return path


def default_timestamped_name(prefix: str = "nerkh_all") -> str:
    # UTC timestamp for stable filenames across servers
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{prefix}_{ts}.json"


def main() -> int:
    load_dotenv()

    parser = argparse.ArgumentParser()
    parser.add_argument("--debug", action="store_true", help="Print HTTP status and partial body")
    parser.add_argument("--out", default="", help="Output filename (default: timestamped)")
    parser.add_argument(
        "--also-latest",
        action="store_true",
        help="Also write ./nerkh_all_latest.json (overwrites each run)",
    )
    args = parser.parse_args()

    api_url = _require_env("API_URL")   # set to /v1/prices/json/all
    api_key = _require_env("API_KEY")

    fetcher = NerkhAllFetcher(api_url, api_key, debug=args.debug)
    doc = fetcher.fetch_all()

    out_name = args.out.strip() or default_timestamped_name("nerkh_all")
    saved_path = fetcher.save_full_document(doc, filename=out_name)
    print(f"Saved full API document to: {saved_path}")

    if args.also_latest:
        latest_path = fetcher.save_full_document(doc, filename="nerkh_all_latest.json")
        print(f"Saved latest snapshot to: {latest_path}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
