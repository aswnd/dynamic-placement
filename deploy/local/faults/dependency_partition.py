#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import sys
import urllib.error
import urllib.request


NODES = ("node-eu-1", "node-eu-2", "node-us-1", "node-us-2", "node-ap-1", "node-ap-2")
DEPENDENCIES = ("etcd", "garage", "postgres-eu", "postgres-us", "postgres-ap")


def request(url: str, method: str = "GET", payload: dict | None = None) -> dict:
    body = None if payload is None else json.dumps(payload).encode()
    operation = urllib.request.Request(url, data=body, method=method)
    if body is not None:
        operation.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(operation, timeout=5) as response:
            return json.load(response)
    except (OSError, urllib.error.URLError) as error:
        raise RuntimeError(f"Toxiproxy API request failed: {error}") from error


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("down", "up", "status"))
    parser.add_argument("node", choices=NODES)
    parser.add_argument("dependency", choices=DEPENDENCIES)
    parser.add_argument("--api", default="http://127.0.0.1:8474", help="Toxiproxy API base URL")
    args = parser.parse_args()
    name = f"{args.node}__{args.dependency}"
    url = f"{args.api.rstrip('/')}/proxies/{name}"
    proxy = request(url)
    if args.action != "status":
        proxy["enabled"] = args.action == "up"
        proxy = request(url, "POST", proxy)
    print(json.dumps({
        "node": args.node,
        "dependency": args.dependency,
        "enabled": proxy["enabled"],
        "listen": proxy["listen"],
        "upstream": proxy["upstream"],
    }, sort_keys=True))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except RuntimeError as error:
        print(error, file=sys.stderr)
        raise SystemExit(2) from error
