#!/usr/bin/env python3
"""
LivenDB Python Client — Interactive Demo

Run against any LivenDB server:

    # Default (localhost:43121, no auth)
    python examples/demo.py

    # For authenticated loopback, set LIVEN_AUTH_KEY privately first.
    python examples/demo.py

    # Skip setup (reuse existing collection)
    python examples/demo.py --skip-setup
"""

import argparse
import json
import os
import uuid
from contextlib import closing
import sys

from liven_py import Filter, LivenClient, Pipeline

# ─── Helpers ───────────────────────────────────────────────────────────


def hr(title: str):
    print(f"\n{'─' * 58}")
    print(f"  {title}")
    print(f"{'─' * 58}")


def section(title: str):
    print(f"\n  ▸ {title}")


def result(label: str, data):
    text = json.dumps(data, indent=2, default=str)
    for line in text.split("\n"):
        print(f"    {line}")


def show(v):
    if v is None:
        return "—"
    if isinstance(v, (dict, list)):
        return json.dumps(v)
    return str(v)


# ─── Main ─────────────────────────────────────────────────────────────


def main():
    parser = argparse.ArgumentParser(description="LivenDB Python Client Demo")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=43121)
    parser.add_argument("--key", default=None)
    parser.add_argument("--skip-setup", action="store_true")
    args = parser.parse_args()

    addr = f"{args.host}:{args.port}"
    auth_key = os.environ.get("LIVEN_AUTH_KEY", args.key)

    print(f"""
╔══════════════════════════════════════════════════════╗
║           LivenDB Python Client Demo                 ║
╚══════════════════════════════════════════════════════╝""")
    print(
        f"\n  Target server: {args.host}:{args.port}{' (authenticated)' if auth_key else ''}\n"
    )

    try:
        client = LivenClient.connect(addr, auth_key=auth_key)
        print("  ✅ Connected to LivenDB\n")
    except Exception as e:
        print(f"  ❌ Connection failed: {e}")
        sys.exit(1)

    with client:
        COLLECTION = "demo_users"

        # ─── 1. CRUD ──────────────────────────────────────────────────────

        hr("1. CRUD Operations")

        if not args.skip_setup:
            client.drop_stream(COLLECTION)
            section("Insert records")
            client.insert(
                COLLECTION,
                "alice",
                {"name": "Alice", "email": "alice@example.com", "role": "admin", "age": 32},
            )
            client.insert(
                COLLECTION,
                "bob",
                {"name": "Bob", "email": "bob@example.com", "role": "editor", "age": 28},
            )
            client.insert(
                COLLECTION,
                "carol",
                {
                    "name": "Carol",
                    "email": "carol@example.com",
                    "role": "viewer",
                    "age": 45,
                },
            )
            client.insert(
                COLLECTION,
                "dave",
                {"name": "Dave", "email": "dave@example.com", "role": "editor", "age": 23},
            )
            client.insert(
                COLLECTION,
                "eve",
                {"name": "Eve", "email": "eve@example.com", "role": "admin", "age": 38},
            )
            result("Inserted 5 users", "✅ done")

        section("Get single record by key")
        user = client.get(COLLECTION, "alice")
        if user:
            print(f"    name:  {show(user[0].field('name'))}")
            print(f"    email: {show(user[0].field('email'))}")
            print(f"    role:  {show(user[0].field('role'))}")

        section("Upsert (insert or replace)")
        client.upsert(
            COLLECTION,
            "alice",
            {
                "name": "Alice Smith",
                "email": "alice@newdomain.com",
                "role": "admin",
                "age": 33,
            },
        )
        updated = client.get(COLLECTION, "alice")
        if updated:
            print(f"    name:  {show(updated[0].field('name'))}")
            print(f"    email: {show(updated[0].field('email'))}")

        section("Update (merge)")
        client.update(COLLECTION, "bob", {"age": 29})
        merged = client.get(COLLECTION, "bob")
        if merged:
            print(f"    name: {show(merged[0].field('name'))}")
            print(f"    age:  {show(merged[0].field('age'))}")

        # ─── 2. Batch ─────────────────────────────────────────────────────

        hr("2. Batch Operations")
        section("Insert and count demo_orders stream")
        result(
            "Note",
            "Pipeline/join queries require the demo server's DSL grammar — see TS client docs for examples",
        )

        # ─── 3. Pipeline ──────────────────────────────────────────────────

        hr("3. Pipeline Queries")

        section("Filter users by role")
        admins = client.filter(COLLECTION, Filter.field("role").eq("admin"))
        result(f"Found {len(admins)} admins", [r.key for r in admins])

        section("Count users")
        count_result = client.count(COLLECTION)
        result("Count result", [str(r) for r in count_result])

        section("Sort users by age (descending)")
        sorted_users = client.sort(COLLECTION, "age", descending=True)
        oldest = sorted_users[:3]
        result("Top 3 oldest", [f"{r.key}: {r.field('age')}" for r in oldest])

        # ─── 4. Metadata ──────────────────────────────────────────────────

        hr("4. Server Metadata")

        section("List streams")
        streams = client.streams()
        result("Active streams", [r.stream_name for r in streams])

        section("Server status")
        status = client.status()
        result("Status", status)

        # ─── 5. Raw DSL ──────────────────────────────────────────────────

        hr("5. Raw DSL")

        section("Execute arbitrary LIVEN DSL string")
        raw_result = client.query(f'from("{COLLECTION}") | count()')
        result("Raw DSL count", raw_result)

        hr("6. Filtered replay")
        stream = f"demo_live_{uuid.uuid4().hex}"
        try:
            [checkpoint] = client.insert(stream, "first", {"kind": "checkpoint"})
            client.insert(stream, "next", {"kind": "accepted"})
            pipeline = Pipeline.from_stream(stream).filter(Filter.field("kind").eq("accepted"))
            with LivenClient.connect(addr, auth_key=auth_key) as subscriber:
                with closing(subscriber.subscribe(pipeline, checkpoint.sequence_id, timeout=5)) as feed:
                    record = next(feed)
                    result("Replayed event", {"key": record.key, "sequence_id": record.sequence_id})
        finally:
            client.drop_stream(stream)

        # ─── Cleanup ─────────────────────────────────────────────────────

        if not args.skip_setup:
            hr("Cleanup")
            section("Drop demo stream")
            client.drop_stream(COLLECTION)
            result("Dropped", "✅ done")

    print(f"\n  ✅ Demo complete — connection closed.\n")


if __name__ == "__main__":
    main()
