#!/usr/bin/env python3
"""Compare native scalar queries and 200 list pages on a local hev search server."""

import argparse
from collections import Counter
from http.client import HTTPConnection
import json
from math import ceil
from time import perf_counter
from urllib.parse import urlencode
from uuid import uuid4


def attributes(row_id):
    return {
        "score": None if row_id % 17 == 0 else (row_id * 97) % 997,
        "category": None if row_id % 19 == 0 else f"cat-{row_id % 31:02}",
        "even": row_id % 2 == 0,
    }


def top(rows, limit):
    return sorted(
        rows,
        key=lambda row: (row.get("score") is None, -(row.get("score") or 0), row["id"]),
    )[:limit]


def count(rows):
    return Counter((row.get("category"), row["even"]) for row in rows)


def percentiles(samples):
    ordered = sorted(samples)
    return {
        f"p{p}_ms": round(ordered[ceil(len(samples) * p / 100) - 1] * 1000, 3)
        for p in (50, 90, 99)
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=3000)
    parser.add_argument("--samples", type=int, default=20)
    args = parser.parse_args()
    if args.samples < 1:
        parser.error("--samples must be positive")

    connection = HTTPConnection("127.0.0.1", args.port, timeout=90)
    namespace = f"/ns/scalar-benchmark-{uuid4().hex}"

    def request(path, body=None, method=None):
        connection.request(
            method or ("GET" if body is None else "POST"),
            namespace + path,
            None if body is None else json.dumps(body),
            {"Content-Type": "application/json"},
        )
        response = connection.getresponse()
        data = response.read()
        if response.status >= 300:
            raise RuntimeError(f"{response.status} {data.decode()}")
        return json.loads(data) if data else None

    seed = [{"id": row_id, **attributes(row_id)} for row_id in range(100_000)]
    limit = 100
    predicate = "id >= 0"
    truth_top = [
        {"id": row["id"], "score": row["score"]} for row in top(seed, limit)
    ]
    truth_count = count(seed)

    def baseline():
        cursor = None
        rows = []
        pages = 0
        while True:
            params = {"limit": 500, "filter": predicate}
            if cursor is not None:
                params["cursor"] = cursor
            page = request(f"/list?{urlencode(params)}")
            pages += 1
            rows.extend({"id": row["id"], **row["attributes"]} for row in page["rows"])
            cursor = page["next_cursor"]
            if cursor is None:
                break
        assert pages == 200 and len({row["id"] for row in rows}) == 100_000
        return [
            {"id": row["id"], "score": row.get("score")} for row in top(rows, limit)
        ], count(rows)

    # Some list versions omit null attributes. Normalize them identically in the
    # baseline and seed oracle.
    def native_top():
        return request(
            "/scalar-query",
            {
                "operation": "order_by",
                "field": "score",
                "direction": "desc",
                "attributes": ["score"],
                "limit": limit,
                "filter": predicate,
            },
        )["rows"]

    def native_count():
        groups = request(
            "/scalar-query",
            {
                "operation": "grouped_count",
                "group_by": ["category", "even"],
                "filter": predicate,
            },
        )["rows"]
        result = Counter({
            (row["keys"]["category"], row["keys"]["even"]): row["count"]
            for row in groups
        })
        assert len(groups) == len(result)
        return result

    timings = {"list_both": [], "order_by": [], "grouped_count": []}
    cases = [
        ("list_both", baseline, (truth_top, truth_count)),
        ("order_by", native_top, truth_top),
        ("grouped_count", native_count, truth_count),
    ]
    try:
        for start in range(0, len(seed), 10_000):
            rows = [
                {"id": row["id"], "vector": [1, 0], "attributes": attributes(row["id"])}
                for row in seed[start:start + 10_000]
            ]
            request("/upsert", {"rows": rows})

        for sample in range(-1, args.samples):
            # Alternate execution order. Sample -1 warms every path.
            for name, run, expected in cases if sample % 2 == 0 else reversed(cases):
                started = perf_counter()
                result = run()
                elapsed = perf_counter() - started
                assert result == expected, (name, sample)
                if sample >= 0:
                    timings[name].append(elapsed)

        print(json.dumps({
            "rows": len(seed),
            "list_pages_per_sample": 200,
            "top_k": limit,
            "groups": len(truth_count),
            "samples": args.samples,
            "exact_equivalence": True,
            "timings": {name: percentiles(values) for name, values in timings.items()},
        }, indent=2))
    finally:
        try:
            request("", method="DELETE")
        finally:
            connection.close()


if __name__ == "__main__":
    main()
