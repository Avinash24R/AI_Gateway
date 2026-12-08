#!/usr/bin/env python3
"""Replays a realistic support-style workload against the gateway and reports
what it cost and what it saved, using the gateway's own /v1/usage endpoint.

Workload mix (seeded, so runs are comparable):
  * 35% exact repeats of common questions        -> exact cache
  * 20% paraphrases of common questions           -> semantic cache
  * 30% unique simple questions                   -> small model
  * 15% unique complex requests                   -> large model

A/B method for an honest comparison:
  1. Baseline: start the gateway with CACHE_ENABLED=false and
     SEMANTIC_CACHE_ENABLED=false, run with  --model <large-model>
  2. Optimized: start it with caches on, run with --model auto
Both runs print measured tokens, cost and latency; compare the two.

Standard library only:  python3 tools/benchmark.py --key $GATEWAY_API_KEY
"""
import argparse
import json
import random
import statistics
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

FAQS = [
    ("where is my order", "can you tell me where my order is right now"),
    ("how do i reset my password", "i forgot my password how can i reset it"),
    ("what are your opening hours", "what time are you open and what are your hours"),
    ("how do i request a refund", "i would like a refund how do i request one"),
    ("how can i change my shipping address", "i need to change the shipping address on my order"),
    ("do you ship internationally", "can you ship internationally to other countries"),
    ("how do i cancel my subscription", "i want to cancel my subscription how do i do that"),
    ("what payment methods do you accept", "which payment methods can i use to pay"),
    ("how long does delivery take", "how many days does delivery usually take"),
    ("how do i contact support", "what is the best way to contact your support team"),
]
SIMPLE = "what is the status of ticket {n}"
COMPLEX = ("analyze the trade-offs of migrating customer account number {n} to the new billing "
           "architecture step by step and compare the available options")


def build_workload(total, seed):
    rng = random.Random(seed)
    items = []
    for i in range(total):
        roll = rng.random()
        if roll < 0.35:
            items.append(rng.choice(FAQS)[0])
        elif roll < 0.55:
            items.append(rng.choice(FAQS)[1])
        elif roll < 0.85:
            items.append(SIMPLE.format(n=rng.randint(1000, 9999)))
        else:
            items.append(COMPLEX.format(n=rng.randint(1000, 9999)))
    return items


def call(base, key, model, prompt, max_tokens):
    body = json.dumps({
        "model": model,
        "max_tokens": max_tokens,
        "temperature": 0.2,
        "messages": [
            {"role": "system", "content": "You are a concise customer support assistant."},
            {"role": "user", "content": prompt},
        ],
    }).encode()
    request = urllib.request.Request(
        f"{base}/v1/chat/completions", data=body,
        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    started = time.perf_counter()
    try:
        with urllib.request.urlopen(request, timeout=120) as response:
            response.read()
            return response.status, time.perf_counter() - started, dict(response.headers)
    except urllib.error.HTTPError as err:
        return err.code, time.perf_counter() - started, dict(err.headers)


def percentile(values, pct):
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(len(ordered) * pct))] if ordered else 0.0


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="http://127.0.0.1:3421")
    parser.add_argument("--key", required=True)
    parser.add_argument("--model", default="auto", help="'auto' or an explicit model name")
    parser.add_argument("--requests", type=int, default=300)
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--max-tokens", type=int, default=128)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--json", action="store_true", help="print machine-readable output")
    args = parser.parse_args()

    workload = build_workload(args.requests, args.seed)
    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        results = list(pool.map(lambda p: call(args.base, args.key, args.model, p, args.max_tokens), workload))
    elapsed = time.perf_counter() - started

    ok = [r for r in results if r[0] == 200]
    errors = len(results) - len(ok)
    tally = {}
    for _, _, headers in ok:
        label = headers.get("x-gateway-cache", "?")
        tally[label] = tally.get(label, 0) + 1
    latencies = [r[1] * 1000 for r in ok]

    usage_request = urllib.request.Request(
        f"{args.base}/v1/usage?hours=1", headers={"Authorization": f"Bearer {args.key}"})
    with urllib.request.urlopen(usage_request, timeout=30) as response:
        usage = json.load(response)

    report = {
        "model_requested": args.model,
        "requests_sent": len(results),
        "errors": errors,
        "wall_seconds": round(elapsed, 1),
        "throughput_rps": round(len(ok) / elapsed, 1) if elapsed else 0,
        "served_by": tally,
        "latency_ms": {
            "p50": round(percentile(latencies, 0.50), 1),
            "p95": round(percentile(latencies, 0.95), 1),
            "p99": round(percentile(latencies, 0.99), 1),
            "mean": round(statistics.mean(latencies), 1) if latencies else 0,
        },
        "gateway_usage": usage["totals"],
        "by_model": usage["by_model"],
    }

    if args.json:
        print(json.dumps(report, indent=2))
        return

    totals = usage["totals"]
    print(f"\nrequests: {len(results)} sent, {errors} errors, {report['wall_seconds']}s "
          f"({report['throughput_rps']} req/s, concurrency {args.concurrency})")
    print(f"served by: {tally}")
    print("latency ms: "
          f"p50={report['latency_ms']['p50']} "
          f"p95={report['latency_ms']['p95']} "
          f"p99={report['latency_ms']['p99']} "
          f"mean={report['latency_ms']['mean']}")
    print(f"model calls: {totals['upstream_model_calls']} of {totals['requests_served']} requests "
          f"(cache hit rate {totals['cache_hit_rate']:.1%})")
    print(f"tokens: {totals['tokens_served_by_models']} generated by models, "
          f"{totals['tokens_avoided_by_cache']} avoided by cache")
    print(f"cost: ${totals['cost_usd']:.4f} vs ${totals['baseline_cost_usd']:.4f} always-{usage['baseline_model']} "
          f"-> saved ${totals['saved_usd']:.4f} ({totals['savings_pct']:.1f}%)")
    for row in usage["by_model"]:
        print(f"  {row['key']:<16} {row['requests']:>5} requests  {row['tokens']:>8} tokens  ${row['cost_usd']:.4f}")


if __name__ == "__main__":
    main()
