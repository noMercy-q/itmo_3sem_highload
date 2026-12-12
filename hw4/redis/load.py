#!/usr/bin/env python3
import argparse
import concurrent.futures
import json
import math
import time
import uuid
from pathlib import Path

from client import Redis
from limiter import rate_limit

SCRIPT = Path(__file__).with_name("rate_limit.lua").read_text()


def percentile(values, percent):
    ordered = sorted(values)
    return ordered[max(0, math.ceil(len(ordered) * percent) - 1)]


def parse_info(text):
    return dict(
        line.split(":", 1)
        for line in text.splitlines()
        if line and not line.startswith("#")
    )


def snapshot(client):
    config = client.command(
        "CONFIG", "GET", "appendonly", "appendfsync", "maxmemory", "maxmemory-policy"
    )
    values = dict(zip(config[::2], config[1::2]))

    for section, names in (
        ("memory", ("used_memory", "used_memory_human", "mem_not_counted_for_evict")),
        ("persistence", ("aof_enabled", "aof_last_write_status", "aof_current_size")),
        ("stats", ("evicted_keys", "expired_keys")),
    ):
        info = parse_info(client.command("INFO", section))
        values.update({name: info[name] for name in names})

    return values


def ttl_probe(client, sha, namespace):
    key = namespace + ":ttl-probe"
    first = rate_limit(client, sha, key, limit=2, window_seconds=2)
    second = rate_limit(client, sha, key, limit=2, window_seconds=2)
    denied = rate_limit(client, sha, key, limit=2, window_seconds=2)

    if first.error or second.error or denied.error:
        raise RuntimeError("TTL probe Redis error")
    if not first.allowed or not second.allowed or denied.allowed or denied.count != 3:
        raise RuntimeError("TTL probe limit semantics failed")

    time.sleep(0.15)
    fourth = rate_limit(client, sha, key, limit=2, window_seconds=2)
    if fourth.error or fourth.allowed or fourth.ttl_ms >= first.ttl_ms - 50:
        raise RuntimeError("TTL was incorrectly refreshed on subsequent requests")

    deadline = time.monotonic() + 4
    while client.command("EXISTS", key) and time.monotonic() < deadline:
        time.sleep(0.05)

    reset = rate_limit(client, sha, key, limit=2, window_seconds=2)
    if reset.error or not reset.allowed or reset.count != 1:
        raise RuntimeError("TTL probe window did not reset")

    return {
        "first_count": first.count,
        "denied_count": denied.count,
        "first_ttl_ms": first.ttl_ms,
        "later_ttl_ms": fourth.ttl_ms,
        "reset_count": reset.count,
        "reset_allowed": reset.allowed,
    }


def run_load(host, port, concurrency, users=100, requests_per_user=100, limit=20, window=60):
    namespace = "hw4:" + uuid.uuid4().hex
    with Redis(host, port) as admin:
        sha = admin.command("SCRIPT", "LOAD", SCRIPT)
        before = snapshot(admin)

        for name, expected in (
            ("appendonly", "yes"),
            ("appendfsync", "everysec"),
            ("maxmemory", "33554432"),
            ("maxmemory-policy", "noeviction"),
        ):
            if before[name] != expected:
                raise RuntimeError(f"unexpected Redis config {name}: {before[name]}")

        operations = users * requests_per_user

        def worker(worker_id):
            outcomes = []
            with Redis(host, port) as connection:
                for sequence in range(worker_id, operations, concurrency):
                    user = sequence % users
                    start = time.perf_counter_ns()
                    decision = rate_limit(
                        connection, sha, f"{namespace}:user:{user}", limit, window
                    )
                    latency = (time.perf_counter_ns() - start) / 1_000_000
                    outcomes.append((user, decision, latency))

            return outcomes

        start = time.perf_counter()
        with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as pool:
            outcomes = [
                item
                for batch in pool.map(worker, range(concurrency))
                for item in batch
            ]

        elapsed = time.perf_counter() - start
        errors = [decision.error for _, decision, _ in outcomes if decision.error]
        allowed = sum(decision.allowed for _, decision, _ in outcomes)
        denied = len(outcomes) - allowed - len(errors)
        counts = {user: [] for user in range(users)}

        for user, decision, _ in outcomes:
            if not decision.error:
                counts[user].append(decision.count)

        violations = []
        if elapsed >= window:
            violations.append("load exceeded fixed window; expired counters invalidate this experiment")

        for user, values in counts.items():
            if sorted(values) != list(range(1, requests_per_user + 1)):
                violations.append(f"user {user}: duplicate/reset/missing counter")
            if admin.command("PTTL", f"{namespace}:user:{user}") <= 0:
                violations.append(f"user {user}: key expired during load")

        after = snapshot(admin)
        if after["aof_enabled"] != "1" or after["aof_last_write_status"] != "ok":
            violations.append("AOF not healthy")
        if int(after["evicted_keys"]) != int(before["evicted_keys"]):
            violations.append("keys were evicted")

        expected_allowed = users * min(limit, requests_per_user)
        if allowed != expected_allowed or denied != operations - expected_allowed or errors:
            violations.append("unexpected allowed/denied/error totals")

        latencies = [latency for _, _, latency in outcomes]
        result = {
            "concurrency": concurrency,
            "namespace": namespace,
            "users": users,
            "requests_per_user": requests_per_user,
            "operations": len(outcomes),
            "limit": limit,
            "window_seconds": window,
            "allowed": allowed,
            "denied": denied,
            "errors": len(errors),
            "elapsed_seconds": round(elapsed, 6),
            "throughput_ops_s": round(len(outcomes) / elapsed, 2),
            "latency_ms": {
                "p50": round(percentile(latencies, .50), 4),
                "p95": round(percentile(latencies, .95), 4),
                "p99": round(percentile(latencies, .99), 4),
            },
            "redis_before": before,
            "redis_after": after,
            "error_examples": errors[:5],
            "violations": violations,
        }
        result["ttl_probe"] = ttl_probe(admin, sha, namespace)
        result["verified"] = not violations
        return result


def format_result(result):
    lines = [
        f"Redis fixed-window rate limiter | concurrency={result['concurrency']}",
        f"users={result['users']} requests/user={result['requests_per_user']} "
        f"limit={result['limit']}/{result['window_seconds']}s",
        f"operations={result['operations']} allowed={result['allowed']} "
        f"denied={result['denied']} errors={result['errors']}",
        f"elapsed={result['elapsed_seconds']:.6f}s "
        f"throughput={result['throughput_ops_s']:.2f} ops/s",
        "latency ms: " + " ".join(
            f"{key}={value:.4f}" for key, value in result["latency_ms"].items()
        ),
        "config: " + " ".join(
            f"{key}={result['redis_after'][key]}"
            for key in ("appendonly", "appendfsync", "maxmemory", "maxmemory-policy")
        ),
        "persistence/memory: " + " ".join(
            f"{key}={result['redis_after'][key]}"
            for key in (
                "aof_enabled", "aof_last_write_status", "used_memory_human", "evicted_keys"
            )
        ),
        "TTL probe: " + json.dumps(result["ttl_probe"], ensure_ascii=False),
        f"verified={result['verified']}",
    ]
    if result["violations"]:
        lines.append("violations: " + json.dumps(result["violations"]))

    return "\n".join(lines) + "\n"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="redis")
    parser.add_argument("--port", type=int, default=6379)
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--all", action="store_true")
    parser.add_argument("--output-dir", default="/reports/redis")
    args = parser.parse_args()

    if args.concurrency < 1:
        parser.error("concurrency must be positive")

    output = Path(args.output_dir)
    output.mkdir(parents=True, exist_ok=True)

    for concurrency in ((1, 8, 32) if args.all else (args.concurrency,)):
        result = run_load(args.host, args.port, concurrency)
        (output / f"load-{concurrency}.json").write_text(json.dumps(result, indent=2) + "\n")
        report = format_result(result)
        (output / f"load-{concurrency}.txt").write_text(report)
        print(report, flush=True)

        if not result["verified"]:
            raise SystemExit("Redis load invariants failed; inspect saved JSON")


if __name__ == "__main__":
    main()
