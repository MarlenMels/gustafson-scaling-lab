"""Deterministic Monte Carlo Feynman-Kac path integral (64 time slices)."""
import hashlib
import math
import random
from lab_common import ROOT, calibrate, canonical, parser, run_pool, seed, trials


def kernel(samples, worker_id):
    seed_hex = seed(worker_id)
    rng = random.Random(int(seed_hex, 16))
    total = 0.0
    total_sq = 0.0
    for _ in range(samples):
        x = 0.0
        action = 0.0
        for _ in range(64):
            x += (rng.random() + rng.random() + rng.random() - 1.5) * 0.25
            action += x * x / 64.0
        value = math.exp(-action)
        total += value
        total_sq += value * value
    return {"worker_id": worker_id, "samples": samples, "seed_sha256": seed_hex,
            "sum": total.hex(), "sum_sq": total_sq.hex()}


def reduce_results(values):
    n = sum(v["samples"] for v in values)
    total = math.fsum(float.fromhex(v["sum"]) for v in values)
    squares = math.fsum(float.fromhex(v["sum_sq"]) for v in values)
    mean = total / n
    return {"samples": n, "estimate": mean, "standard_error":
            math.sqrt(max(0.0, squares / n - mean * mean) / n),
            "worker_state_sha256": hashlib.sha256(canonical(values)).hexdigest()}


def run(size, p=1):
    return run_pool(kernel, [(size, w) for w in range(p)], reduce_results)


def main():
    args = parser(__doc__).parse_args()
    log = args.output or ROOT / ("smoke" if args.smoke else "logs") / "task1.jsonl"
    size, _ = calibrate(run, 5000, 195, log, "task1", args.smoke)
    trials("task1", args, run, size, 3, log)


if __name__ == "__main__":
    main()
