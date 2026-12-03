"""Parallel cryptographic tuple extraction followed by serial global merge-sort."""
import hashlib
import heapq
import struct
from lab_common import ROOT, calibrate, parser, run_pool, seed, trials


def kernel(records, worker_id):
    salt = bytes.fromhex(seed(worker_id))
    candidates = []
    for i in range(records):
        value = salt + i.to_bytes(8, "little")
        for _ in range(128):
            value = hashlib.sha256(value).digest()
        if value[0] & 3 == 0:
            candidates.append((int.from_bytes(value[:3], "little") >> 2,
                               int.from_bytes(value[3:11], "little"), worker_id, i))
    return candidates


def reduce_results(values):
    # Sorting runs and merging them in the parent implements deterministic
    # single-process global merge-sort, without offloading aggregation.
    candidates = [item for part in values for item in part]
    chunks = [sorted(candidates[i:i + 65536]) for i in range(0, len(candidates), 65536)]
    digest = hashlib.sha256()
    previous = None
    previous_key = None
    previous_fingerprint = 0
    unique = collisions = 0
    correlation = 0
    for item in heapq.merge(*chunks):
        if item == previous:
            continue
        key, fingerprint, worker_id, index = item
        if key == previous_key:
            collisions += 1
            correlation = (correlation + (previous_fingerprint ^ fingerprint)) & ((1 << 64) - 1)
        digest.update(struct.pack("<QQQQ", key, fingerprint, worker_id, index))
        previous = item
        previous_key = key
        previous_fingerprint = fingerprint
        unique += 1
    return {"candidates": len(candidates), "unique": unique,
            "adjacent_collision_pairs": collisions, "cross_correlation": correlation,
            "merged_sha256": digest.hexdigest()}


def run(size, p=1):
    return run_pool(kernel, [(size, w) for w in range(p)], reduce_results)


def main():
    args = parser(__doc__).parse_args()
    log = args.output or ROOT / ("smoke" if args.smoke else "logs") / "task3.jsonl"
    size, _ = calibrate(run, 5000, 150, log, "task3", args.smoke)
    trials("task3", args, run, size, 2, log, {"hash_rounds": 128})


if __name__ == "__main__":
    main()
