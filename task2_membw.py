"""Private 64-bit arrays, 40 full pseudo-random-stride read/modify/write sweeps."""
from array import array
import hashlib
import math
from lab_common import ROOT, calibrate, canonical, parser, run_pool, seed, trials

MASK = (1 << 64) - 1


def kernel(elements, worker_id):
    salt = int(seed(worker_id)[:16], 16)
    buf = array("Q", [salt]) * elements
    assert buf.itemsize == 8
    # A coprime stride guarantees exactly one visit to every array element.
    for sweep in range(40):
        stride = ((salt >> (sweep % 32)) % (elements - 1)) + 1
        while math.gcd(stride, elements) != 1:
            stride = stride % (elements - 1) + 1
        index = (salt + sweep * 104729) % elements
        for i in range(elements):
            value = buf[index]
            buf[index] = ((value ^ (i + sweep)) * 6364136223846793005 + 1) & MASK
            index += stride
            if index >= elements:
                index -= elements
    return {"worker_id": worker_id, "elements": elements, "bytes": len(buf) * 8,
            "sweeps": 40, "sha256": hashlib.sha256(buf).hexdigest()}


def reduce_results(values):
    return {"elements": sum(v["elements"] for v in values),
            "allocated_bytes": sum(v["bytes"] for v in values), "workers": values,
            "digest": hashlib.sha256(canonical(values)).hexdigest()}


def run(size, p=1):
    return run_pool(kernel, [(size, w) for w in range(p)], reduce_results)


def main():
    args = parser(__doc__).parse_args()
    log = args.output or ROOT / ("smoke" if args.smoke else "logs") / "task2.jsonl"
    size, _ = calibrate(run, 4096 if args.smoke else 2**21, 150, log,
                        "task2", args.smoke, minimum=1024 if args.smoke else 2**21)
    trials("task2", args, run, size, 2, log, {"sweeps": 40, "bytes_per_worker": size * 8})


if __name__ == "__main__":
    main()
