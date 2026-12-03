# Gustafson weak-scaling laboratory

Individual practice, instructor Sufyan Mustafa. Four pure-standard-library Python
experiments, genuine local kernel telemetry, and chronological per-task Git commits.

## Run and verify

Python 3.13, macOS (Unix resource counters required). No pip packages are needed.
All process entry points are importable and explicitly use the `spawn` context.

```sh
python3 -u run_all.py --smoke
python3 -u run_all.py
python3 verify_gustafson.py | tee RESULTS.txt
```

Run the full suite only in a fresh checkout without submission logs. The driver
refuses to overwrite existing logs. Smoke data live in the ignored `smoke/`
directory, are marked explicitly, and cannot pass submission verification.
Calibration uses real computation, never sleeps. Full experiments are sequential.
Expect substantially more than 95 minutes including calibration and contention.
Keep the Mac awake, plugged in, and avoid other heavy workloads while measuring.

## Method

For tasks 1-3 each worker receives a fixed calibrated workload; total work grows
as p times the single-worker workload. Task 1 has 3 repeats per worker count;
Tasks 2 and 3 have 2. Task 4 runs each p under both IPC and SharedMemory (25 steps),
with N(p)=round(sqrt(p)*N1). Its exact interaction ratio N(p)*(N(p)-1)/(N1*(N1-1))
is logged separately because rounding and omitted self-interactions slightly alter
the ideal p ratio. W/W1 in the required ASCII table denotes the intended ratio p.

T_setup measures allocation/startup up to all workers reaching a start barrier.
T_parallel includes task dispatch, computation, waits and result transport.
T_reduce includes final aggregation/hash, worker shutdown and resource cleanup.
The three phases partition measured total wall time exactly. For every task:
alpha=(T_setup+T_reduce)/T_p, E_weak=T_1/T_p, S_scaled=p-alpha*(p-1).
T_1 is the first timed p=1 trial for that task/mode (not a calibration run).
These phases are an operational approximation to serial overhead: Python IPC
and coordinator work inside T_parallel are not separately classified as serial.
Consequently, S_scaled is a Gustafson estimate and is not independently measured
strong-scaling speedup. All repeat measurements remain visible in RESULTS.txt.

Task 1 uses deterministic pseudorandom Monte Carlo rather than a low-discrepancy
quasi-Monte Carlo sequence: the detailed task calls for a Monte Carlo path-integral
simulation. Each worker integrates a 64-slice random path with double-precision
accumulators and returns an estimated standard error. Seeds follow the assignment's
SHA-256 formula with the actual hostname, terminal login and logical worker index.

Task 2 performs exactly 40 full coprime-stride read/modify/write permutations of
private array('Q') buffers. Peak RSS is measured per worker, not inferred from array
size. The pure-Python loop also incurs interpreter/integer overhead; a slowdown
alone cannot prove DRAM bandwidth saturation. There are no hardware bandwidth
counters in this assignment. Interpret this as a memory-stressing Python kernel.

Task 3 generates candidate tuples with 128 chained SHA-256 operations per record,
filters them locally, and performs a single-process global merge-sort, deduplication
and adjacent collision cross-correlation. Collisions use a deliberately truncated
22-bit key, not a claim of breaking full SHA-256. No empirical trend is forced.

Task 4 uses identical force summation and particle order in both modes. IPC uses
Pool.map, serializing the full coordinate array every timestep. SharedMemory uses
two zero-copy buffers and Barrier(p), with disjoint worker writes. Every particle's
interactions remain in the same order, enabling exact output SHA-256 comparisons.

## This Mac / Apple Silicon

The execution host is an Apple M1 Pro, arm64, 10 physical/logical CPU cores
(8 performance and 2 efficiency), 32 GiB unified memory. Performance clusters
contain 4 cores sharing 12 MiB L2; the efficiency cluster shares 4 MiB L2.
There is no conventional Intel-style L3 reported by `hw.l3cachesize`; this does
not mean the chip lacks a system-level cache. Task 2 exceeds the performance
cluster L2 working set and stresses the unified-memory subsystem. The OS chooses
core placement; worker affinity is not forced, and hybrid-core scheduling, thermal
conditions and background tasks can affect timings. The run records native Python,
CPU topology, OS and resource units in run_manifest.json. macOS ru_maxrss is bytes
(Linux commonly reports KiB); raw values and normalized bytes are both retained.

References: https://docs.python.org/3.13/library/multiprocessing.html
and https://support.apple.com/en-us/111901 . Hardware/cache numbers are local sysctl
measurements, not inferred from the generic specifications.

## Submission

Required: four task scripts, verify_gustafson.py, four raw logs, RESULTS.txt and a
genuine Git history with at least six commits spanning at least 95 minutes. Helpers,
this README and the hardware manifest document reproducibility. The verifier excludes
calibration from the 5700-second threshold, rejects mixed smoke/full logs, checks
trial coverage, deterministic hashes, phase arithmetic, sequential execution and
immediate per-task commits. It checks internal consistency, not cryptographic proof
that arbitrary externally supplied measurements are genuine.

Submit the remote repository URL. No PDF, Word report or slides are required.
