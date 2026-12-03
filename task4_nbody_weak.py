"""25-step all-pairs N-body: serialized Pool.map versus double-buffered SharedMemory."""
from array import array
import hashlib
import math
import multiprocessing as mp
from multiprocessing import shared_memory
import os
import random
import time
import lab_common as common
from lab_common import (ROOT, append, calibrate, make_record, parser, seed, usage,
                        usage_delta)

STEPS = 25


def initial_state(n):
    rng = random.Random(int(seed(0), 16))
    state = array("d")
    for _ in range(n):
        state.extend((rng.uniform(-1, 1), rng.uniform(-1, 1), rng.uniform(-1, 1),
                      0.0, 0.0, 0.0))
    return state


def advance(source, destination, start, stop, n, offset=0):
    """Identical summation order in both modes and for every worker count."""
    dt = 0.001
    for i in range(start, stop):
        base = i * 6
        x, y, z = source[base], source[base + 1], source[base + 2]
        ax = ay = az = 0.0
        for j in range(n):
            if i == j:
                continue
            other = j * 6
            dx = source[other] - x
            dy = source[other + 1] - y
            dz = source[other + 2] - z
            r2 = dx * dx + dy * dy + dz * dz + 0.0001
            inv = 1.0 / (r2 * math.sqrt(r2) * n)
            ax += dx * inv
            ay += dy * inv
            az += dz * inv
        vx = source[base + 3] + dt * ax
        vy = source[base + 4] + dt * ay
        vz = source[base + 5] + dt * az
        dest = base - offset
        destination[dest] = x + dt * vx
        destination[dest + 1] = y + dt * vy
        destination[dest + 2] = z + dt * vz
        destination[dest + 3] = vx
        destination[dest + 4] = vy
        destination[dest + 5] = vz


def pool_ready(_):
    common.GATE.wait(timeout=180)
    return os.getpid()


def ipc_step(args):
    source, first, last, n = args
    before = usage()
    start = time.perf_counter_ns()
    destination = array("d", [0.0]) * ((last - first) * 6)
    advance(source, destination, first, last, n, offset=first * 6)
    end = time.perf_counter_ns()
    after = usage()
    return destination, {"pid": os.getpid(), "start_ns": start, "end_ns": end,
                         "wall_ns": end - start, "resource_before": before,
                         "resource_after": after, "resource_delta": usage_delta(before, after)}


def state_summary(state, n):
    return {"particles": n, "steps": STEPS,
            "state_sha256": hashlib.sha256(state).hexdigest(),
            "state_bytes": len(state) * 8}


def run_ipc(size, p=1):
    n = int(round(math.sqrt(p) * size))
    context = mp.get_context("spawn")
    before = usage()
    utc_start = time.time_ns()
    start = time.perf_counter_ns()
    coords = initial_state(n)
    gate = context.Barrier(p + 1)
    pool = context.Pool(p, initializer=common.init_gate, initargs=(gate,))
    try:
        ready_tasks = [pool.apply_async(pool_ready, (i,)) for i in range(p)]
        gate.wait(timeout=180)
        ready = time.perf_counter_ns()
        worker_pids = [f.get() for f in ready_tasks]
        observations = []
        for _ in range(STEPS):
            chunks = pool.map(ipc_step, [(coords, n * w // p, n * (w + 1) // p, n)
                                         for w in range(p)], chunksize=1)
            coords = array("d")
            for values, stats in chunks:
                coords.extend(values)
                observations.append(stats)
        parallel_end = time.perf_counter_ns()
        state = state_summary(coords, n)
        pool.close()
        pool.join()
    except BaseException:
        pool.terminate()
        pool.join()
        raise
    end = time.perf_counter_ns()
    # Keep all 25 step measurements per worker, including kernel counters.
    workers = []
    for pid in worker_pids:
        steps = [v for v in observations if v["pid"] == pid]
        if not steps:
            raise RuntimeError("An IPC worker performed no timesteps")
        workers.append({"pid": pid, "start_ns": min(s["start_ns"] for s in steps),
                        "end_ns": max(s["end_ns"] for s in steps),
                        "wall_ns": sum(s["wall_ns"] for s in steps),
                        "resource_before": steps[0]["resource_before"],
                        "resource_after": steps[-1]["resource_after"],
                        "resource_delta": {k: sum(s["resource_delta"][k] for s in steps)
                                           for k in steps[0]["resource_delta"]},
                        "steps": steps})
    record = make_record(p, utc_start, start, ready, parallel_end, end, before, workers, state)
    record.update(mode="ipc", actual_work_ratio=n * (n - 1) / (size * (size - 1)))
    return record


def shm_worker(names, n, first, last, steps, gate, barrier, connection):
    segments = []
    views = []
    try:
        segments = [shared_memory.SharedMemory(name=name) for name in names]
        views = [segment.buf[:n * 6 * 8].cast("d") for segment in segments]
        gate.wait(timeout=180)
        before = usage()
        start = time.perf_counter_ns()
        for step in range(steps):
            advance(views[step % 2], views[(step + 1) % 2], first, last, n)
            barrier.wait(timeout=600)
        end = time.perf_counter_ns()
        after = usage()
        connection.send({"pid": os.getpid(), "start_ns": start, "end_ns": end,
                         "wall_ns": end - start, "resource_before": before,
                         "resource_after": after, "resource_delta": usage_delta(before, after)})
    except BaseException as error:
        barrier.abort()
        connection.send({"error": repr(error), "pid": os.getpid()})
        raise
    finally:
        for view in views:
            view.release()
        for segment in segments:
            segment.close()
        connection.close()


def run_shm(size, p=1):
    n = int(round(math.sqrt(p) * size))
    context = mp.get_context("spawn")
    before = usage()
    utc_start = time.time_ns()
    start = time.perf_counter_ns()
    initial = initial_state(n)
    segments = []
    processes = []
    receivers = []
    try:
        segments = [shared_memory.SharedMemory(create=True, size=n * 6 * 8) for _ in range(2)]
        # macOS can round the backing object to a full page; use logical bytes.
        segments[0].buf[:n * 6 * 8] = initial.tobytes()
        gate = context.Barrier(p + 1)
        barrier = context.Barrier(p)
        for w in range(p):
            receiver, sender = context.Pipe(duplex=False)
            proc = context.Process(target=shm_worker,
                                   args=([s.name for s in segments], n, n*w//p,
                                         n*(w+1)//p, STEPS, gate, barrier, sender))
            proc.start()
            sender.close()
            processes.append(proc)
            receivers.append(receiver)
        gate.wait(timeout=180)
        ready = time.perf_counter_ns()
        workers = [receiver.recv() for receiver in receivers]
        for worker in workers:
            if "error" in worker:
                raise RuntimeError(worker)
        parallel_end = time.perf_counter_ns()
        final_view = segments[STEPS % 2].buf[:n * 6 * 8]
        state = {"particles": n, "steps": STEPS,
                 "state_sha256": hashlib.sha256(final_view).hexdigest(),
                 "state_bytes": n * 6 * 8}
        final_view.release()
        for proc in processes:
            proc.join()
            if proc.exitcode != 0:
                raise RuntimeError(f"SharedMemory worker failed: {proc.exitcode}")
    finally:
        for proc in processes:
            if proc.is_alive():
                proc.terminate()
                proc.join()
        for receiver in receivers:
            receiver.close()
        for segment in segments:
            segment.close()
            segment.unlink()
    end = time.perf_counter_ns()
    record = make_record(p, utc_start, start, ready, parallel_end, end, before, workers, state)
    record.update(mode="shm", actual_work_ratio=n * (n - 1) / (size * (size - 1)))
    return record


def main():
    args = parser(__doc__).parse_args()
    log = args.output or ROOT / ("smoke" if args.smoke else "logs") / "task4.jsonl"
    size, _ = calibrate(run_ipc, 40 if args.smoke else 200, 160, log,
                        "task4", args.smoke, minimum=10, exponent=2)
    baselines = {}
    for p in (1, 2, 4, 8):
        hashes = []
        for mode, run in (("ipc", run_ipc), ("shm", run_shm)):
            print(f"task4: p={p}, mode={mode} START", flush=True)
            record = run(size, p)
            if mode not in baselines:
                baselines[mode] = record["wall_ns"]
            record.update(task="task4", kind="trial", trial=1, base_size=size,
                          work_ratio=p, baseline_ns=baselines[mode], smoke=args.smoke,
                          E_weak=baselines[mode] / record["wall_ns"],
                          S_scaled=p - record["alpha"] * (p - 1))
            append(log, record)
            hashes.append(record["state"]["state_sha256"])
            print(f"task4: p={p}, mode={mode} DONE {record['wall_ns']/1e9:.3f}s", flush=True)
        if hashes[0] != hashes[1]:
            raise RuntimeError(f"IPC / SharedMemory output mismatch at p={p}")


if __name__ == "__main__":
    main()
