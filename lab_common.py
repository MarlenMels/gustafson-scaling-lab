"""Standard-library measurement, calibration and spawn-safe worker helpers."""
import argparse
import hashlib
import json
import multiprocessing as mp
import os
import platform
import resource
import subprocess
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parent
GATE = None


def identity():
    try:
        login = os.getlogin()
    except OSError:
        import getpass
        login = getpass.getuser()
    return os.uname().nodename, login


def seed(worker_id):
    node, login = identity()
    return hashlib.sha256(f"{node}:{login}:{worker_id}".encode()).hexdigest()


def hardware():
    keys = ["machdep.cpu.brand_string", "hw.model", "hw.physicalcpu",
            "hw.logicalcpu", "hw.memsize", "hw.nperflevels",
            "hw.perflevel0.name", "hw.perflevel0.physicalcpu",
            "hw.perflevel0.l1dcachesize", "hw.perflevel0.l2cachesize",
            "hw.perflevel0.cpusperl2", "hw.perflevel1.name",
            "hw.perflevel1.physicalcpu", "hw.perflevel1.l2cachesize",
            "hw.perflevel1.cpusperl2", "hw.l3cachesize"]
    result = {"machine": platform.machine(), "platform": platform.platform(),
              "python": sys.version, "executable": sys.executable,
              "cpu_count": os.cpu_count(), "identity": identity(),
              "start_method": "spawn", "byteorder": sys.byteorder}
    for key in keys:
        value = subprocess.run(["sysctl", "-n", key], capture_output=True, text=True)
        if value.returncode == 0:
            raw = value.stdout.strip()
            result[key] = int(raw) if raw.isdigit() else raw
    return result


def usage():
    r = resource.getrusage(resource.RUSAGE_SELF)
    return {"user_s": r.ru_utime, "system_s": r.ru_stime,
            "ru_maxrss": r.ru_maxrss,
            "rss_unit": "bytes" if sys.platform == "darwin" else "KiB",
            "peak_rss_bytes": r.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
            "ru_nvcsw": r.ru_nvcsw, "ru_nivcsw": r.ru_nivcsw}


def usage_delta(before, after):
    return {k: after[k] - before[k]
            for k in ("user_s", "system_s", "ru_nvcsw", "ru_nivcsw")}


def init_gate(gate):
    global GATE
    GATE = gate


def measured_job(function, args):
    GATE.wait(timeout=180)
    before = usage()
    start = time.perf_counter_ns()
    value = function(*args)
    end = time.perf_counter_ns()
    after = usage()
    return value, {"pid": os.getpid(), "start_ns": start, "end_ns": end,
                   "wall_ns": end - start, "resource_before": before,
                   "resource_after": after, "resource_delta": usage_delta(before, after)}


def run_pool(function, arguments, reduce_fn):
    p = len(arguments)
    context = mp.get_context("spawn")
    before = usage()
    utc_start = time.time_ns()
    start = time.perf_counter_ns()
    gate = context.Barrier(p + 1)
    with ProcessPoolExecutor(p, mp_context=context, initializer=init_gate,
                             initargs=(gate,)) as pool:
        futures = [pool.submit(measured_job, function, args) for args in arguments]
        gate.wait(timeout=180)
        ready = time.perf_counter_ns()
        results = [future.result() for future in futures]
        parallel_end = time.perf_counter_ns()
        state = reduce_fn([item[0] for item in results])
    end = time.perf_counter_ns()
    return make_record(p, utc_start, start, ready, parallel_end, end,
                       before, [item[1] for item in results], state)


def make_record(p, utc_start, start, ready, parallel_end, end, before, workers, state):
    after = usage()
    return {"schema": 1, "parent_pid": os.getpid(), "worker_pids": [w["pid"] for w in workers],
            "utc_start_ns": utc_start, "utc_end_ns": time.time_ns(),
            "start_ns": start, "end_ns": end, "wall_ns": end - start,
            "T_setup_ns": ready - start, "T_parallel_ns": parallel_end - ready,
            "T_reduce_ns": end - parallel_end, "p": p, "workers": workers,
            "parent_resource_before": before, "parent_resource_after": after,
            "parent_resource_delta": usage_delta(before, after),
            "alpha": ((ready - start) + (end - parallel_end)) / (end - start),
            "state": state, "sha256": hashlib.sha256(canonical(state)).hexdigest()}


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def append(path, record):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        f.write(canonical(record).decode() + "\n")
        f.flush()
        os.fsync(f.fileno())


def parser(task):
    a = argparse.ArgumentParser(description=task)
    a.add_argument("--smoke", action="store_true", help="Short functional checks, never submission data")
    a.add_argument("--output", type=Path)
    return a


def calibrate(run, initial, target, path, task, smoke=False, minimum=1, exponent=1):
    """Measured pilots followed by full single-worker validation; never pad with sleeps."""
    goal = 0.4 if smoke else target
    size = max(minimum, initial)
    attempts = []
    for attempt in range(10):
        record = run(size)
        seconds = record["wall_ns"] / 1e9
        record.update(task=task, kind="calibration", attempt=attempt + 1,
                      base_size=size, target_s=goal, smoke=smoke)
        append(path, record)
        attempts.append({"size": size, "wall_s": seconds})
        print(f"{task} calibration: size={size:,}, wall={seconds:.3f}s, target={goal}s", flush=True)
        low, high = ((180, 210) if task == "task1" and not smoke
                     else (goal * 0.90, goal * 1.10))
        if low <= seconds <= high:
            return size, attempts
        if smoke and seconds >= goal * 0.6:
            return size, attempts
        factor = min(30, max(0.1, (goal / max(seconds, 0.001)) ** (1 / exponent)))
        next_size = max(minimum, int(size * factor))
        if next_size == size:
            raise RuntimeError("Calibration cannot meet duration at minimum working set")
        size = next_size
    raise RuntimeError("Calibration failed to converge; no submission trials were fabricated")


def trials(task, args, run, size, repeats, log, extra=None):
    reference = None
    for p in (1, 2, 4, 8):
        for repeat in range(1, repeats + 1):
            print(f"{task}: p={p}, trial={repeat}/{repeats} START", flush=True)
            record = run(size, p)
            if reference is None:
                reference = record["wall_ns"]
            record.update(task=task, kind="trial", trial=repeat, base_size=size,
                          work_ratio=p, baseline_ns=reference, smoke=args.smoke,
                          E_weak=reference / record["wall_ns"],
                          S_scaled=p - record["alpha"] * (p - 1))
            if extra:
                record.update(extra)
            append(log, record)
            print(f"{task}: p={p}, trial={repeat} DONE {record['wall_ns']/1e9:.3f}s "
                  f"E={record['E_weak']:.4f} alpha={record['alpha']:.5f}", flush=True)
