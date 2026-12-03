"""Audit raw measurements, deterministic hashes, phase arithmetic and genuine Git trail."""
import argparse
import ast
import hashlib
import json
import math
from pathlib import Path
import subprocess
import sys
from lab_common import ROOT, canonical


def require(condition, message):
    if not condition:
        raise ValueError(message)


def audit_record(record, location, smoke):
    require(record.get("smoke") is smoke, f"{location}: smoke/submission data mixed")
    require(record["p"] in (1, 2, 4, 8), f"{location}: invalid worker count")
    require(record["wall_ns"] == record["end_ns"] - record["start_ns"] > 0,
            f"{location}: invalid monotonic timing")
    phases = [record[f"T_{phase}_ns"] for phase in ("setup", "parallel", "reduce")]
    require(all(v >= 0 for v in phases) and sum(phases) == record["wall_ns"],
            f"{location}: phase durations do not partition wall time")
    require(record["utc_end_ns"] > record["utc_start_ns"], f"{location}: invalid UTC times")
    require(abs((record["utc_end_ns"]-record["utc_start_ns"])-record["wall_ns"]) < 1e9,
            f"{location}: wall clock/monotonic duration mismatch")
    require(len(set(record["worker_pids"])) == record["p"], f"{location}: missing worker PID")
    require(record["parent_pid"] not in record["worker_pids"], f"{location}: parent reused as worker")
    require(len(record["workers"]) == record["p"], f"{location}: incomplete worker telemetry")
    for worker in record["workers"]:
        require(worker["pid"] in record["worker_pids"], f"{location}: unknown worker")
        require(record["start_ns"] <= worker["start_ns"] < worker["end_ns"] <= record["end_ns"],
                f"{location}: worker time outside trial")
        for key in ("user_s", "system_s", "ru_nvcsw", "ru_nivcsw"):
            require(worker["resource_delta"][key] >= 0, f"{location}: negative resource delta")
        require(worker["resource_after"]["peak_rss_bytes"] > 0, f"{location}: no peak RSS")
    require(record["sha256"] == hashlib.sha256(canonical(record["state"])).hexdigest(),
            f"{location}: final-state digest mismatch")
    alpha = (phases[0] + phases[2]) / record["wall_ns"]
    require(math.isclose(record["alpha"], alpha, rel_tol=1e-12), f"{location}: invalid alpha")
    if record["kind"] == "trial":
        require(record["work_ratio"] == record["p"], f"{location}: invalid work scaling")
        require(math.isclose(record["E_weak"], record["baseline_ns"] / record["wall_ns"], rel_tol=1e-12),
                f"{location}: invalid weak efficiency")
        require(math.isclose(record["S_scaled"], record["p"] - alpha * (record["p"] - 1), rel_tol=1e-12),
                f"{location}: invalid Gustafson speedup")


def git_text(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT, text=True).strip()


def audit_git(records):
    commits = git_text("rev-list", "--reverse", "HEAD").splitlines()
    require(len(commits) >= 6, "Git: at least six chronological commits required")
    times = [int(git_text("show", "-s", "--format=%ct", commit)) for commit in commits]
    require(times == sorted(times), "Git: nonchronological commit dates")
    require(times[-1] - times[0] >= 5700, "Git: history spans less than 95 minutes")
    for task in range(1, 5):
        path = f"logs/task{task}.jsonl"
        commit = git_text("log", "-1", "--format=%H", "--", path)
        require(bool(commit), f"Git: {path} not committed")
        blob = subprocess.check_output(["git", "show", f"{commit}:{path}"], cwd=ROOT)
        require(blob == (ROOT / path).read_bytes(), f"Git: uncommitted changes in {path}")
        completed = max(r["utc_end_ns"] for r in records if r["task"] == f"task{task}") / 1e9
        committed = int(git_text("show", "-s", "--format=%ct", commit))
        require(-1 <= committed - completed < 180, f"Git: task{task} log not committed immediately")
    return len(commits), times[-1] - times[0]


def audit_sources():
    local = {p.stem for p in ROOT.glob("*.py")}
    for path in ROOT.glob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            modules = ([alias.name for alias in node.names] if isinstance(node, ast.Import)
                       else [node.module] if isinstance(node, ast.ImportFrom) and node.module else [])
            for module in modules:
                require(module.split(".")[0] in sys.stdlib_module_names | local,
                        f"Non-standard dependency: {path.name}: {module}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--smoke", action="store_true", help="Audit explicitly marked smoke data only")
    args = parser.parse_args()
    folder = ROOT / ("smoke" if args.smoke else "logs")
    audit_sources()
    all_records = []
    trials = []
    for task, repeats in ((1, 3), (2, 2), (3, 2), (4, 1)):
        path = folder / f"task{task}.jsonl"
        records = [json.loads(line) for line in path.read_text().splitlines()]
        require(bool(records), f"{path.name}: empty log")
        for index, record in enumerate(records, 1):
            require(record["task"] == f"task{task}", f"{path.name}: wrong task")
            audit_record(record, f"{path.name}:{index}", args.smoke)
        rows = [r for r in records if r["kind"] == "trial"]
        modes = ("ipc", "shm") if task == 4 else (None,)
        require(len(rows) == 4 * repeats * len(modes), f"task{task}: wrong number of trials")
        require(len({r["base_size"] for r in rows}) == 1, f"task{task}: workload changed")
        for mode in modes:
            for p in (1, 2, 4, 8):
                group = [r for r in rows if r["p"] == p and r.get("mode") == mode]
                require(sorted(r["trial"] for r in group) == list(range(1, repeats+1)),
                        f"task{task}: missing/duplicate trials")
                require(len({r["sha256"] for r in group}) == 1, f"task{task}: nondeterministic repeats")
            baseline = next(r["wall_ns"] for r in rows if r["p"] == 1 and r.get("mode") == mode)
            require(all(r["baseline_ns"] == baseline for r in rows if r.get("mode") == mode),
                    f"task{task}: inconsistent baseline")
        if task == 4:
            for p in (1, 2, 4, 8):
                pair = [r for r in rows if r["p"] == p]
                require(pair[0]["state"]["state_sha256"] == pair[1]["state"]["state_sha256"],
                        f"task4 p={p}: IPC/SharedMemory hash mismatch")
                for r in pair:
                    n = round(math.sqrt(p)*r["base_size"])
                    require(r["state"]["particles"] == n and r["state"]["steps"] == 25,
                            "task4: incorrect particle scaling/timesteps")
        if not args.smoke:
            calibrated = [r for r in records if r["kind"] == "calibration"]
            require(bool(calibrated), f"task{task}: missing calibration")
            final_calibration = calibrated[-1]["wall_ns"] / 1e9
            if task == 1:
                require(180 <= final_calibration <= 210, "task1: calibration outside 180-210s")
            if task == 2:
                require(rows[0]["bytes_per_worker"] > 12582912,
                        "task2: working set does not exceed this M1 Pro's shared L2")
        all_records.extend(records)
        trials.extend(rows)
    ordered = sorted(all_records, key=lambda r: r["start_ns"])
    require(all(a["end_ns"] <= b["start_ns"] for a, b in zip(ordered, ordered[1:])),
            "Experiments overlap: execution must be sequential")
    elapsed = sum(r["wall_ns"] for r in trials) / 1e9
    if not args.smoke:
        require(elapsed >= 5700, f"Only {elapsed:.3f}s trial time; at least 5700s required")
        commits, span = audit_git(all_records)
        manifest = json.loads((ROOT / "run_manifest.json").read_text())
        for name, digest in manifest["source_sha256"].items():
            require(hashlib.sha256((ROOT / name).read_bytes()).hexdigest() == digest,
                    f"Source changed since run started: {name}")
        hw = manifest["hardware"]
        print(f"Hardware: {hw.get('machdep.cpu.brand_string', hw['machine'])}; "
              f"architecture={hw['machine']}; CPUs={hw['cpu_count']}; start=spawn")
        print(f"Git audit: {commits} commits; chronological span={span}s")
    print("SMOKE CHECK ONLY - NOT SUBMISSION RESULTS" if args.smoke else "GUSTAFSON WEAK-SCALING VERIFIED RESULTS")
    print("Baseline: first timed p=1 trial for each task/mode; durations include setup and reduction.")
    print("Task Mode  p Trial W/W1    T_p(s)    alpha     E_weak    S_scaled  PeakWorkerMiB")
    print("-" * 91)
    for r in trials:
        peak = max(w["resource_after"]["peak_rss_bytes"] for w in r["workers"]) / 2**20
        print(f"{r['task']:5} {r.get('mode','-'):4} {r['p']:2} {r['trial']:5} "
              f"{r['work_ratio']:4.1f} {r['wall_ns']/1e9:10.3f} {r['alpha']:9.6f} "
              f"{r['E_weak']:10.6f} {r['S_scaled']:11.6f} {peak:13.2f}")
    print("-" * 91)
    print(f"Timed trials: {len(trials)}; cumulative actual wall time={elapsed:.3f}s ({elapsed/60:.2f} min)")
    print("Calibration time is excluded from the 5700-second gate.")
    print("PASS: 4 JSONL logs, worker/kernel telemetry, phase arithmetic, deterministic repeats,")
    print("      standard-library imports and all 4 IPC/SharedMemory hash pairs.")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, OSError, subprocess.CalledProcessError) as error:
        print(f"VERIFICATION FAILED: {error}", file=sys.stderr)
        sys.exit(1)
