"""Sequential terminal execution; durable logs and immediate per-task Git commits."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import time
from lab_common import ROOT, canonical, hardware

SCRIPTS = ["task1_mc.py", "task2_membw.py", "task3_serial_dom.py", "task4_nbody_weak.py"]


def git(*args):
    subprocess.run(["git", *args], cwd=ROOT, check=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--smoke", action="store_true")
    args = p.parse_args()
    if not args.smoke:
        if any((ROOT / "logs" / f"task{i}.jsonl").exists() for i in range(1, 5)):
            raise SystemExit("Submission logs already exist; refusing to overwrite or duplicate trials")
        manifest = {"started_utc_ns": time.time_ns(), "hardware": hardware(),
                    "source_sha256": {path.name: hashlib.sha256(path.read_bytes()).hexdigest()
                                      for path in ROOT.glob("*.py")},
                    "timing_policy": "sequential; no sleeps; calibration excluded from 5700s trial gate",
                    "baseline_policy": "first timed p=1 trial per task/mode"}
        (ROOT / "run_manifest.json").write_bytes(canonical(manifest) + b"\n")
        git("add", "--", "run_manifest.json")
        git("commit", "-m", "Record native hardware and source digests before experiments")
    for task, script in enumerate(SCRIPTS, 1):
        command = [sys.executable, "-u", str(ROOT / script)]
        if args.smoke:
            command.append("--smoke")
        subprocess.run(command, cwd=ROOT, check=True)
        if not args.smoke:
            git("add", "--", f"logs/task{task}.jsonl")
            git("commit", "-m", f"Record Task {task} raw telemetry immediately after execution")
    command = [sys.executable, "-u", str(ROOT / "verify_gustafson.py")]
    if args.smoke:
        subprocess.run(command + ["--smoke"], cwd=ROOT, check=True)
    else:
        # Same stdout capture as: python3 verify_gustafson.py | tee RESULTS.txt
        result = subprocess.run(command, cwd=ROOT, capture_output=True, text=True)
        sys.stdout.write(result.stdout)
        sys.stderr.write(result.stderr)
        result.check_returncode()
        (ROOT / "RESULTS.txt").write_text(result.stdout)
        git("add", "--", "RESULTS.txt")
        git("commit", "-m", "Add verified terminal summary and completed 95-minute runtime audit")


if __name__ == "__main__":
    main()
