"""Runner for hard-evals: builds each task's workspace, optionally runs an agent, grades in a subprocess.

Usage:
  python bench.py list
  python bench.py run [--task NAME ...] [--seed N] [--agent-cmd CMD] [--keep] [--timeout S]
  python bench.py run --reference            # self-check: solve() each task, grade, expect 100%
  python bench.py run --baseline             # grade the untouched starter, expect low scores

--agent-cmd runs in the workspace directory. {workspace} and {prompt} are substituted
(prompt = path to TASK.md inside the workspace). The agent gets BENCH_WORKSPACE in its env.
Stdlib only. Python 3.10+.
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
TASK_DIR = HERE / "tasks"


def load_tasks() -> dict:
    tasks = {}
    for path in sorted(TASK_DIR.glob("*.py")):
        spec = importlib.util.spec_from_file_location(f"hardevals_{path.stem}", path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        tasks[mod.NAME] = mod
    return tasks


def grade_in_subprocess(task: str, ws: Path, seed: int, timeout: float) -> dict:
    cmd = [sys.executable, "-I", str(Path(__file__).resolve()), "_grade", task, str(ws), str(seed)]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return {"error": f"grader timed out after {timeout}s", "checks": []}
    if proc.returncode != 0 and not proc.stdout.strip():
        return {"error": proc.stderr[-2000:], "checks": []}
    try:
        return json.loads(proc.stdout.strip().splitlines()[-1])
    except (ValueError, IndexError):
        return {"error": "bad grader output: " + proc.stdout[-500:] + proc.stderr[-500:], "checks": []}


def run_agent(cmd_template: str, ws: Path, timeout: float) -> dict:
    cmd = cmd_template.replace("{workspace}", str(ws)).replace("{prompt}", str(ws / "TASK.md"))
    env = dict(os.environ, BENCH_WORKSPACE=str(ws))
    t0 = time.time()
    try:
        proc = subprocess.run(cmd, shell=True, cwd=ws, env=env, capture_output=True, text=True, timeout=timeout)
        status = f"exit {proc.returncode}"
    except subprocess.TimeoutExpired:
        status = f"timeout after {timeout}s"
    return {"status": status, "seconds": round(time.time() - t0, 1)}


def main() -> int:
    if len(sys.argv) >= 2 and sys.argv[1] == "_grade":
        # child mode: grade one workspace, print one JSON line
        task, ws, seed = sys.argv[2], Path(sys.argv[3]), int(sys.argv[4])
        mod = load_tasks()[task]
        sys.path.insert(0, str(ws))
        checks = []
        for name, ok, detail in mod.grade(ws, seed):
            checks.append({"name": name, "ok": bool(ok), "detail": str(detail)[:300]})
        print(json.dumps({"checks": checks}))
        return 0

    ap = argparse.ArgumentParser()
    ap.add_argument("command", choices=["list", "run"])
    ap.add_argument("--task", action="append")
    ap.add_argument("--seed", type=int, default=1337)
    ap.add_argument("--agent-cmd")
    ap.add_argument("--reference", action="store_true")
    ap.add_argument("--baseline", action="store_true")
    ap.add_argument("--keep", action="store_true")
    ap.add_argument("--timeout", type=float, default=900)
    ap.add_argument("--out", help="write JSON results here")
    args = ap.parse_args()

    tasks = load_tasks()
    if args.command == "list":
        for name, mod in tasks.items():
            print(f"{name}: {mod.TITLE}")
        return 0

    names = args.task or list(tasks)
    results = []
    scratch = Path(tempfile.mkdtemp(prefix="hardevals-"))
    for name in names:
        mod = tasks[name]
        ws = scratch / name
        ws.mkdir()
        mod.build(ws, args.seed)
        (ws / "TASK.md").write_text(mod.PROMPT, encoding="utf-8")
        agent_info = None
        if args.reference:
            mod.solve(ws, args.seed)
        elif args.agent_cmd:
            agent_info = run_agent(args.agent_cmd, ws, args.timeout)
        graded = grade_in_subprocess(name, ws, args.seed, timeout=args.timeout)
        checks = graded.get("checks", [])
        passed = sum(c["ok"] for c in checks)
        results.append({
            "task": name,
            "seed": args.seed,
            "mode": "reference" if args.reference else ("baseline" if args.baseline else "agent"),
            "agent": agent_info,
            "error": graded.get("error"),
            "passed": passed,
            "total": len(checks),
            "score": round(passed / len(checks), 3) if checks else 0.0,
            "checks": checks,
        })
        print(f"== {name}: {passed}/{len(checks)}" + (f"  error: {graded['error'][:200]}" if graded.get("error") else ""))
        for c in checks:
            mark = "PASS" if c["ok"] else "FAIL"
            print(f"   [{mark}] {c['name']}" + ("" if c["ok"] else f" -- {c['detail']}"))
        print(f"   workspace: {ws}")

    total_p = sum(r["passed"] for r in results)
    total_n = sum(r["total"] for r in results)
    print(f"\nTOTAL {total_p}/{total_n}")
    if args.out:
        Path(args.out).write_text(json.dumps(results, indent=2), encoding="utf-8")
    if not args.keep and not args.agent_cmd:
        shutil.rmtree(scratch, ignore_errors=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
