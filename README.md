# hard-evals

Portable, stdlib-only benchmark for coding agents on hard, multi-file, multi-database
work. Each task builds a broken repo from a seed, lets an agent fix it, then grades it in a
subprocess with an independent oracle.

| task | what it hits |
|---|---|
| `ledger` | three sources (two sqlite files, an FX table) plus a JSONL log; duplicate and malformed events; UTC vs local-day trap; exact half-even rounding; must never write to its inputs |
| `jobq` | asyncio runner; at-least-once redelivery; retry policy with permanent vs transient errors; audit trail; concurrency bound; re-run idempotence; a warm-up double call; a shared module counter |
| `invsync` | two sqlite DBs written atomically; a discount that must apply once; rollback when a trigger fails in the second DB; a price cache with the wrong key; a helper in the wrong module |

## Run

```
python bench.py list
python bench.py run --reference            # self-check: reference solutions should score 100%
python bench.py run --baseline             # untouched starters: should score low
python bench.py run --agent-cmd "your-agent --prompt {prompt}" --out results.json
python bench.py run --task jobq --seed 7
```

`--agent-cmd` runs inside the task workspace. `{workspace}` and `{prompt}` (path to `TASK.md`) are
substituted, and `BENCH_WORKSPACE` is set in the environment. The agent is expected to edit the
code in place. Grading runs in a child process with a timeout.

Python 3.10+, no third-party packages. Scratch workspaces go to the system temp dir and are deleted
unless `--keep` is given.

## Adding a task

Drop a module in `tasks/` that defines `NAME`, `TITLE`, `PROMPT`, `build(ws, seed)`,
`solve(ws, seed)` (reference, used for self-checks) and `grade(ws, seed)` returning
`(check_name, ok, detail)` tuples. Keep the oracle inside `grade`; never put it in the workspace.
