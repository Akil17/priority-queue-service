"""Plant one bug at a time in a copy of the code and check that the tests catch it.

    python3 -m tools.planted_bugs

For each bug: copy pqs/, tests/ and pyproject.toml into a fresh temporary directory, make one
text substitution in one file, and run the tests there. The bug is caught if pytest fails or
runs past its time limit. Exits 1 if any bug survives.
"""

from __future__ import annotations

import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PYTEST = [sys.executable, "-m", "pytest", "-x", "-q", "-p", "no:cacheprovider"]
TIMEOUT = 600  # seconds per test run

# Bug 11 swaps these two blocks of enqueue, so the size check runs before housekeeping.
_HOUSEKEEP = "            self._housekeep(now)  # first, so messages that just expired or were dead-lettered no longer count\n"
_SIZE_CHECK = (
    "            if len(self._messages) >= self._config.max_messages:\n"
    "                self._rejected_total += 1\n"
    '                raise QueueFull(f"queue is full: it holds {len(self._messages)} messages; '
    'this queue allows {self._config.max_messages}")\n'
)

# (name, file, old, new). old must occur exactly once, so a change to the code can't silently skip a bug.
BUGS = [
    (
        "a redelivered message goes to the back of the line",
        "pqs/queue.py",
        "self._push_ready(msg)  # same seq, so it keeps its original place in line",
        "self._seq += 1\n        msg.seq = self._seq\n        self._push_ready(msg)",
    ),
    (
        "< instead of <= at the lease deadline",
        "pqs/queue.py",
        "while self._leases and self._leases[0][0] <= now:",
        "while self._leases and self._leases[0][0] < now:",
    ),
    (
        "retry limit off by one",
        "pqs/queue.py",
        "if msg.redeliveries >= self._config.max_redeliveries:",
        "if msg.redeliveries > self._config.max_redeliveries:",
    ),
    ("receipt not checked", "pqs/queue.py", "if receipt is not None and receipt != msg.receipt:", "if False:"),
    (
        "TTL ignored when a delivery fails",
        "pqs/queue.py",
        "if msg.expires_at is not None and msg.expires_at <= at:",
        "if False:",
    ),
    (
        "a waiting dequeue does not cap its sleep at the next lease deadline",
        "pqs/queue.py",
        "remaining = min(remaining, max(next_deadline - now, 0.001))",
        "pass",
    ),
    (
        "dequeue skips housekeeping",
        "pqs/queue.py",
        "self._housekeep(now)\n                msg = self._pop_ready()",
        "msg = self._pop_ready()",
    ),
    (
        "no wake-up on enqueue",
        "pqs/queue.py",
        "self._enqueue_rate.add(now)\n            self._wakeup.notify()",
        "self._enqueue_rate.add(now)",
    ),
    (
        "a timeout judged at the time of the next call, not at the lease deadline",
        "pqs/queue.py",
        'self._fail(msg, deadline, "timeout")',
        'self._fail(msg, now, "timeout")',
    ),
    ("no wake-up when a lease is created", "pqs/queue.py", "self._wakeup.notify()\n        return Delivery(", "return Delivery("),
    ("the queue-full check runs before housekeeping", "pqs/queue.py", _HOUSEKEEP + _SIZE_CHECK, _SIZE_CHECK + _HOUSEKEEP),
    ("the wait histogram counts every delivery, not just the first", "pqs/queue.py", "if msg.deliveries == 1:", "if True:"),
]


def copy_project(dest: Path) -> None:
    for folder in ("pqs", "tests"):
        shutil.copytree(ROOT / folder, dest / folder, ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copy2(ROOT / "pyproject.toml", dest)


def plant(root: Path, file: str, old: str, new: str) -> None:
    """Replace the one occurrence of old with new. Raise if old is missing or ambiguous, or the result doesn't compile."""
    path = root / file
    text = path.read_text()
    found = text.count(old)
    if found != 1:
        raise ValueError(f"{file}: the text to replace must occur exactly once, found {found} times: {old!r}")
    text = text.replace(old, new)
    compile(text, str(path), "exec")  # a syntax error would fail the tests without testing anything
    path.write_text(text)


def run_tests(root: Path) -> tuple[str, str]:
    """("passed", "failed" or "timed out"; the first failing test, if any)."""
    try:
        result = subprocess.run(PYTEST, cwd=root, capture_output=True, text=True, timeout=TIMEOUT)
    except subprocess.TimeoutExpired:
        return "timed out", ""
    if result.returncode == 0:
        return "passed", ""
    failures = [line.split()[1] for line in result.stdout.splitlines() if line.startswith(("FAILED ", "ERROR "))]
    return "failed", failures[0] if failures else f"pytest exit code {result.returncode}"


def main() -> int:
    with tempfile.TemporaryDirectory() as tmp:
        copy_project(Path(tmp))
        outcome, first_failure = run_tests(Path(tmp))
    if outcome != "passed":
        raise SystemExit(f"the unmodified copy did not pass ({outcome}: {first_failure}); fix that before planting bugs")
    print("unmodified copy: all tests pass")

    survived = []
    for number, (name, file, old, new) in enumerate(BUGS, 1):
        with tempfile.TemporaryDirectory() as tmp:
            copy_project(Path(tmp))
            plant(Path(tmp), file, old, new)
            start = time.monotonic()
            outcome, first_failure = run_tests(Path(tmp))
            seconds = time.monotonic() - start
        if outcome == "passed":
            survived.append(name)
            verdict = "SURVIVED"
        else:
            verdict = "caught (timed out)" if outcome == "timed out" else "caught"
        print(f"{number:2d}. {verdict:8s} {name} ({seconds:.1f} s) {first_failure}")

    print(f"\n{len(BUGS) - len(survived)} of {len(BUGS)} planted bugs caught")
    if survived:
        print("survived: " + "; ".join(survived))
    return 1 if survived else 0


if __name__ == "__main__":
    sys.exit(main())
