"""Plant one bug at a time in a copy of the code and check that the test written for it catches it.

    python3 -m tools.planted_bugs

For each bug: copy pqs/, tests/ and pyproject.toml into a fresh temporary directory, make one
text substitution in one file, and run the whole test suite there. The bug is caught only if its
expected test is among the failures: another test failing (flaky, or failing for another reason)
does not count, and neither does running past the time limit, since that names no test.
Exits 1 if any bug survives.
"""

from __future__ import annotations

import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PYTEST = [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider"]  # no -x: every failure is listed
TIMEOUT = 600  # seconds per test run

# Bugs 11 and 16 move these blocks of enqueue, so a size check runs before housekeeping.
_HOUSEKEEP = "            self._housekeep(now)  # first, so messages that just expired or were dead-lettered no longer count\n"
_SIZE_CHECK = (
    "            if len(self._messages) >= self._config.max_messages:\n"
    "                self._rejected_total += 1\n"
    '                raise QueueFull(f"queue is full: it holds {len(self._messages)} messages; '
    'this queue allows {self._config.max_messages}")\n'
)
_BYTE_CHECK = (
    "            if self._bytes + size > self._config.max_bytes:\n"
    "                self._rejected_total += 1\n"
    '                raise QueueFull(f"queue is full: it holds {self._bytes} payload bytes and this message adds {size}; '
    'this queue allows {self._config.max_bytes} bytes")\n'
)
# Bugs 13 and 14 drop the second clock reading, so new times start before housekeeping.
_ENQUEUE_REREAD = "            now = self._clock()  # read again: housekeeping can be slow, and the new message's times start after it\n"
_DEQUEUE_REREAD = "                now = self._clock()  # read again: housekeeping can be slow, and a new lease or sleep starts after it\n"

# (name, file, old, new, expected test). old must occur exactly once, so a change to the code can't
# silently skip a bug. The expected test matches a failure exactly, or all of its parametrized cases.
BUGS = [
    (
        "a redelivered message goes to the back of the line",
        "pqs/queue.py",
        "self._push_ready(msg)  # same seq, so it keeps its original place in line",
        "self._seq += 1\n        msg.seq = self._seq\n        self._push_ready(msg)",
        "tests/test_ordering.py::test_redelivered_messages_keep_their_original_place",
    ),
    (
        "< instead of <= at the lease deadline",
        "pqs/queue.py",
        "while self._leases and self._leases[0][0] <= now:",
        "while self._leases and self._leases[0][0] < now:",
        "tests/test_delivery.py::test_dequeued_message_is_hidden_until_its_lease_runs_out",
    ),
    (
        "retry limit off by one",
        "pqs/queue.py",
        "if msg.redeliveries >= self._config.max_redeliveries:",
        "if msg.redeliveries > self._config.max_redeliveries:",
        "tests/test_delivery.py::test_retry_limit_boundary",
    ),
    (
        "receipt not checked",
        "pqs/queue.py",
        "if receipt is not None and receipt != msg.receipt:",
        "if False:",
        "tests/test_delivery.py::test_late_ack_with_an_old_receipt_does_not_remove_the_new_delivery",
    ),
    (
        "TTL ignored when a delivery fails",
        "pqs/queue.py",
        "if msg.expires_at is not None and msg.expires_at <= at:",
        "if False:",
        "tests/test_delivery.py::test_failed_message_past_its_ttl_expires_instead_of_retrying",
    ),
    (
        "a waiting dequeue does not cap its sleep at the next lease deadline",
        "pqs/queue.py",
        "remaining = min(remaining, max(next_deadline - now, 0.001))",
        "pass",
        "tests/test_concurrency.py::test_waiting_consumer_wakes_when_a_lease_runs_out",
    ),
    (
        "dequeue skips housekeeping",
        "pqs/queue.py",
        "                self._housekeep(now)\n" + _DEQUEUE_REREAD,
        _DEQUEUE_REREAD,
        "tests/test_ordering.py::test_expired_lease_goes_back_before_the_next_pick",
    ),
    (
        "no wake-up on enqueue",
        "pqs/queue.py",
        "self._enqueue_rate.add(now)\n            self._wakeup.notify()",
        "self._enqueue_rate.add(now)",
        "tests/test_concurrency.py::test_waiting_consumer_wakes_when_a_message_arrives",
    ),
    (
        "a timeout judged at the time of the next call, not at the lease deadline",
        "pqs/queue.py",
        'self._fail(msg, deadline, "timeout")',
        'self._fail(msg, now, "timeout")',
        "tests/test_delivery.py::test_timeout_outcome_does_not_depend_on_when_anyone_looks",
    ),
    (
        "no wake-up when a lease becomes the earliest deadline",
        "pqs/queue.py",
        "        if earliest is None or deadline < earliest:\n            self._wakeup.notify_all()\n            self._dead_wakeup.notify_all()\n",
        "",
        "tests/test_concurrency.py::test_second_waiter_gets_the_redelivery_when_the_lease_runs_out",
    ),
    (
        "the queue-full check runs before housekeeping",
        "pqs/queue.py",
        _HOUSEKEEP + _SIZE_CHECK,
        _SIZE_CHECK + _HOUSEKEEP,
        "tests/test_delivery.py::test_a_message_that_just_expired_or_was_dead_lettered_frees_its_slot[ttl-messages]",
    ),
    (
        "the wait histogram counts every delivery, not just the first",
        "pqs/queue.py",
        "if msg.deliveries == 1:",
        "if True:",
        "tests/test_metrics.py::test_wait_time_is_observed_at_the_first_delivery_only",
    ),
    (
        "the lease deadline is timed from the reading taken before housekeeping",
        "pqs/queue.py",
        _DEQUEUE_REREAD,
        "",
        "tests/test_delivery.py::test_a_lease_is_timed_from_after_housekeeping",
    ),
    (
        "the TTL is timed from the reading taken before housekeeping",
        "pqs/queue.py",
        _ENQUEUE_REREAD,
        "",
        "tests/test_delivery.py::test_a_ttl_is_timed_from_after_housekeeping",
    ),
    (
        "a new earliest lease wakes one waiter instead of all",
        "pqs/queue.py",
        "self._wakeup.notify_all()",
        "self._wakeup.notify()",
        "tests/test_concurrency.py::test_a_waiter_that_gives_up_early_does_not_hide_the_lease_deadline_from_the_others",
    ),
    (
        "the byte check runs before housekeeping",
        "pqs/queue.py",
        _HOUSEKEEP + _SIZE_CHECK + _BYTE_CHECK,
        _BYTE_CHECK + _HOUSEKEEP + _SIZE_CHECK,
        "tests/test_delivery.py::test_a_message_that_just_expired_or_was_dead_lettered_frees_its_slot[ttl-bytes]",
    ),
    (
        "an ack does not give back the message's bytes",
        "pqs/queue.py",
        "self._remove(msg)\n            self._in_flight -= 1\n            self._acked_total",
        "del self._messages[message_id]\n            self._in_flight -= 1\n            self._acked_total",
        "tests/test_delivery.py::test_bytes_are_given_back_when_a_message_leaves[ack-outcome0]",
    ),
    (
        "an ack with no receipt is accepted",
        "pqs/queue.py",
        "if not isinstance(receipt, str) or not receipt:",
        "if False:",
        "tests/test_delivery.py::test_ack_without_a_receipt_is_refused_and_changes_nothing",
    ),
    (
        "a new earliest lease does not wake dead-letter waiters",
        "pqs/queue.py",
        "            self._wakeup.notify_all()\n            self._dead_wakeup.notify_all()\n",
        "            self._wakeup.notify_all()\n",
        "tests/test_concurrency.py::test_a_dead_letter_worker_wakes_when_a_main_lease_running_out_makes_a_dead_letter",
    ),
    (
        "a main ack or nack also finds dead letters, so it accepts a dead-letter receipt",
        "pqs/queue.py",
        "msg = self._messages.get(message_id)\n        if msg is None:\n            if message_id in self._dead:",
        "msg = self._find(message_id)\n        if msg is None:\n            if message_id in self._dead:",
        "tests/test_delivery.py::test_a_main_ack_or_nack_with_a_dead_letter_receipt_is_refused_and_the_letter_stays_held",
    ),
    (
        "a dead-letter delivery is not counted, so the old main lease entry times it out",
        "pqs/queue.py",
        "msg.deliveries += 1  # also for a dead letter",
        "msg.deliveries += msg.letter is None  # also for a dead letter",
        "tests/test_delivery.py::test_an_old_main_lease_does_not_time_out_the_held_dead_letter",
    ),
    (
        "lease entries are looked up in the main store only",
        "pqs/queue.py",
        "msg = self._find(message_id)\n        return msg if msg is not None and msg.state is State.IN_FLIGHT",
        "msg = self._messages.get(message_id)\n        return msg if msg is not None and msg.state is State.IN_FLIGHT",
        "tests/test_delivery.py::test_a_held_dead_letter_comes_back_though_other_leases_were_made_meanwhile",
    ),
    (
        "dead-letter waiters share the main queue's wake-up channel",
        "pqs/queue.py",
        "self._dead_wakeup = threading.Condition(self._lock)",
        "self._dead_wakeup = self._wakeup",
        "tests/test_concurrency.py::test_a_main_waiter_is_not_starved_of_its_wake_up_by_a_dead_letter_worker",
    ),
    (
        "held dead letters count toward max_dead_letters",
        "pqs/queue.py",
        "while self._ready_count[_DEAD_LINE] > self._config.max_dead_letters:",
        "while len(self._dead) > self._config.max_dead_letters:",
        "tests/test_delivery.py::test_a_new_failure_drops_the_oldest_waiting_letter_not_the_held_one",
    ),
    (
        "held-letter limit not enforced",
        "pqs/queue.py",
        "return self._dead_in_flight < self._config.max_dead_letters",
        "return True",
        "tests/test_delivery.py::test_at_the_held_limit_a_dead_letter_take_returns_nothing_until_a_held_letter_is_acked",
    ),
    (
        "ack_dead_letter does not wake a waiter blocked by the limit",
        "pqs/queue.py",
        "self._dead_consumed_total += 1\n            self._dead_wakeup.notify()",
        "self._dead_consumed_total += 1",
        "tests/test_concurrency.py::test_a_worker_waiting_at_the_held_limit_wakes_when_a_held_letter_is_acked",
    ),
    (
        "a dropped returning letter does not wake a waiter",
        "pqs/queue.py",
        'self._dead_wakeup.notify()\n            return "requeued" if msg.id in self._dead else "dropped"',
        'if msg.id not in self._dead:\n                return "dropped"\n            self._dead_wakeup.notify()\n            return "requeued"',
        "tests/test_concurrency.py::test_a_worker_waiting_at_the_held_limit_wakes_when_a_returning_letter_is_dropped",
    ),
    (
        "raising max_dead_letters does not wake a waiter blocked by the limit",
        "pqs/queue.py",
        "if new.max_dead_letters > old.max_dead_letters:",
        "if False:",
        "tests/test_concurrency.py::test_a_worker_waiting_at_the_held_limit_wakes_when_the_cap_is_raised",
    ),
]


def copy_project(dest: Path) -> None:
    for folder in ("pqs", "tests"):
        shutil.copytree(ROOT / folder, dest / folder, ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copy2(ROOT / "pyproject.toml", dest)


def planted(text: str, file: str, old: str, new: str) -> str:
    """text with the one occurrence of old replaced by new. Raise if old is missing or ambiguous, or the result doesn't compile."""
    found = text.count(old)
    if found != 1:
        raise ValueError(f"{file}: the text to replace must occur exactly once, found {found} times: {old!r}")
    text = text.replace(old, new)
    compile(text, file, "exec")  # a syntax error would fail the tests without testing anything
    return text


def run_tests(root: Path) -> tuple[str, list[str]]:
    """("passed", "failed" or "timed out"; the failing tests, if any)."""
    try:
        result = subprocess.run(PYTEST, cwd=root, capture_output=True, text=True, timeout=TIMEOUT)
    except subprocess.TimeoutExpired:
        return "timed out", []
    if result.returncode == 0:
        return "passed", []
    failures = [line.split()[1] for line in result.stdout.splitlines() if line.startswith(("FAILED ", "ERROR "))]
    return "failed", failures or [f"pytest exit code {result.returncode}"]


def is_expected(failure: str, expected: str) -> bool:
    return failure == expected or failure.startswith(expected + "[")


def main() -> int:
    for _, file, old, new, _ in BUGS:  # every substitution is checked before anything runs
        planted((ROOT / file).read_text(), file, old, new)

    with tempfile.TemporaryDirectory() as tmp:
        copy_project(Path(tmp))
        outcome, failures = run_tests(Path(tmp))
    if outcome != "passed":
        raise SystemExit(f"the unmodified copy did not pass ({outcome}: {', '.join(failures)}); fix that before planting bugs")
    print("unmodified copy: all tests pass")

    survived = []
    for number, (name, file, old, new, expected) in enumerate(BUGS, 1):
        with tempfile.TemporaryDirectory() as tmp:
            copy_project(Path(tmp))
            path = Path(tmp) / file
            path.write_text(planted(path.read_text(), file, old, new))
            start = time.monotonic()
            outcome, failures = run_tests(Path(tmp))
            seconds = time.monotonic() - start
        if any(is_expected(f, expected) for f in failures):
            verdict = f"caught by {expected} ({len(failures)} failed in all)"
        else:
            survived.append(name)
            if outcome == "passed":
                verdict = "SURVIVED"
            elif outcome == "timed out":
                verdict = "SURVIVED (timed out, so no test named)"
            else:
                verdict = f"SURVIVED (unrelated failure: {failures[0]})"
        print(f"{number:2d}. {name} ({seconds:.1f} s)\n    {verdict}")

    print(f"\n{len(BUGS) - len(survived)} of {len(BUGS)} planted bugs caught by their expected test")
    if survived:
        print("survived: " + "; ".join(survived))
    return 1 if survived else 0


if __name__ == "__main__":
    sys.exit(main())
