#!/usr/bin/env python3
"""Tests for load_image_onto_node.py (run: python3 -I .github/scripts/load_image_onto_node_test.py)."""
from __future__ import annotations

import contextlib
import io
import os
import subprocess
import sys
import types
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import load_image_onto_node as load_img  # noqa: E402

NOISE = b"layer sha256:0123456789abcdef pod status line\n"
HOSTNAME_NOISE = (
    b'error: Get "https://api.test-infra-cluster-v1234-vmaas.redhat.com:6443/api": '
    b"dial tcp 10.0.42.7:6443: TLS handshake timeout from host ip-10-0-42-7.redhat.com\n"
)
SAVE_CMD = ["podman", "save", "localhost/component-2-pr:123"]
LOAD_CMD = ["oc", "debug", "node/node-a", "-t=false", "--", "chroot", "/host", "podman", "load"]


def _assert(cond: bool, msg: str) -> None:
    if not cond:
        raise AssertionError(msg)


class FakePopen:
    """Records argv; writes NOISE into writable streams; rc from a class table.

    pid points at a process group that cannot exist, so the timeout path's
    killpg cleanup takes its already-gone branch instead of signalling the
    test runner.
    """

    calls: list[list[str]] = []
    rc_by_command: dict[str, int] = {}
    noise: bytes = NOISE
    oc_never_returns = False
    _fake_pid = 4194304  # above the Linux pid ceiling; killpg must not find it

    def __init__(
        self, cmd: list[str], stdout: object = None, stderr: object = None, stdin: object = None,
        start_new_session: bool = False,
    ) -> None:
        type(self).calls.append(list(cmd))
        self._command = cmd[0]
        self.pid = type(self)._fake_pid + len(type(self).calls)
        self.stdout = None
        for stream in (stdout, stderr):
            if stream is not None and stream is not subprocess.PIPE:
                stream.write(type(self).noise)

    def wait(self, timeout: float | None = None) -> int:
        if timeout is not None and type(self).oc_never_returns and self._command == "oc":
            raise subprocess.TimeoutExpired(cmd="oc", timeout=timeout)
        return type(self).rc_by_command.get(self._command, 0)


class FailNTimesPopen(FakePopen):
    """oc fails for the first N waits, then everything succeeds."""

    oc_failures_left = 0

    def wait(self, timeout: float | None = None) -> int:
        if self._command == "oc" and type(self).oc_failures_left > 0:
            type(self).oc_failures_left -= 1
            return 1
        return 0


class RecordingTempfile:
    """mkstemp replacement that files into a scratch dir and remembers paths."""

    def __init__(self, scratch: Path) -> None:
        self.scratch = scratch
        self.created: list[Path] = []

    def mkstemp(self, prefix: str = "", suffix: str = "") -> tuple[int, str]:
        path = self.scratch / f"{prefix}{uuid.uuid4().hex}{suffix}"
        fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
        self.created.append(path)
        return fd, str(path)


class Harness:
    """Fakes Popen/sleep/mkstemp around one main() call."""

    def __init__(self, popen_cls: type[FakePopen] = FakePopen, rc_by_command: dict[str, int] | None = None) -> None:
        self.out = io.StringIO()
        self.err = io.StringIO()
        self.sleeps: list[int] = []
        self.tempfile = RecordingTempfile(Path.cwd())
        self._real_popen = load_img.subprocess.Popen
        self._real_time = load_img.time
        self._real_tempfile = load_img.tempfile
        popen_cls.calls = []
        popen_cls.rc_by_command = rc_by_command or {}
        load_img.subprocess.Popen = popen_cls  # type: ignore[assignment]
        load_img.time = types.SimpleNamespace(sleep=self.sleeps.append)
        load_img.tempfile = types.SimpleNamespace(mkstemp=self.tempfile.mkstemp)

    def __enter__(self) -> Harness:
        return self

    def __exit__(self, *_exc: object) -> None:
        load_img.subprocess.Popen = self._real_popen
        load_img.time = self._real_time
        load_img.tempfile = self._real_tempfile

    def run(self, *args: str) -> tuple[int, str, str]:
        with contextlib.redirect_stdout(self.out), contextlib.redirect_stderr(self.err):
            code = load_img.main(list(args))
        return code, self.out.getvalue(), self.err.getvalue()

    def leftovers(self) -> list[Path]:
        return [p for p in self.tempfile.created if p.exists()]


def test_transfer_command_shape() -> None:
    save, load = load_img.transfer_commands("localhost/component-2-pr:123", "node-a")
    _assert(save == SAVE_CMD, f"save argv: {save}")
    _assert(load == LOAD_CMD, f"load argv: {load}")


def test_success_first_try() -> None:
    with Harness() as h:
        code, out, err = h.run("localhost/component-2-pr:123", "node-a")
    _assert(code == 0, f"exit code {code}")
    _assert("Image loaded successfully on attempt 1." in out, out)
    _assert("attempt 1/3" in out, out)
    _assert(err == "", err)
    _assert(h.leftovers() == [], "transfer log not removed on success")


def test_retry_then_success_records_backoff() -> None:
    FailNTimesPopen.oc_failures_left = 2
    with Harness(popen_cls=FailNTimesPopen) as h:
        code, out, err = h.run("localhost/component-2-pr:123", "node-a")
    _assert(code == 0, f"exit code {code}")
    _assert("Image loaded successfully on attempt 3." in out, out)
    _assert(h.sleeps == [10, 20], f"backoff schedule: {h.sleeps}")
    _assert("attempt 1/3" in out and "attempt 3/3" in out, out)
    _assert(h.leftovers() == [], "transfer logs not removed on the success path")


def test_exhaustion_reports_reason_and_backoff() -> None:
    with Harness(rc_by_command={"oc": 1}) as h:
        code, out, err = h.run("img", "node-a", "--max-attempts", "3")
    _assert(code == 1, f"exit code {code}")
    _assert("ERROR: Failed to load image after 3 attempts (reason: unknown)." in err, err)
    _assert(h.sleeps == [10, 20], f"backoff schedule: {h.sleeps}")
    _assert("retrying in 10s" in out and "retrying in 20s" in out, out)
    _assert(h.leftovers() == [], "transfer log not removed after exhaustion")


def test_failure_tail_surfaced_and_sanitized() -> None:
    FakePopen.noise = HOSTNAME_NOISE
    try:
        with Harness(rc_by_command={"oc": 1}) as h:
            code, out, err = h.run("img", "node-a", "--max-attempts", "1")
    finally:
        FakePopen.noise = NOISE
    _assert(code == 1, f"exit code {code}")
    _assert("--- transfer log tail (attempt 1, last 20 lines) ---" in out, out)
    _assert("--- end of transfer log tail ---" in out, out)
    # Everything the No-Sensitive-Data check flags must be gone from the output.
    _assert("api.test-infra-cluster-v1234-vmaas.redhat.com" not in out, "hostname leaked")
    _assert("10.0.42.7" not in out, "IP leaked")
    _assert("https://" not in out, "URL leaked")
    _assert("<url>" in out and "<host>" in out and "<ip>" in out, f"sanitized tokens missing: {out}")


def test_retry_emits_workflow_warning_annotation() -> None:
    FailNTimesPopen.oc_failures_left = 1
    with Harness(popen_cls=FailNTimesPopen) as h:
        code, out, err = h.run("localhost/component-2-pr:123", "node-a")
    _assert(code == 0, f"exit code {code}")
    _assert("::warning::image load onto a cluster node failed (attempt 1/3, reason: unknown)" in out, out)


def test_attempt_wall_clock_kills_and_classifies_timeout() -> None:
    FakePopen.oc_never_returns = True
    try:
        with Harness() as h:
            code, out, err = h.run("img", "node-a", "--max-attempts", "1", "--attempt-timeout", "5")
    finally:
        FakePopen.oc_never_returns = False
    _assert(code == 1, f"exit code {code}")
    _assert("ERROR: Failed to load image after 1 attempts (reason: timeout)." in err, err)
    _assert("exceeded its 5s wall clock" in out or "exceeded its 5s wall clock" in err, out + err)
    _assert(h.leftovers() == [], "transfer log not removed after a wall-clock kill")


def test_classifier_tokens() -> None:
    rc_cases = [
        ("error: read tcp ... EOF", 1, "api-connection-eof"),
        ("net/http: TLS handshake timeout", 1, "tls-timeout"),
        ("dial tcp 1.2.3.4:6443: connection refused", 1, "connection-refused"),
        ("error: timed out waiting for the condition", 1, "timeout"),
        ("context deadline exceeded", 1, "timeout"),
        ("Error from server (Unauthorized)", 1, "auth-error"),
        ("something entirely different", 1, "unknown"),
        ("something entirely different", load_img.TIMED_OUT_RC, "timeout"),
    ]
    for log_text, rc, expected in rc_cases:
        got = load_img.classify_failure(log_text, rc)
        _assert(got == expected, f"rc={rc} {log_text!r} -> {got}, want {expected}")


def test_sanitize_for_output() -> None:
    text = "GET https://api.cluster.redhat.com:6443/x from host ip-10-0-42-7.redhat.com (10.0.42.7) tag localhost/component-2-pr:123"
    clean = load_img.sanitize_for_output(text)
    _assert("redhat.com" not in clean, clean)
    _assert("10.0.42.7" not in clean, clean)
    _assert("<url>" in clean and "<host>" in clean and "<ip>" in clean, clean)
    _assert("localhost/component-2-pr:123" in clean, "image tag over-sanitized")


def test_tail_of_takes_last_twenty_lines_and_handles_empty() -> None:
    lines = "\n".join(f"line {i}" for i in range(30))
    tail = load_img.tail_of(lines)
    _assert(tail.splitlines()[0] == "line 10", tail.splitlines()[:1])
    _assert(len(tail.splitlines()) == 20, f"len {len(tail.splitlines())}")
    _assert(load_img.tail_of("") == "", "empty log must not crash")


def test_attempt_count_validation() -> None:
    for good in ("1", "3", "10"):
        _assert(load_img.attempt_count(good) == int(good), good)
    for bad in ("0", "-1", "11", "abc", "08", "011", "3 ", "3.0"):
        try:
            load_img.attempt_count(bad)
        except Exception as exc:  # argparse.ArgumentTypeError subclasses Exception
            _assert("must be an integer between 1 and 10" in str(exc), str(exc))
        else:
            _assert(False, f"{bad!r} accepted")
    for good_timeout in ("1", "600", "1200"):
        _assert(load_img.attempt_timeout(good_timeout) == int(good_timeout), good_timeout)
    for bad_timeout in ("0", "-5", "abc", "1.5"):
        try:
            load_img.attempt_timeout(bad_timeout)
        except Exception as exc:
            _assert("must be a positive number of seconds" in str(exc), str(exc))
        else:
            _assert(False, f"{bad_timeout!r} accepted as attempt-timeout")


def test_missing_args_is_usage_error() -> None:
    try:
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            load_img.main([])
    except SystemExit as exc:
        _assert(exc.code == 2, f"exit {exc.code}")
    else:
        _assert(False, "missing args did not exit")


def test_bad_attempt_count_is_usage_error() -> None:
    try:
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            load_img.main(["img", "node-a", "--max-attempts", "11"])
    except SystemExit as exc:
        _assert(exc.code == 2, f"exit {exc.code}")
    else:
        _assert(False, "bad --max-attempts did not exit")


def test_success_output_carries_no_transfer_noise_or_node_name() -> None:
    with Harness() as h:
        code, out, err = h.run("localhost/component-2-pr:123", "node-a")
    _assert(code == 0, f"exit code {code}")
    _assert("sha256:0123456789abcdef" not in out, "raw log content leaked on success")
    _assert("node-a" not in out, "node name leaked on success")


def test_save_half_failure_fails_the_attempt() -> None:
    # oc succeeds but podman save fails: pipefail semantics must fail the attempt.
    with Harness(rc_by_command={"podman": 1}) as h:
        code, out, err = h.run("img", "node-a", "--max-attempts", "1")
    _assert(code == 1, f"exit code {code}")
    _assert("Failed to load image after 1 attempts" in err, err)


def test_both_halves_failing_exhausts_the_attempt() -> None:
    # The pipefail expression's rightmost-wins branch with both sides failing.
    with Harness(rc_by_command={"podman": 3, "oc": 7}) as h:
        code, out, err = h.run("img", "node-a", "--max-attempts", "1")
    _assert(code == 1, f"exit code {code}")
    _assert("Failed to load image after 1 attempts" in err, err)


def test_pipeline_argv_reaches_popen() -> None:
    with Harness() as h:
        h.run("localhost/component-2-pr:123", "node-a")
    _assert(FakePopen.calls[0] == SAVE_CMD, FakePopen.calls)
    _assert(FakePopen.calls[1] == LOAD_CMD, FakePopen.calls)


def main() -> None:
    test_transfer_command_shape()
    test_success_first_try()
    test_retry_then_success_records_backoff()
    test_exhaustion_reports_reason_and_backoff()
    test_failure_tail_surfaced_and_sanitized()
    test_retry_emits_workflow_warning_annotation()
    test_attempt_wall_clock_kills_and_classifies_timeout()
    test_classifier_tokens()
    test_sanitize_for_output()
    test_tail_of_takes_last_twenty_lines_and_handles_empty()
    test_attempt_count_validation()
    test_missing_args_is_usage_error()
    test_bad_attempt_count_is_usage_error()
    test_success_output_carries_no_transfer_noise_or_node_name()
    test_save_half_failure_fails_the_attempt()
    test_both_halves_failing_exhausts_the_attempt()
    test_pipeline_argv_reaches_popen()
    print("load_image_onto_node_test.py: ok")


if __name__ == "__main__":
    main()
