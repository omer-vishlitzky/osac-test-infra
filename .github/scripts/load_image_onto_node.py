#!/usr/bin/env python3
"""Load a locally-built container image onto a cluster node via oc debug.

On RHCOS, root podman and CRI-O share /var/lib/containers/storage, so
'podman load' via oc debug makes the image available to the kubelet. The API
server connection can drop with transient errors (EOF, TLS timeout,
connection refused) especially right after cluster boot, so a failed transfer
is retried with a growing backoff.

Each attempt is bounded by a wall clock (default 20 minutes, one run of
'oc debug' normally ends within 15): a hung transfer is killed and counted as
a failed attempt instead of blocking the job forever.

On failure the tail of the attempt's transfer log is surfaced, sanitized:
URLs, internal hostnames and IP addresses are replaced before printing. The
tail holds image layer digests and status lines; this script never prints
its environment.

Usage:
  load_image_onto_node.py <image-tag> <node-name> [--max-attempts N] [--attempt-timeout SECONDS]

Environment:
  KUBECONFIG  — path to the kubeconfig oc uses

Exit codes:
  0  — image loaded successfully
  1  — all attempts exhausted
  2  — usage error
"""
from __future__ import annotations

import argparse
import os
import re
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import BinaryIO, TextIO

LOG_TAIL_LINES = 20
DEFAULT_MAX_ATTEMPTS = 3
DEFAULT_ATTEMPT_TIMEOUT_SECONDS = 1200
INITIAL_BACKOFF_SECONDS = 10
# Canonical decimal integers 1-10 only: no leading zeros, no octal ambiguity.
ATTEMPT_COUNT_PATTERN = re.compile(r"(10|[1-9])\Z")
# What the sanitized tail never shows: full URLs, internal cluster hostnames,
# bare IP addresses. Image digests (sha256:hex) and image tags survive.
URL_PATTERN = re.compile(r"https?://\S+")
HOSTNAME_PATTERN = re.compile(r"(?<![\w.-])(?:[\w-]+\.)+(?:redhat\.com|internal|cluster\.local)(?![\w-])")
IP_PATTERN = re.compile(r"(?<![\d.])(?:\d{1,3}\.){3}\d{1,3}(?![\d.])")
TIMED_OUT_RC = 124  # the same value the timeout(1) CLI uses


def attempt_count(value: str) -> int:
    """argparse type for --max-attempts: canonical 1-10 or a usage error."""
    if not ATTEMPT_COUNT_PATTERN.fullmatch(value):
        raise argparse.ArgumentTypeError(f"must be an integer between 1 and 10 (got '{value}')")
    return int(value)


def attempt_timeout(value: str) -> int:
    """argparse type for --attempt-timeout: a positive number of seconds."""
    if not re.fullmatch(r"[0-9]+", value) or int(value) <= 0:
        raise argparse.ArgumentTypeError(f"must be a positive number of seconds (got '{value}')")
    return int(value)


def transfer_commands(image_tag: str, node_name: str) -> tuple[list[str], list[str]]:
    """The podman-save -> oc-debug pipeline, as argv lists."""
    save = ["podman", "save", image_tag]
    load = ["oc", "debug", f"node/{node_name}", "-t=false", "--", "chroot", "/host", "podman", "load"]
    return save, load


def sanitize_for_output(text: str) -> str:
    """Replace URLs, internal hostnames and IPs so the tail is safe to paste."""
    text = URL_PATTERN.sub("<url>", text)
    text = HOSTNAME_PATTERN.sub("<host>", text)
    return IP_PATTERN.sub("<ip>", text)


def _terminate_group(proc: subprocess.Popen[bytes]) -> None:
    """Kill a started-own-session child and its subprocess tree, loudly."""
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except ProcessLookupError:
        return  # already gone; nothing to kill
    except OSError as exc:
        print(f"EVIDENCE NOTE: killing {proc.args} failed: {exc}", file=sys.stderr)


def run_transfer(
    image_tag: str, node_name: str, log: BinaryIO, attempt_timeout_seconds: int
) -> int:
    """Run one transfer attempt, writing all output to ``log``.

    Both pipeline halves write into ``log`` directly; the only pipe is the
    image stream from podman save to oc debug, so the process cannot deadlock
    on its own diagnostics. The return value mirrors ``set -o pipefail``: the
    rightmost failing exit status, 0 only when both halves succeeded. When
    the attempt exceeds its wall clock, both halves' process groups are
    killed and TIMED_OUT_RC is returned.
    """
    save_cmd, load_cmd = transfer_commands(image_tag, node_name)
    save = subprocess.Popen(save_cmd, stdout=subprocess.PIPE, stderr=log, start_new_session=True)
    load = subprocess.Popen(load_cmd, stdin=save.stdout, stdout=log, stderr=log, start_new_session=True)
    if save.stdout is not None:
        # Let podman save see SIGPIPE if oc debug dies mid-stream, exactly
        # like the shell pipeline did.
        save.stdout.close()
    try:
        load_rc = load.wait(timeout=attempt_timeout_seconds)
    except subprocess.TimeoutExpired:
        _terminate_group(load)
        _terminate_group(save)
        load.wait()
        save.wait()
        log.write(
            (
                f"attempt exceeded its {attempt_timeout_seconds}s wall clock; "
                "the transfer was killed and counts as a failed attempt\n"
            ).encode()
        )
        return TIMED_OUT_RC
    save_rc = save.wait()
    return load_rc if load_rc != 0 else save_rc


def classify_failure(log_text: str, rc: int) -> str:
    """Fold a failed attempt's log into one fixed, non-sensitive token."""
    if rc == TIMED_OUT_RC:
        return "timeout"
    if "EOF" in log_text:
        return "api-connection-eof"
    if "TLS handshake timeout" in log_text:
        return "tls-timeout"
    if "connection refused" in log_text:
        return "connection-refused"
    # "timed out waiting for the condition" is oc debug's own timeout wording.
    if "timeout" in log_text or "timed out" in log_text or "deadline" in log_text:
        return "timeout"
    if "Unauthorized" in log_text or "Forbidden" in log_text:
        return "auth-error"
    return "unknown"


def tail_of(log_text: str) -> str:
    """The last LOG_TAIL_LINES lines of a transfer log."""
    return "\n".join(log_text.splitlines()[-LOG_TAIL_LINES:])


def load_image(
    image_tag: str,
    node_name: str,
    max_attempts: int,
    attempt_timeout_seconds: int,
    out: TextIO,
    err: TextIO,
) -> int:
    """Retry loop: attempt the transfer, surface the sanitized tail, back off, repeat."""
    attempt = 0
    delay = INITIAL_BACKOFF_SECONDS
    while True:
        attempt += 1
        print(f"Loading image onto cluster node (attempt {attempt}/{max_attempts})...", file=out)
        fd, log_name = tempfile.mkstemp(prefix="image-transfer-", suffix=".log")
        log_path = Path(log_name)
        try:
            with open(fd, "w+b") as log:
                rc = run_transfer(image_tag, node_name, log, attempt_timeout_seconds)
                log.seek(0)
                log_text = log.read().decode("utf-8", errors="replace")
        finally:
            log_path.unlink(missing_ok=True)

        if rc == 0:
            print(f"Image loaded successfully on attempt {attempt}.", file=out)
            return 0

        reason = classify_failure(log_text, rc)
        # A workflow annotation, not just a log line: a flapping host must be
        # visible even when a later attempt succeeds and the job goes green.
        print(
            f"::warning::image load onto a cluster node failed "
            f"(attempt {attempt}/{max_attempts}, reason: {reason})",
            file=out,
        )
        print(f"--- transfer log tail (attempt {attempt}, last {LOG_TAIL_LINES} lines) ---", file=out)
        print(sanitize_for_output(tail_of(log_text)), file=out)
        print("--- end of transfer log tail ---", file=out)

        if attempt >= max_attempts:
            print(
                f"ERROR: Failed to load image after {max_attempts} attempts (reason: {reason}).",
                file=err,
            )
            return 1

        print(f"Attempt {attempt} failed (reason: {reason}); retrying in {delay}s...", file=out)
        time.sleep(delay)
        delay *= 2


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="load_image_onto_node.py",
        description="Load a locally-built container image onto a cluster node via oc debug, with retries.",
    )
    parser.add_argument("image_tag", help="the image to load, e.g. localhost/component-2-pr:1234")
    parser.add_argument("node_name", help="the cluster node to load it onto")
    parser.add_argument(
        "--max-attempts",
        type=attempt_count,
        default=DEFAULT_MAX_ATTEMPTS,
        help=f"transfer attempts before giving up (default: {DEFAULT_MAX_ATTEMPTS})",
    )
    parser.add_argument(
        "--attempt-timeout",
        type=attempt_timeout,
        default=DEFAULT_ATTEMPT_TIMEOUT_SECONDS,
        help=f"wall clock per attempt in seconds; a hung transfer is killed (default: {DEFAULT_ATTEMPT_TIMEOUT_SECONDS})",
    )
    return parser


def main(argv: list[str]) -> int:
    """Entry point; returns the process exit code."""
    parser = build_parser()
    args = parser.parse_args(argv)
    return load_image(
        image_tag=args.image_tag,
        node_name=args.node_name,
        max_attempts=args.max_attempts,
        attempt_timeout_seconds=args.attempt_timeout,
        out=sys.stdout,
        err=sys.stderr,
    )


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
