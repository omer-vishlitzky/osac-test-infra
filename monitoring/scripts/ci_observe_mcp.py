"""ci-observe over MCP: typed questions about the E2E CI, answered with evidence.

An agent asks a question with every population dimension given (suite,
trigger, repository, window), the server asks the workflow exporter's JSON
API (http://127.0.0.1:9103), and the answer carries the evidence rows (at
most 20), the exact API URL, a Grafana URL with the same variables loaded,
the document's "about" row, and -- when the question cannot be answered --
the reason, plainly. Nothing is interpreted: a missing store, a window
beyond the retention or a GitHub refusal is returned as "not answerable"
with the cause, never as an empty success.

The server reads only the exporter API. No database file, no free-form
query, no second poller.

Authentication (anyone on the VPN with an enabled, GitHub-signed-in Grafana
user):
1. The MCP client starts the OAuth flow (POST /mcp without a token gets
   401 with the resource metadata URL, as the MCP spec requires).
2. /register accepts a public client with plain loopback redirect URIs
   (http://localhost or http://127.0.0.1, no user part, no backslash) and
   answers a client id that carries those URIs, signed with
   MCP_SESSION_SECRET: nothing is kept in memory, so a restart forgets no
   client. /authorize admits only a redirect URI the client registered
   (any port, as RFC 8252 asks for loopback) and sends the browser to
   GitHub every time -- GitHub's own session makes that one hop for a
   signed-in user. /oauth/callback exchanges the code and admits the
   GitHub login only when Grafana has an enabled user who signs in with
   GitHub under that login. /token returns the bearer token (PKCE S256
   required; the client id and redirect URI, when sent, must be the
   authorization's).
3. The token is an HMAC over login and expiry signed with
   MCP_SESSION_SECRET; it lives 90 days by default (MCP_TOKEN_SECONDS
   overrides that) and holds no scope: every tool may read everything the
   pages read. It serves only while Grafana admits its login: the
   admission is checked again at most ADMISSION_RECHECK_SECONDS after the
   last check, so disabling or removing the Grafana user ends the user's
   MCP access within minutes, and a Grafana that cannot answer refuses the
   call. A client that cannot run this flow -- a Slack or IDE bot --
   authenticates with the deployment's MCP_SERVICE_TOKEN instead: one
   shared, read-only identity compared in constant time. There is no
   browser session: a cookie on this host would be a bearer token every
   port of the host receives.

Limits: a request body is at most 1 MiB, a connection is dropped after 30
seconds of silence, at most 64 connections are served at once, and the
logins and codes in flight are bounded; past a bound the answer is an
error, never a silent drop.

Fail-fast configuration: every required variable is checked at startup and
a missing one stops the server with the full list, before it binds.

Run inside the exporter container image (see quadlet/ci-observe-mcp.container):

    MCP_GITHUB_CLIENT_ID=... MCP_GITHUB_CLIENT_SECRET=... \\
    MCP_GRAFANA_URL=https://osac-ci.redhat.com:3000 \\
    MCP_GRAFANA_SERVICE_TOKEN=... MCP_SESSION_SECRET=... \\
    MCP_EXTERNAL_URL=https://osac-ci.redhat.com:9445 \\
    python3 ci_observe_mcp.py

MCP_EXTERNAL_URL is the ORIGIN this server is published under. It is not on
the internet: Caddy serves it on a loopback-only listener (:9445) that the
VPN relay tunnels (see monitoring/vpn-relay-access.md), and the public :443
vhost answers 404 for its paths. The MCP endpoint is {MCP_EXTERNAL_URL}/mcp,
and the OAuth discovery documents sit at {MCP_EXTERNAL_URL}/.well-known/...
where the MCP spec's clients look for them. The GitHub OAuth app's callback
URL is {MCP_EXTERNAL_URL}/oauth/callback. The certificate is Grafana's relay
certificate (monitoring/scripts/trust-relay-certs.sh).
"""

from __future__ import annotations

import argparse
import base64
import binascii
import hashlib
import hmac
import json
import logging
import os
import re
import secrets
import sys
import threading
import time
import urllib.parse
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable

# The sibling modules this one imports are in this file's directory, which
# a plain import does not put on sys.path the way a package import would,
# so the directory goes first: the container serves everything from /app
# and the tests load each script from its path.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# The one true vocabulary is ci_observe_phases: the suites, triggers and
# the window parser come from there, so a value the pages know and a value
# the tools accept can never drift apart again.
import ci_observe_phases as phases
from ci_observe_phases import parse_end

import requests
import urllib3

# The Grafana check calls the internal-CA listener with verify=False (the
# cert is issued for the canonical hostname, not for 127.0.0.1); silence
# urllib3's per-call warning so the log carries logins, not TLS notices.
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

logger = logging.getLogger("ci_observe_mcp")

PROTOCOL_VERSIONS = ("2025-06-18", "2025-03-26")
SERVER_INFO = {"name": "ci-observe", "version": "1.0.0"}
# How long a bearer token lives. A token is read-only and covers every
# tool; it stops serving when Grafana stops admitting its login (see
# ADMISSION_RECHECK_SECONDS), and rotating MCP_SESSION_SECRET invalidates
# every token at once. MCP_TOKEN_SECONDS overrides the lifetime per
# deployment without a code change.
TOKEN_SECONDS = int(os.getenv("MCP_TOKEN_SECONDS", str(90 * 24 * 60 * 60)))
# The shared token a client that cannot run the browser OAuth flow uses (a
# Slack bot or an IDE integration). Set MCP_SERVICE_TOKEN to enable it; the
# floor below is what a random value should clear, not a strength claim.
SERVICE_TOKEN_MIN_CHARS = 32
SERVICE_LOGIN = "service"
CODE_SECONDS = 120
MAX_ROWS = 20
# How long one Grafana admission check of a login stands: a user disabled
# or removed in Grafana loses MCP access within this long, whatever the
# token's own lifetime.
ADMISSION_RECHECK_SECONDS = 300

# What every client is told at initialize (the MCP InitializeResult's
# instructions; clients may put it in the model's context): the evidence
# contract the answers are built for.
INSTRUCTIONS = """\
ci-observe answers questions about the OSAC E2E and integration suites' CI from its stores, as evidence.
Every answer carries its rows, the question they answer (population and window), notes, about,
grafana_url -- the Grafana page that shows the same rows over the same window -- and api_url, the
exporter document behind them (reachable on the monitoring host only).

1. Base every claim on a tool answer and cite it: the tool, its arguments and the row. Make no claim
   that no row supports.
2. not_answerable and notes are part of the answer: report them as they are. Never fill a gap with an
   estimate, another population's numbers or general knowledge.
3. Compare like with like: the same suite, trigger, repository and window. Answers that were cut say
   so (rows_total, next_page): read the rest before counting.
4. A root cause is a root-cause id with its evidence lines and source_url, the failing step's own log.
   same_root_cause answers same, different or partly only when every failed run on both sides holds an
   id; unknown means an id is missing, never a weak match.
5. Give the reader the grafana_url of every answer you rely on, so they can see it on the page."""
# The most runs one list_runs page may hold when the caller asks for more
# than MAX_ROWS: a population question over a week (152 failed runs) is a
# few pages, not eight.
RUNS_MAX_PAGE = 100

# What one unauthenticated caller may hold. A body is read before the 401
# (an unread body on a keep-alive connection becomes the next request's
# request line), so it is bounded first; a silent connection is dropped;
# the connections served at once and the logins and codes in flight are
# capped. Past a bound the answer says so.
MAX_BODY_BYTES = 1 << 20
SOCKET_TIMEOUT_SECONDS = 30
MAX_CONNECTIONS = 64
MAX_LOGINS_IN_FLIGHT = 500
MAX_CODES_IN_FLIGHT = 500
MAX_REDIRECT_URIS = 10

# The one true vocabulary is ci_observe_phases: the suites, triggers and
# the window parser come from there, asserted at import so a value the
# pages know and a value the tools accept can never drift apart again.
SUITES = phases.SUITES
# The triggers a tool may ask for. The integration suites of the Tests
# workflow are pull-request, merge-queue and push triggered, and the
# flake-detection campaigns are the only population "all" leaves out -- a
# hundred-plus repetitions of one fixed commit -- so "flake" is askable by
# name. "other" is every trigger the exporter files outside the named
# ones; a run nothing can select is a run no question can reach.
TRIGGERS = phases.TRIGGERS
REPOS = ("osac", "osac-test-infra")
RESULTS = ("success", "failure", "cancelled")
# The population values every insight tool takes: one suite, trigger or
# repository, or "all" -- what the across-runs pages open on, so an answer
# and the page its grafana_url opens can show the same population.
POPULATION = {"suite": ("all", *SUITES), "trigger": ("all", *TRIGGERS), "repo": ("all", *REPOS)}
POPULATION_WORDS = {"suite": "every suite", "trigger": "any trigger", "repo": "both repositories"}
# The trigger values, as a reader meets them: the GitHub enum stays the
# parameter, the answer spells out what it means -- presubmit, the merge
# queue, periodics -- so a population is never a word the reader has to
# look up.
TRIGGER_WORDS = {
    "pr": "pull requests (presubmit)",
    "merge_queue": "the merge queue",
    "scheduled": "periodics (scheduled)",
    "manual": "manual runs",
    "push": "pushes",
    "flake": "flake-detection campaigns",
    "other": "other triggers",
}

# What each tool's numbers count, one line per metric. The definition
# travels with the answer: a number without its definition asks the reader
# to guess what it included, and the model.md tables these lines come from
# are where they are maintained.
DEFINITIONS = {
    "suite_health": [
        "Pass rate: passed runs over the runs that ended in a result; cancelled runs are excluded from both sides.",
        "First-try pass rate: runs whose first attempt passed, over the runs that ended in a result.",
        "Runs re-run: runs with more than one attempt, over the runs that ended in a result.",
    ],
    "time_to_result": [
        "Time to result: from run creation to its conclusion, the median and p90 of the runs that ended in a result.",
        "Wait for a runner: from run creation to the first job starting.",
    ],
    "time_phases": [
        "Each phase spans its steps' start to end; a run that never reached a phase does not measure it.",
    ],
    "failure_causes": [
        "A cause is the phase of the first step that failed in a run; one run counts once.",
    ],
    "failure_signatures": [
        "A signature is the failed runs' own log lines with ids and numbers replaced; it is ranked by how much"
        " more of the window's failed runs show it than of its passing ones.",
    ],
    "root_causes": [
        "A root cause is one distinct failure fingerprint (rc-<scheme>.<tier>-<hash>), minted from the failing"
        " step's own job log; the pull requests it blocked are the ones it held in the queue.",
    ],
    "failing_tests": [
        "A test's failure rate is its failed runs over its runs that hold a recorded result in this window.",
    ],
    "flaky_tests": [
        "A flaky test passed and failed on the same commit: the code did not change between the two results.",
    ],
    "slowest_tests": [
        "A test's time is the median of its recorded durations in this window.",
    ],
    "waits": [
        "A wait is what a test's poll_until spans waited on, grouped by the resource kind it polled.",
    ],
    "test_history": [
        "One test's failure rate and durations over the window; its runs are the suite runs that hold a"
        " recorded result for it.",
    ],
    "failure_hosts": [
        "A host is the machine a fleet runner name points at; its pass rate is over the failed runs that name"
        " a runner.",
    ],
    "alerts_history": [
        "An episode is one alert alive from its active_since to the last poll that saw it; it counts when its"
        " lifetime overlaps the window.",
    ],
    "pull_request_stats": [
        "Ejection events: GitHub's own removed-from-merge-queue events in the window, the queue's bookkeeping"
        " removal at merge time excluded; every pull request with queue activity counts, however long ago it"
        " opened, and the reason classes name what the queue removed each entry for.",
        "Ejected and re-queued attempts: how the merged pull requests' whole stored queue history ended,"
        " however long ago those attempts ran.",
        "Lead time: opening to merge, of the merged pull requests.",
    ],
    "pull_requests": [
        "Each row is one pull request; its attempt counts cover its whole stored queue history, not only the"
        " window.",
    ],
    "list_runs": [
        "Each row is one workflow run's latest attempt; a merge-queue row's conclusion is the gate job's own,"
        " not the run-level cancellation GitHub shows.",
    ],
    "ci_queue": [
        "Zombies are queue entries older than the grace with no jobs ever created; they will never run, so"
        " they are named beside the queued count, not counted inside it.",
    ],
    "coverage_status": [
        "Data complete through: every run before that instant has this store's data, or does not produce"
        " it; a pending or terminal gap holds the watermark one second before it.",
        "Resolved complete through: a terminal gap counts as resolved; its count is shown beside it.",
        "proof_ok 0 means unverified: the proof failed, is older than 30 minutes, or does not exist. The"
        " last watermark values stay visible but are not a fresh timestamp.",
    ],
}
# A capture id names the suite whose artifact holds the run's JUnit file:
# the three E2E suites and the Tests workflow's four integration suites.
CAPTURE_ID_RULE = "^(" + "|".join(SUITES) + r")-(?:pr\d+|main)-\d+-a\d+$"
# A root-cause fingerprint id as the failures document's registry serves it:
# rc-<scheme>.<tier>-<16 hex> (see rc_fingerprint.py, the id's own module).
RC_ID_RULE = r"^rc-\d+\.\d+-[0-9a-f]{16}$"

# The window a tool may ask for, by where its answer lives: the suite-run
# archive and the pull requests are kept 90 days, the exporter's job
# history and the GitHub artifacts 30 days.
INSIGHT_MAX_DAYS = 90
RUNS_MAX_DAYS = 30
PRS_MAX_DAYS = 90


# -- configuration ----------------------------------------------------------------


@dataclass(frozen=True)
class Config:
    bind: str
    port: int
    exporter_url: str
    grafana_url: str          # the address browsers use for Grafana links
    grafana_api_url: str      # the address this server reads Grafana through; the
                              # VPN-only name does not resolve on the host, so this
                              # is the loopback listener by default of deployment
    external_url: str         # the origin this server is published under (https://host:3443)
    github_client_id: str
    github_client_secret: str
    grafana_service_token: str
    service_token: str        # empty disables the shared service-token login
    session_secret: str
    github_api_url: str
    grafana_verify_tls: bool

    REQUIRED = (
        "MCP_GITHUB_CLIENT_ID",
        "MCP_GITHUB_CLIENT_SECRET",
        "MCP_GRAFANA_URL",
        "MCP_GRAFANA_SERVICE_TOKEN",
        "MCP_SESSION_SECRET",
        "MCP_EXTERNAL_URL",
    )

    @classmethod
    def from_env(cls) -> Config:
        missing = [name for name in cls.REQUIRED if not os.getenv(name, "").strip()]
        if missing:
            raise SystemExit(
                "ci_observe_mcp.py refuses to start: "
                + ", ".join(missing)
                + " must be set (see the module docstring of monitoring/scripts/ci_observe_mcp.py)"
            )
        service_token = os.getenv("MCP_SERVICE_TOKEN", "").strip()
        if service_token and len(service_token) < SERVICE_TOKEN_MIN_CHARS:
            raise SystemExit(
                "ci_observe_mcp.py refuses to start: MCP_SERVICE_TOKEN must be at least "
                f"{SERVICE_TOKEN_MIN_CHARS} characters when set (got {len(service_token)})"
            )
        return cls(
            bind=os.getenv("MCP_BIND", "127.0.0.1"),
            port=int(os.getenv("MCP_PORT", "9105")),
            exporter_url=os.getenv("EXPORTER_URL", "http://127.0.0.1:9103").rstrip("/"),
            grafana_url=os.getenv("MCP_GRAFANA_URL").rstrip("/"),
            grafana_api_url=(os.getenv("MCP_GRAFANA_API_URL") or os.getenv("MCP_GRAFANA_URL", "")).rstrip("/"),
            external_url=os.getenv("MCP_EXTERNAL_URL").rstrip("/"),
            github_client_id=os.getenv("MCP_GITHUB_CLIENT_ID", ""),
            github_client_secret=os.getenv("MCP_GITHUB_CLIENT_SECRET", ""),
            grafana_service_token=os.getenv("MCP_GRAFANA_SERVICE_TOKEN", ""),
            service_token=service_token,
            session_secret=os.getenv("MCP_SESSION_SECRET", ""),
            github_api_url=os.getenv("MCP_GITHUB_API_URL", "https://api.github.com"),
            grafana_verify_tls=os.getenv("MCP_GRAFANA_TLS_VERIFY", "false").lower() == "true",
        )


# -- signed values: the browser session and the bearer token ----------------------


def _sign(secret: str, payload: str) -> str:
    return hmac.new(secret.encode(), payload.encode(), hashlib.sha256).hexdigest()


def mint_token(secret: str, login: str, now: float) -> str:
    expires = int(now + TOKEN_SECONDS)
    payload = f"{login}.{expires}"
    # The "token." prefix keeps the token's signature domain apart from
    # the client id's ("client."): a login literally named "client" would
    # otherwise sign a string read_client_id accepts.
    return f"{payload}.{_sign(secret, 'token.' + payload)}"


def read_token(secret: str, token: str, now: float) -> str | None:
    """The login a token carries, or None when it is malformed, forged or
    expired. None is also what an absent token is: the caller answers 401
    either way, with the reason in the log."""
    parts = token.split(".")
    if len(parts) != 3 or not parts[2]:
        return None
    login, expires, signature = parts
    if not login or not expires.isdigit():
        return None
    # The comparison runs on bytes: a non-ASCII signature (a header is
    # latin-1) would make compare_digest raise TypeError instead of
    # refusing the token.
    if not hmac.compare_digest(signature.encode(), _sign(secret, "token." + f"{login}.{expires}").encode()):
        return None
    if int(expires) < now:
        return None
    return login


def read_service_token(config: Config, presented: str) -> str | None:
    """The login a deployment's service token stands for, or None when the
    deployment sets none or this is not it.

    A Slack bot or an IDE integration cannot run the browser OAuth flow, so
    the deployment may pin one shared, read-only token in MCP_SERVICE_TOKEN.
    It is compared in constant time and admits the same tools as a logged-in
    user; rotating it is one .env edit and a restart."""
    if not config.service_token:
        return None
    if hmac.compare_digest(presented.encode(), config.service_token.encode()):
        return SERVICE_LOGIN
    return None


# -- the registered clients: signed, so nothing is kept -----------------------------

CLIENT_ID_PREFIX = "c1"


def loopback_redirect(uri: object) -> urllib.parse.SplitResult | None:
    """The parsed URI when it is a plain loopback http redirect, else None.

    Plain means what a browser and Python read alike: http to localhost or
    127.0.0.1, an optional port, no user part, no fragment, no whitespace
    and no backslash in any spelling. Python's parser reads
    http://evil.example\\@localhost/cb as host localhost; a browser goes to
    evil.example with the code."""
    if not isinstance(uri, str) or not uri or len(uri) > 2000:
        return None
    if any(char in uri for char in "\\ \t\r\n") or "%5c" in uri.lower():
        return None
    try:
        parsed = urllib.parse.urlsplit(uri)
        port = parsed.port
    except ValueError:
        return None
    if parsed.scheme != "http" or parsed.hostname not in ("localhost", "127.0.0.1"):
        return None
    if parsed.username is not None or parsed.password is not None or parsed.fragment:
        return None
    # A bare "#" is an empty fragment the parser drops; the code would be
    # appended after it, where the loopback server never sees it.
    if uri.rstrip().endswith("#"):
        return None
    if parsed.netloc.lower() != parsed.hostname + (f":{port}" if port is not None else ""):
        return None
    return parsed


def same_redirect(registered: str, requested: str) -> bool:
    """Whether a requested redirect is one the client registered. A loopback
    redirect may name any port (RFC 8252 7.3: the client binds an ephemeral
    one at login time); everything else must be the same."""
    mine, theirs = loopback_redirect(registered), loopback_redirect(requested)
    if mine is None or theirs is None:
        return False
    return (mine.scheme, mine.hostname, mine.path or "/", mine.query) == \
        (theirs.scheme, theirs.hostname, theirs.path or "/", theirs.query)


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def mint_client_id(secret: str, redirect_uris: list[str]) -> str:
    """A client id that carries the client's redirect URIs, signed: the
    registration survives restarts and costs no memory."""
    payload = _b64(json.dumps(redirect_uris, separators=(",", ":")).encode())
    return f"{CLIENT_ID_PREFIX}.{payload}.{_sign(secret, 'client.' + payload)}"


def read_client_id(secret: str, client_id: str) -> list[str] | None:
    """The redirect URIs a client id was registered with, or None when it
    is not one this server signed."""
    parts = (client_id or "").split(".")
    if len(parts) != 3 or parts[0] != CLIENT_ID_PREFIX:
        return None
    _, payload, signature = parts
    # Bytes: a non-ASCII signature would make compare_digest raise
    # TypeError instead of refusing the client id.
    if not hmac.compare_digest(signature.encode(), _sign(secret, "client." + payload).encode()):
        return None
    try:
        uris = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
    except (ValueError, binascii.Error):
        return None
    if not isinstance(uris, list) or not all(isinstance(uri, str) for uri in uris):
        return None
    return uris


# -- GitHub and Grafana ------------------------------------------------------------


class AuthError(Exception):
    """A refusal the browser or the client sees, with the reason."""


def github_login(config: Config, code: str) -> str:
    """The GitHub login behind an OAuth code."""
    try:
        answer = requests.post(
            "https://github.com/login/oauth/access_token",
            data={
                "client_id": config.github_client_id,
                "client_secret": config.github_client_secret,
                "code": code,
                "redirect_uri": f"{config.external_url}/oauth/callback",
            },
            headers={"Accept": "application/json"},
            timeout=15,
        )
        if not answer.ok:
            raise AuthError(f"GitHub would not exchange the login code: HTTP {answer.status_code}")
        body = answer.json()
    except ValueError:
        # First: requests' JSONDecodeError is a RequestException too, and an
        # answer that is not JSON is not a GitHub that cannot be reached.
        raise AuthError("GitHub answered its token exchange with something other than JSON") from None
    except requests.exceptions.RequestException as error:
        # A network blip mid-login is an error naming GitHub, never a
        # traceback that drops the connection; the login restarts from
        # /authorize either way.
        raise AuthError(f"GitHub could not be reached to exchange the login code: {error}") from error
    if not isinstance(body, dict):
        raise AuthError("GitHub answered its token exchange with JSON that is not an object")
    access_token = body.get("access_token")
    if not access_token:
        detail = body.get("error") or "no error named"
        description = body.get("error_description") or ""
        raise AuthError(f"GitHub refused the login code: {detail}. {description}".strip())
    try:
        who = requests.get(
            f"{config.github_api_url}/user",
            headers={"Authorization": f"Bearer {access_token}", "Accept": "application/vnd.github+json"},
            timeout=15,
        )
        if not who.ok:
            raise AuthError(f"GitHub would not say who logged in: HTTP {who.status_code}")
        found = who.json()
    except ValueError:
        raise AuthError("GitHub answered its user lookup with something other than JSON") from None
    except requests.exceptions.RequestException as error:
        raise AuthError(f"GitHub could not be reached to say who logged in: {error}") from error
    login = found.get("login") if isinstance(found, dict) else None
    if not login:
        raise AuthError("GitHub named no login")
    return login


def grafana_admission(config: Config, login: str) -> str:
    """Why Grafana does not admit this GitHub login, or "" when it does: the
    one gate to the data. Admitted is an org user with this login that is
    not disabled and signs in with GitHub -- a disabled user is someone
    whose access was taken away, and a local user who happens to share a
    GitHub account's name is not that account. Reads the org's user list
    (GET /api/org/users), which a service account with the Admin basic role
    may; the global user search needs a permission to grant, and
    /api/users/lookup is gone in Grafana 13 (404 for the server admin too),
    so neither is used. A Grafana that cannot be reached is an error naming
    the address, never a crash."""
    users = _grafana_org_users(config)
    matches = [user for user in users if isinstance(user, dict) and user.get("login") == login]
    if not matches:
        return f"the GitHub login {login} has no Grafana user on {config.grafana_url}; ask for one and log in again"
    user = matches[0]
    if user.get("isDisabled") is not False:
        if user.get("isDisabled") is True:
            return f"the Grafana user {login} on {config.grafana_url} is disabled"
        raise AuthError("Grafana's org user list does not say whether users are disabled (no isDisabled);"
                        " check MCP_GRAFANA_URL points at Grafana 10 or newer")
    labels = user.get("authLabels")
    # Grafana 13 leaves authLabels null for a user with no provider entry:
    # a present null is "signs in some other way" (the 403 below), not a
    # broken answer; a missing key or a non-list still is.
    if labels is None and "authLabels" in user:
        labels = []
    if not isinstance(labels, list):
        raise AuthError("Grafana's org user list does not say how users sign in (no authLabels);"
                        " check MCP_GRAFANA_URL points at Grafana 10 or newer")
    if not any(isinstance(label, str) and label.lower() == "github" for label in labels):
        return (f"the Grafana user {login} on {config.grafana_url} does not sign in with GitHub"
                f" ({', '.join(map(str, labels)) or 'a local password'}), so a GitHub login cannot stand for it")
    return ""


def _grafana_org_users(config: Config) -> list:
    """GET /api/org/users through the service account."""
    try:
        answer = requests.get(
            f"{config.grafana_api_url}/api/org/users",
            headers={"Authorization": f"Bearer {config.grafana_service_token}"},
            verify=config.grafana_verify_tls,
            timeout=15,
        )
    except requests.RequestException as error:
        raise AuthError(
            f"Grafana could not be reached at {config.grafana_api_url}: {error}. "
            "The VPN-only hostname does not resolve on the monitoring host; set "
            "MCP_GRAFANA_API_URL to an address the container can reach, such as "
            "https://127.0.0.1:3000."
        ) from error
    if answer.status_code == 200:
        try:
            users = answer.json()
        except ValueError:
            users = None
        if not isinstance(users, list):
            raise AuthError("Grafana answered its org user list with something other than a list;"
                            " check MCP_GRAFANA_URL")
        return users
    if answer.status_code in (401, 403):
        raise AuthError(
            f"Grafana refused the service account for the org user list: HTTP {answer.status_code}. "
            "Check MCP_GRAFANA_URL and MCP_GRAFANA_SERVICE_TOKEN; the service account needs the "
            "Admin basic role and nothing more."
        )
    raise AuthError(
        f"Grafana would not answer the org user list: HTTP {answer.status_code}; check MCP_GRAFANA_URL"
    )


# -- the exporter API --------------------------------------------------------------


class ExporterError(Exception):
    """The exporter did not answer; the question is not answerable."""


def fetch_json(config: Config, path: str) -> tuple[int, object]:
    # 300 s: the exporter's shared window parse (see ci_observe_insights'
    # FACTS_CACHE_SECONDS) costs a cold 30-day window more than a minute,
    # and since the parse is shared, the wait buys every later caller a
    # cache hit. A shorter read timeout turns that into a wrong
    # "not answerable" while the work is still being done once.
    try:
        answer = requests.get(f"{config.exporter_url}{path}", timeout=300)
    except requests.RequestException as error:
        raise ExporterError(f"the exporter at {config.exporter_url} did not answer: {error}") from error
    try:
        body = answer.json()
    except ValueError as error:
        raise ExporterError(f"the exporter answered HTTP {answer.status_code} with no JSON") from error
    return answer.status_code, body


# -- the tools ---------------------------------------------------------------------


@dataclass(frozen=True)
class Answer:
    question: str
    rows: list[dict]
    api_url: str
    grafana_url: str
    about: dict | None
    window: dict | None
    not_answerable: str
    notes: list[str]
    # How many rows the source held; rows is at most MAX_ROWS of them,
    # except pull_request_detail, whose one PR's history passes through
    # whole (bounded by its attempts, not by fleet size).
    rows_total: int = field(default=-1)
    # The arguments that ask for the next page of the same window, when
    # there is one: the same call with these added.
    next_page: dict | None = field(default=None)
    # same_root_cause only: same, different, partly or unknown, and each
    # side's failed runs with their ids or the reason they hold none. Empty
    # for every other tool, whose answer is its rows.
    verdict: str = field(default="")
    sides: dict | None = field(default=None)
    # What the numbers count, one line per metric: the definition travels
    # with the answer, so "what is the flake rate" never has to be guessed
    # from the numbers' names. Empty for the tools whose rows carry their
    # own meanings (the point tools and the fleet snapshots).
    definitions: list[str] = field(default_factory=list)

    def document(self) -> dict:
        document = {
            "question": self.question,
            "rows": self.rows,
            "rows_total": len(self.rows) if self.rows_total < 0 else self.rows_total,
            "api_url": self.api_url,
            "grafana_url": self.grafana_url,
            "about": self.about,
            "window": self.window,
            "not_answerable": self.not_answerable,
            "notes": self.notes,
            "definitions": self.definitions,
        }
        if self.verdict:
            document["verdict"] = self.verdict
        if self.sides is not None:
            document["sides"] = self.sides
        if self.next_page:
            document["next_page"] = self.next_page
        return document


class ToolError(Exception):
    """A bad argument: the agent must be told which one and what it may be."""


@dataclass(frozen=True)
class Tool:
    name: str
    description: str
    schema: dict
    handler: Callable[[Config, dict], Answer]


def _need_str(arguments: dict, name: str, allowed: tuple[str, ...]) -> str:
    value = arguments.get(name)
    if not isinstance(value, str) or not value:
        raise ToolError(f"{name} is required (one of: {', '.join(allowed)})")
    if value not in allowed:
        raise ToolError(f"{name} must be one of: {', '.join(allowed)}; got {value!r}")
    return value


def _need_int(arguments: dict, name: str, low: int, high: int) -> int:
    value = arguments.get(name)
    if isinstance(value, bool) or not isinstance(value, int):
        raise ToolError(f"{name} is required, an integer between {low} and {high}")
    if not low <= value <= high:
        raise ToolError(f"{name} must be between {low} and {high}; got {value}")
    return value


def _need_rc_id(arguments: dict) -> str:
    """The optional rc_id filter, validated: an id the registry's rows
    actually carry, never a near-miss that would read as no rows."""
    value = arguments.get("rc_id")
    if value is None or value == "":
        return ""
    if not isinstance(value, str) or not re.fullmatch(RC_ID_RULE, value):
        raise ToolError("rc_id must look like rc-1.2-0123456789abcdef"
                        " (rc-<scheme>.<tier>-<16 hex digits>);"
                        f" got {value!r}")
    return value


def _need_run_or_sha(arguments: dict, name: str) -> str:
    """One side of a same_root_cause comparison: a workflow run number or
    a 40-hex commit SHA, as the API reads it -- digits, or a lowercased
    SHA. An int run number is accepted alongside its string spelling."""
    value = arguments.get(name)
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        raise ToolError(f"{name} must be a workflow run number or a 40-hex commit SHA; got {value!r}")
    text = str(value).strip().lower()
    if re.fullmatch(r"[0-9a-f]{40}", text):
        return text
    if text.isascii() and text.isdigit() and 0 < len(text) <= 20:
        return text
    raise ToolError(f"{name} must be a workflow run number or a 40-hex commit SHA; got {value!r}")


def _need_end(arguments: dict, days: int, keep_days: int, store: str, now: datetime | None = None) -> str:
    """The optional window end as the API spells it ("" for now), refused
    unless it is a past moment whose window [end - days, end] lies inside
    the store's retention: a window the store no longer holds would be
    answered from the part it still holds, or as nothing."""
    value = arguments.get("end", "")
    if value in ("", None):
        return ""
    moment = parse_end(value.strip()) if isinstance(value, str) else None
    if moment is None:
        raise ToolError("end must be a UTC date (2026-11-01) or time (2026-11-01T12:00:00Z);"
                        f" got {value!r}")
    now = now or datetime.now(timezone.utc)
    if moment > now:
        raise ToolError(f"end {value!r} is in the future; leave it out for a window ending now")
    start = moment - timedelta(days=days)
    if now - start > timedelta(days=keep_days):
        raise ToolError(f"the window {start:%Y-%m-%d %H:%M} to {moment:%Y-%m-%d %H:%M} UTC starts before the"
                        f" {keep_days} days {store} keeps; move end forward or shorten days")
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def _capped(rows: list, what: str, order: str) -> tuple[list, list[str]]:
    """At most MAX_ROWS rows, and a note when there were more: a cut list
    must not read as the whole answer."""
    if len(rows) <= MAX_ROWS:
        return rows, []
    return rows[:MAX_ROWS], [f"showing {MAX_ROWS} of {len(rows)} {what} ({order}); narrow the question for the rest"]


def _grafana_vars(pop: dict) -> str:
    """The page variables of the answer's population and window: the page
    opens on the same runs the answer counted, a past window included (the
    across-runs pages' Ends box)."""
    params = [f"var-days={pop['days']}", f"var-suite={pop['suite']}",
              f"var-trigger={pop['trigger']}", f"var-repo={pop['repo']}"]
    if pop.get("end"):
        params.append(f"var-end={urllib.parse.quote(pop['end'])}")
    return "&".join(params)


def _population_question(kind: str, pop: dict, joiner: str = "of") -> str:
    end = f" ending {pop['end']}" if pop["end"] else ""
    suite = POPULATION_WORDS["suite"] if pop["suite"] == "all" else f"the {pop['suite']} suite"
    trigger = POPULATION_WORDS["trigger"] if pop["trigger"] == "all" else TRIGGER_WORDS[pop["trigger"]]
    repo = POPULATION_WORDS["repo"] if pop["repo"] == "all" else pop["repo"]
    return f"{kind} {joiner} {suite}'s runs started by {trigger} in {repo}, last {pop['days']} days{end}"


def _need_population(arguments: dict) -> dict:
    """The population and window every insight tool asks about: suite,
    trigger and repo (each one value or all), days and the optional end."""
    pop = {
        "suite": _need_str(arguments, "suite", POPULATION["suite"]),
        "trigger": _need_str(arguments, "trigger", POPULATION["trigger"]),
        "repo": _need_str(arguments, "repo", POPULATION["repo"]),
        "days": _need_int(arguments, "days", 1, INSIGHT_MAX_DAYS),
    }
    pop["end"] = _need_end(arguments, pop["days"], INSIGHT_MAX_DAYS, "the suite-run archive")
    return pop


def _population_schema() -> dict:
    """The schema properties of _need_population, one definition for every
    insight tool."""
    return {
        "suite": {"type": "string", "enum": list(POPULATION["suite"]),
                  "description": "One suite (vmaas, caas, bmaas, it-fulfillment, it-operator, it-bmf,"
                                 " it-caas), or all for every suite -- the pages' default."},
        "trigger": {"type": "string", "enum": list(POPULATION["trigger"]),
                    "description": "What started the runs, or all for any trigger -- the pages' default."},
        "repo": {"type": "string", "enum": list(POPULATION["repo"]),
                 "description": "The repository whose CI started the runs, or all for both -- the"
                                " pages' default."},
        "days": {"type": "integer", "minimum": 1, "maximum": INSIGHT_MAX_DAYS,
                 "description": "The window length in days (the archive keeps 90)."},
        "end": {"type": "string",
                "description": "Optional window end, a UTC date (2026-11-01) or time"
                               " (2026-11-01T12:00:00Z). Without it the window ends now. The"
                               " window must lie inside the archive's 90 days; the Grafana URL"
                               " opens the page on the same window."},
    }


def _insight_tool(name: str, description: str, kind: str,
                  row_source: Callable[[dict], list], page_uid: str, page_slug: str,
                  question: Callable[[dict], str]) -> Tool:
    """One tool over one insight document: the same population rules, its
    own rows and Grafana page."""

    def handler(config: Config, arguments: dict) -> Answer:
        pop = _need_population(arguments)
        status, document, api_url = _fetch_document(config, kind, pop)
        not_answerable = _refusals(status, document, kind)
        rows: list[dict] = []
        total = 0
        about = None
        window = None
        notes: list[str] = []
        if not not_answerable:
            every = [row for row in row_source(document) if isinstance(row, dict)]
            total = len(every)
            rows, cut = _capped(every, f"{name} rows", "in the document's order")
            about = (document.get("about") or [None])[0]
            window = (document.get("window") or [None])[0]
            notes = list(document.get("notes") or []) + cut
            if not rows:
                not_answerable = f"the {kind} document holds no {name} rows in this window"
        return Answer(
            question=question(pop),
            rows=rows,
            api_url=api_url,
            grafana_url=f"{config.grafana_url}/d/{page_uid}/{page_slug}?{_grafana_vars(pop)}",
            about=about,
            window=window,
            not_answerable=not_answerable,
            notes=notes,
            rows_total=total,
            definitions=DEFINITIONS.get(name, []),
        )

    return Tool(
        name=name,
        description=description,
        schema={
            "type": "object",
            "properties": _population_schema(),
            "required": ["suite", "trigger", "repo", "days"],
        },
        handler=handler,
    )


def _fetch_document(config: Config, kind: str, pop: dict,
                    extra: dict | None = None) -> tuple[int, dict, str]:
    """(status, document, api_url): the document of one population and
    window, and the exact URL it was read from -- the api_url an answer
    cites is the request that produced its rows."""
    params = dict(_insight_query_pairs(pop))
    params.update(extra or {})
    path = f"/api/ci-observe/{kind}?{urllib.parse.urlencode(params)}"
    status, body = fetch_json(config, path)
    if not isinstance(body, dict):
        raise ExporterError(f"the {kind} document is not an object")
    return status, body, f"{config.exporter_url}{path}"


def _insight_query_pairs(pop: dict) -> dict:
    params = {"days": str(pop["days"]), "suite": pop["suite"], "trigger": pop["trigger"],
              "repo": pop["repo"]}
    if pop["end"]:
        params["end"] = pop["end"]
    return params


def _refusals(status: int, document: dict, kind: str) -> str:
    """Why the document cannot be trusted, or '' when it can. The about row
    carries the stores' own missing data; a refusal here is transport."""
    if status != 200:
        error = document.get("error") if isinstance(document, dict) else None
        return f"the exporter answered HTTP {status} for the {kind} document" + (f": {error}" if error else "")
    if not isinstance(document, dict):
        return f"the {kind} document is not an object"
    return ""


def _rows_of(*keys: str) -> Callable[[dict], list]:
    """The first document key that holds a list of rows."""
    def pick(document: dict) -> list:
        for key in keys:
            rows = document.get(key)
            if isinstance(rows, list):
                return rows
        return []
    return pick


def _hosts_with_totals(document: dict) -> list:
    """The failure_hosts document's totals row first, then its host rows:
    the same headline-first shape as the fleet tools' runner totals, so the
    cut keeps the window's headline when the fleet outgrows a page. A
    window with no host rows holds totals of nothing (no run matched the
    population); that refuses the question -- an all-zero headline would
    read as 'nothing failed', and the empty case is 'no runs to count'."""
    totals = document.get("totals")
    hosts = _rows_of("hosts")(document)
    if not hosts:
        return []
    return ([dict(totals, totals=True)] if isinstance(totals, dict) else []) + hosts


def _failure_hosts(config: Config, arguments: dict) -> Answer:
    """The failure_hosts question in the insight tools' shape -- which
    suite, trigger, repository and window, the totals row first, the
    notes carried -- with its one fingerprint filter: rc_id narrows the
    document's rows to the failed runs holding that one root-cause
    id, the per-cause version of 'did the failures cluster on machines'.
    The id the store holds no failed run for is the document's own note,
    which becomes the reason, never an empty success."""
    pop = _need_population(arguments)
    rc_id = _need_rc_id(arguments)
    status, document, api_url = _fetch_document(config, "failure_hosts", pop,
                                                extra={"rc_id": rc_id} if rc_id else None)
    not_answerable = _refusals(status, document, "failure_hosts")
    rows: list[dict] = []
    total = 0
    about = None
    window = None
    notes: list[str] = []
    if not not_answerable:
        every = _hosts_with_totals(document)
        total = len(every)
        rows, cut = _capped(every, "failure_hosts rows", "in the document's order")
        about = (document.get("about") or [None])[0]
        window = (document.get("window") or [None])[0]
        notes = list(document.get("notes") or []) + cut
        if not rows:
            # Without rc_id an empty rows list means no run matched the
            # population at all. With it, the document names the id that
            # matched no failed run, and that note is the reason.
            not_answerable = "; ".join(notes) if rc_id and notes else \
                f"the failure_hosts document holds no failure_hosts rows in this window"
    return Answer(
        question=_population_question("Failure hosts", pop),
        rows=rows,
        api_url=api_url,
        grafana_url=(f"{config.grafana_url}/d/ci-observe-failures/ci-observe-e28094-why-runs-fail"
                     f"?{_grafana_vars(pop)}"),
        about=about,
        window=window,
        not_answerable=not_answerable,
        notes=notes,
        rows_total=total,
    )


TOOLS: list[Tool] = [
    _insight_tool(
        "suite_health",
        "Runs, pass rate and its change, typical and slow time to result, runner wait and the top"
        " failure cause, per suite. Ask this first for 'is the CI healthy'.",
        "health",
        _rows_of("suites"),
        "ci-observe-home", "ci-observe-e28094-overview",
        lambda pop: _population_question("Health", pop),
    ),
    _insight_tool(
        "failing_tests",
        "The tests that fail most in the window, with failure rate, flaky commits and the last error.",
        "failures",
        _rows_of("tests"),
        "ci-observe-failures", "ci-observe-e28094-why-runs-fail",
        lambda pop: _population_question("Failing tests", pop),
    ),
    _insight_tool(
        "flaky_tests",
        "The tests that passed and failed on the same commit in the window.",
        "failures",
        _rows_of("flaky"),
        "ci-observe-failures", "ci-observe-e28094-why-runs-fail",
        lambda pop: _population_question("Flaky tests", pop),
    ),
    _insight_tool(
        "failure_causes",
        "Why runs fail: causes and their counts, per phase of the first failed step. Each row"
        " carries rc_ids, its phase's root-cause fingerprints with their run counts (heaviest"
        " first): follow one with root_causes for what is failing and since when, or with"
        " failure_hosts and its rc_id for the machines that one cause lived on.",
        "failures",
        _rows_of("causes"),
        "ci-observe-failures", "ci-observe-e28094-why-runs-fail",
        lambda pop: _population_question("Failure causes", pop),
    ),
    Tool(
        name="failure_hosts",
        description="Which runner machines the window's failures lived on, one row per host: its"
                    " failed runs, its pass rate, one count per failure cause, and its share of the"
                    " window's failures. The host is the machine a fleet runner name points at (the"
                    " part before '-runner-': osac-13-runner-02 is host osac-13), not the runner"
                    " instance, because a sick machine shows up whatever runner on it took the job."
                    " Ask 'did the failures cluster on particular machines' here. An rc_id narrows"
                    " the rows to the failed runs holding that one root-cause id (from"
                    " failure_causes' rc_ids or from root_causes). The first row totals the window,"
                    " and rows with no runner recorded group under the empty host, named in the"
                    " notes. The Grafana URL opens Why runs fail on the same window, whose Failures by"
                    " host table shows the same rows.",
        schema={
            "type": "object",
            "properties": {
                **_population_schema(),
                "rc_id": {"type": "string", "pattern": RC_ID_RULE,
                          "description": "Optional: one root-cause id (e.g. rc-2.2-0123456789abcdef);"
                                         " the rows cover the failed runs holding it only"},
            },
            "required": ["suite", "trigger", "repo", "days"],
        },
        handler=_failure_hosts,
    ),
    _insight_tool(
        "failure_signatures",
        "Why runs fail, from the failed runs' own logs: error signatures (the message with ids and"
        " numbers replaced), how many failed and passing runs show each and what share of the"
        " window's indexed failed and passing runs that is, first and last seen, and example runs."
        " Ranked by the failed share minus the passing share (score): the comparison that"
        " separates a cause from noise every cluster logs, which counts alone cannot when most"
        " runs fail. Each row's logs_query is a LogQL query for the example runs' raw lines over"
        " logs_from to logs_to; the notes say how many of the window's runs were indexed.",
        "failures",
        _rows_of("signatures"),
        "ci-observe-failures", "ci-observe-e28094-why-runs-fail",
        lambda pop: _population_question("Failure signatures", pop),
    ),
    _insight_tool(
        "time_to_result",
        "Time to result (median, p90, mean), the runner wait and runner hours. Ask 'how long do runs"
        " take', 'is the suite slower than last week' or 'how long did the runner wait take' here.",
        "time",
        _rows_of("totals"),
        "ci-observe-time", "ci-observe-e28094-where-the-time-goes",
        lambda pop: _population_question("Time to result", pop),
    ),
    _insight_tool(
        "slowest_tests",
        "The tests that take the most time in the window. Ask 'which tests are slowest' or 'what is"
        " the slowest test of the suite' here.",
        "tests",
        _rows_of("tests"),
        "ci-observe-home", "ci-observe-e28094-overview",
        lambda pop: _population_question("Slowest tests", pop),
    ),
    _insight_tool(
        "time_phases",
        "Where a run's time goes, phase by phase (queue, setup, cluster, build, install, tests,"
        " teardown): each phase's median and mean per run and its share of the run, from the"
        " job and step timelines. Ask 'which phase is slow' or 'where does the run spend its"
        " time' here.",
        "time",
        _rows_of("phases"),
        "ci-observe-time", "ci-observe-e28094-where-the-time-goes",
        lambda pop: _population_question("Time per phase", pop),
    ),
    _insight_tool(
        "waits",
        "What the tests waited on the product for, from the in-test spans: each wait's resource"
        " kind and what it waited for, how often, and how long in total and per run. Ask 'what"
        " did the tests wait for' or 'what product resource slowed the suite' here.",
        "waits",
        _rows_of("waits"),
        "ci-observe-time", "ci-observe-e28094-where-the-time-goes",
        lambda pop: _population_question("Product waits", pop),
    ),
]


def _test_history(config: Config, arguments: dict) -> Answer:
    test = arguments.get("test")
    if not isinstance(test, str) or not test.strip():
        raise ToolError("test is required: a canonical test key"
                        " (tests.e2e.vmaas.sanity.test_vm::TestVm::test_create) or a unique substring")
    pop = _need_population(arguments)
    status, document, api_url = _fetch_document(config, "test", pop, extra={"test": test.strip()})
    not_answerable = _refusals(status, document, "test")
    rows = []
    notes = []
    total = 0
    if not not_answerable:
        summary = document.get("summary")
        runs = [run for run in (document.get("runs") if isinstance(document.get("runs"), list) else [])
                if isinstance(run, dict)]
        total = len(runs) + (1 if isinstance(summary, dict) else 0)
        # The summary row first, then the runs: the cut keeps the summary.
        shown, notes = _capped(([summary] if isinstance(summary, dict) else []) + runs, "rows (the summary and"
                               " the test's runs)", "the summary, then the runs newest first")
        rows = shown
        if not rows:
            not_answerable = f"no test matches {test!r} in this window"
    return Answer(
        question=_population_question(f"History of {test.strip()!r}", pop, joiner="in"),
        rows=rows,
        api_url=api_url,
        grafana_url=(f"{config.grafana_url}/d/ci-observe-test/ci-observe-e28094-test-history"
                     f"?var-test={urllib.parse.quote(test.strip())}&{_grafana_vars(pop)}"),
        about=(document.get("about") or [None])[0] if isinstance(document, dict) else None,
        window=(document.get("window") or [None])[0] if isinstance(document, dict) else None,
        not_answerable=not_answerable,
        notes=(list(document.get("notes") or []) if isinstance(document, dict) else []) + notes,
        rows_total=total,
    )


def _run_failed_tests(config: Config, arguments: dict) -> Answer:
    capture_id = arguments.get("capture_id")
    if not isinstance(capture_id, str) or not capture_id:
        raise ToolError("capture_id is required, e.g. vmaas-pr2527-44613752917-a1")
    if not re.match(CAPTURE_ID_RULE, capture_id):
        raise ToolError(f"capture_id must look like vmaas-main-41310072671-a1; got {capture_id!r}")
    status, body = fetch_json(config, f"/api/ci-observe/failed-tests?capture_id="
                                      f"{urllib.parse.quote(capture_id)}")
    rows = []
    not_answerable = ""
    notes = []
    total = 0
    if status == 200 and isinstance(body, dict):
        failed = [row for row in body.get("failed_tests") or [] if isinstance(row, dict)]
        # A run that failed before its tests answers with its indexed
        # error lines: "what failed in this run" has an answer even when
        # no test ever ran.
        lines = [row for row in body.get("error_lines") or [] if isinstance(row, dict)]
        notes = list(body.get("notes") or [])
        if failed:
            total = len(failed)
            rows, cut = _capped(failed, "failed tests", "in the junit.xml's order")
        else:
            total = len(lines)
            rows, cut = _capped(lines, "indexed error lines", "newest first")
        notes += cut
        if not rows:
            notes.append(f"the junit.xml of {capture_id} lists no failed test")
    elif isinstance(body, dict) and body.get("error"):
        not_answerable = f"{capture_id}: {body['error']}"
    else:
        not_answerable = f"{capture_id}: the exporter answered HTTP {status}"
    return Answer(
        question=f"The failed tests of {capture_id}",
        rows=rows,
        api_url=f"{config.exporter_url}/api/ci-observe/failed-tests?capture_id="
                f"{urllib.parse.quote(capture_id)}",
        grafana_url=(f"{config.grafana_url}/d/ci-observe-runs/ci-observe-e28094-e2e-run"
                     f"?var-capture_id={urllib.parse.quote(capture_id)}"),
        about=None,
        window=None,
        not_answerable=not_answerable,
        notes=notes,
        rows_total=total,
    )


def _list_runs(config: Config, arguments: dict) -> Answer:
    suite = _need_str(arguments, "suite", POPULATION["suite"])
    result = _need_str(arguments, "result", ("all", *RESULTS))
    repo = _need_str(arguments, "repo", POPULATION["repo"])
    days = _need_int(arguments, "days", 1, RUNS_MAX_DAYS)
    end = _need_end(arguments, days, RUNS_MAX_DAYS, "the job history")
    limit = _need_int(arguments, "limit", 1, RUNS_MAX_PAGE) if "limit" in arguments else MAX_ROWS
    before = arguments.get("before")
    if before is not None and (not isinstance(before, str) or not before.isascii() or not before.isdigit()
                               or len(before) > 20):
        raise ToolError("before must be the next_page.before of the previous answer: a run id, digits only")
    # All runs names its in-scope suites "core"; "all" there would add
    # suites ci-observe does not cover.
    table_suite = "core" if suite == "all" else suite
    params = {"days": str(days), "repo": repo, "suite": table_suite, "result": result, "limit": str(limit)}
    if before:
        # Keyset paging in the exporter: the runs older than this id, in
        # the same window. A page neither repeats nor skips a run.
        params["before"] = before
    described = (f"{'' if result == 'all' else result + ' '}runs of"
                 f" {'every in-scope suite' if suite == 'all' else 'the ' + suite + ' suite'}"
                 f" in {POPULATION_WORDS['repo'] if repo == 'all' else repo}")
    question = f"{described[0].upper()}{described[1:]}, last {days} days"
    window_to = parse_end(end) if end else datetime.now(timezone.utc)
    if end:
        # A window ending in the past: the runs of the week a regression
        # started, without paging past everything newer.
        params["end"] = end
        question = f"{described[0].upper()}{described[1:]}, the {days} days before {end}"
    status, body = fetch_json(config, f"/api/ci-observe/runs?{urllib.parse.urlencode(params)}")
    rows = []
    not_answerable = ""
    notes = []
    total = 0
    next_page = None
    if status == 200 and isinstance(body, dict):
        rows = [row for row in body.get("runs") or [] if isinstance(row, dict)][:limit]
        total = body.get("total") if isinstance(body.get("total"), int) else len(rows)
        cursor = body.get("next_before")
        if cursor and rows:
            next_page = {"before": str(cursor)}
            notes.append(f"this page holds {len(rows)} of the {total} runs in this window, newest first;"
                         f" the same call with before={cursor} returns the next page")
        if not rows:
            not_answerable = "no runs match in this window"
    else:
        not_answerable = f"the exporter answered HTTP {status} for the runs document"
    return Answer(
        question=question,
        rows=rows,
        api_url=f"{config.exporter_url}/api/ci-observe/runs?{urllib.parse.urlencode(params)}",
        grafana_url=(f"{config.grafana_url}/d/ci-observe-runs-home/ci-observe-e28094-runs"
                     f"?var-days={days}&var-repo={repo}&var-suite={table_suite}&var-result={result}"
                     + (f"&var-end={urllib.parse.quote(end)}" if end else "")),
        about=None,
        window={"window_from": (window_to - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "window_to": window_to.strftime("%Y-%m-%dT%H:%M:%SZ")},
        not_answerable=not_answerable,
        notes=notes,
        rows_total=total,
        next_page=next_page,
        definitions=DEFINITIONS["list_runs"],
    )


def _dict_rows(value: object) -> list[dict]:
    """A document field that holds one row or a list of rows, as rows."""
    if isinstance(value, dict):
        return [value]
    return [row for row in value if isinstance(row, dict)] if isinstance(value, list) else []


def _pull_request_stats(config: Config, arguments: dict, now: datetime | None = None) -> Answer:
    repo = _need_str(arguments, "repo", ("all", *REPOS))
    days = _need_int(arguments, "days", 1, PRS_MAX_DAYS)
    now = now or datetime.now(timezone.utc)
    end = _need_end(arguments, days, PRS_MAX_DAYS, "the pull request store", now)
    params = {"days": str(days), "repo": repo}
    if end:
        params["end"] = end
    status, body = fetch_json(config, f"/api/ci-observe/prs?{urllib.parse.urlencode(params)}")
    rows = []
    not_answerable = ""
    notes = []
    total = 0
    if status == 200 and isinstance(body, dict):
        # The document's kpis is its one row of headline numbers, a list of
        # one; the funnel follows it.
        every = _dict_rows(body.get("kpis")) + _dict_rows(body.get("funnel"))
        total = len(every)
        rows, notes = _capped(every, "rows (the headline numbers, then the funnel)", "in the document's order")
        if not rows:
            not_answerable = "the pull request store holds no rows in this window"
    else:
        not_answerable = f"the exporter answered HTTP {status} for the pull request document"
    window_to = parse_end(end) if end else now
    window_from = window_to - timedelta(days=days)
    whose = POPULATION_WORDS["repo"] if repo == "all" else repo
    question = (f"Pull request numbers of {whose}, last {days} days"
                + (f" ending {end}" if end else ""))
    return Answer(
        question=question,
        rows=rows,
        api_url=f"{config.exporter_url}/api/ci-observe/prs?{urllib.parse.urlencode(params)}",
        grafana_url=(f"{config.grafana_url}/d/ci-observe-pull-requests/ci-observe-e28094-pull-requests"
                     f"?var-days={days}&var-repo={repo}" + (f"&var-end={urllib.parse.quote(end)}" if end else "")),
        about=(body.get("about") or [None])[0] if isinstance(body, dict) else None,
        window={"window_from": window_from.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "window_to": window_to.strftime("%Y-%m-%dT%H:%M:%SZ")},
        not_answerable=not_answerable,
        notes=(list(body.get("notes") or []) if isinstance(body, dict) else []) + notes,
        rows_total=total,
        definitions=DEFINITIONS["pull_request_stats"],
    )


def _pull_request_key(row: dict) -> tuple[str, int]:
    """(moment, number): the pull_requests page order."""
    number = row.get("number")
    return _pull_request_moment(row), number if isinstance(number, int) and not isinstance(number, bool) else 0


def _pull_request_moment(row: dict) -> str:
    """The time the pull request index orders and windows a row by: when it
    merged, else when it closed, else when it opened."""
    return row.get("merged_at") or row.get("closed_at") or row.get("opened_at") or ""


def _pull_requests(config: Config, arguments: dict, now: datetime | None = None) -> Answer:
    """The window's pull requests as rows: number, title, author, when it
    merged, its queue attempts and ejections. This is the "what merged
    around the drop" tool -- the change list behind a pass-rate move."""
    repo = _need_str(arguments, "repo", ("all", *REPOS))
    days = _need_int(arguments, "days", 1, PRS_MAX_DAYS)
    state = arguments.get("state", "all")
    if not isinstance(state, str) or state not in ("all", "merged", "open", "closed"):
        raise ToolError("state must be all, merged, open or closed")
    now = now or datetime.now(timezone.utc)
    end = _need_end(arguments, days, PRS_MAX_DAYS, "the pull request store", now)
    before = arguments.get("before")
    cursor = None
    if before is not None:
        match = re.fullmatch(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z)\|(\d{1,9})", before) \
            if isinstance(before, str) else None
        if match is None:
            raise ToolError("before must be the next_page.before of the previous answer"
                            " (a moment and a number: 2026-11-06T12:00:00Z|2311)")
        cursor = (match.group(1), int(match.group(2)))
    window_to = parse_end(end) if end else now
    window_from = window_to - timedelta(days=days)
    # The exporter windows the index by the same moment and honors end, so
    # the document is exactly the window that was asked for.
    params = {"days": str(days), "repo": repo}
    if end:
        params["end"] = end
    whose = POPULATION_WORDS["repo"] if repo == "all" else repo
    question = (f"{state} pull requests of {whose}, last {days} days"
                + (f" ending {end}" if end else ""))
    notes = []
    next_page = None
    status, body = fetch_json(config, f"/api/ci-observe/prs?{urllib.parse.urlencode(params)}")
    rows = []
    total = 0
    not_answerable = ""
    if status == 200 and isinstance(body, dict):
        every = _dict_rows(body.get("pull_requests") or body.get("prs"))
        if state != "all":
            every = [row for row in every if (row.get("state") or "") == state]
        # Latest first, ties by number: the order a cursor pages through, so
        # a page neither repeats nor skips a pull request that shares its
        # moment with another, and the window stays the one asked for.
        every.sort(key=_pull_request_key, reverse=True)
        total = len(every)
        page = [row for row in every if cursor is None or _pull_request_key(row) < cursor]
        rows = page[:MAX_ROWS]
        if len(page) > MAX_ROWS:
            moment, number = _pull_request_key(rows[-1])
            next_page = {"before": f"{moment}|{number}"}
            notes.append(f"this page holds {len(rows)} of the {total} pull requests in the window, latest"
                         f" first; the same call with before={next_page['before']} returns the next page")
        if not rows:
            not_answerable = f"the pull request store holds no {state} pull requests of {whose} in this window"
    else:
        not_answerable = f"the exporter answered HTTP {status} for the pull request document"
    keep = ("number", "repo", "title", "author", "state", "opened_at", "merged_at", "closed_at",
            "merged_via", "merged_by",
            "queue_attempt_count", "ejected_attempt_count", "requeued_attempt_count", "url", "detail_url")
    rows = [{key: row.get(key) for key in keep if row.get(key) is not None} for row in rows]
    return Answer(
        question=question,
        rows=rows,
        api_url=f"{config.exporter_url}/api/ci-observe/prs?{urllib.parse.urlencode(params)}",
        grafana_url=(f"{config.grafana_url}/d/ci-observe-pull-requests/ci-observe-e28094-pull-requests"
                     f"?var-days={days}&var-repo={repo}" + (f"&var-end={urllib.parse.quote(end)}" if end else "")),
        about=(body.get("about") or [None])[0] if isinstance(body, dict) else None,
        window={"window_from": window_from.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "window_to": window_to.strftime("%Y-%m-%dT%H:%M:%SZ")},
        not_answerable=not_answerable,
        notes=notes + (list(body.get("notes") or []) if isinstance(body, dict) else []),
        rows_total=total,
        next_page=next_page,
        definitions=DEFINITIONS["pull_requests"],
    )


def _pull_request_detail(config: Config, arguments: dict) -> Answer:
    number = arguments.get("number")
    if isinstance(number, bool) or not isinstance(number, int) or number <= 0:
        raise ToolError("number is required, the pull request number as an integer")
    repo = _need_str(arguments, "repo", ("all", *REPOS))
    params = {"number": str(number), "repo": repo}
    status, body = fetch_json(config, f"/api/ci-observe/prs?{urllib.parse.urlencode(params)}")
    rows = []
    not_answerable = ""
    notes = []
    total = 0
    if status == 200 and isinstance(body, dict):
        every = _dict_rows(body.get("pr")) + _dict_rows(body.get("stages")) + _dict_rows(body.get("attempts"))
        total = len(every)
        # No MAX_ROWS cap here: this is one pull request's history, bounded
        # by its merge-queue attempts rather than by fleet size, and the
        # document carries all of them. A cap hid a PR's live 15th attempt
        # behind its stages -- exactly the row a merge-queue investigation
        # asks for -- and attempts come oldest first, so the cut always
        # dropped the newest ones.
        rows = every
        if not rows:
            not_answerable = f"pull request {repo}#{number} is not in the store"
    else:
        not_answerable = f"the exporter answered HTTP {status} for the pull request document"
    return Answer(
        question=f"The stages and queue attempts of {repo}#{number}",
        rows=rows,
        api_url=f"{config.exporter_url}/api/ci-observe/prs?{urllib.parse.urlencode(params)}",
        grafana_url=(f"{config.grafana_url}/d/ci-observe-pull-requests/ci-observe-e28094-pull-requests"
                     f"?var-pr_number={number}&var-repo={repo}"),
        about=None,
        window=None,
        not_answerable=not_answerable,
        notes=(list(body.get("notes") or []) if isinstance(body, dict) else []) + notes,
        rows_total=total,
    )


TOOLS.extend([
    Tool(
        name="test_history",
        description="One test over a window: failure rate, duration, its recent runs and where its"
                    " time goes.",
        schema={
            "type": "object",
            "properties": {
                "test": {"type": "string",
                         "description": "The canonical test key, or a substring unique in the window."},
                **_population_schema(),
            },
            "required": ["test", "suite", "trigger", "repo", "days"],
        },
        handler=_test_history,
    ),
    Tool(
        name="run_failed_tests",
        description="The failed tests of one recorded run, from its own junit.xml. The capture id is"
                    " the run page's key, e.g. vmaas-pr2527-44613752917-a1.",
        schema={
            "type": "object",
            "properties": {"capture_id": {"type": "string",
                                          "pattern": CAPTURE_ID_RULE,
                                          "description": "suite-(prN|main)-<run id>-a<attempt>"}},
            "required": ["capture_id"],
        },
        handler=_run_failed_tests,
    ),
    Tool(
        name="list_runs",
        description="The runs of one suite and result in a window, newest first (the job history"
                    " keeps 30 days). end moves the window into the past (a UTC date like"
                    " 2026-11-07 or time like 2026-11-07T12:00:00Z), so the runs of the week"
                    " something broke are one call instead of pages past everything newer; the"
                    " window must lie inside the 30 days. A window with more runs than a page"
                    " (limit, 20 by default, at most 100) answers with next_page: the same call"
                    " with its before returns the next page of the same window.",
        schema={
            "type": "object",
            "properties": {
                "suite": {"type": "string", "enum": list(POPULATION["suite"]),
                          "description": "One suite, or all for the seven in-scope suites; the"
                                         " netris and stretched suites ci-observe does not cover"
                                         " are left out (All runs' default)."},
                "result": {"type": "string", "enum": ["all", *RESULTS]},
                "repo": {"type": "string", "enum": list(POPULATION["repo"])},
                "days": {"type": "integer", "minimum": 1, "maximum": RUNS_MAX_DAYS},
                "end": {"type": "string",
                        "description": "window end: a UTC date (2026-11-07) or time (2026-11-07T12:00:00Z)"},
                "limit": {"type": "integer", "minimum": 1, "maximum": RUNS_MAX_PAGE,
                          "description": f"runs per page (default {MAX_ROWS})"},
                "before": {"type": "string",
                           "description": "the next page: next_page.before of the previous answer"},
            },
            "required": ["suite", "result", "repo", "days"],
        },
        handler=_list_runs,
    ),
    Tool(
        name="pull_request_stats",
        description="The pull request numbers of a window: lead times, review and queue medians,"
                    " ejections, reruns (the store keeps 90 days). end moves the window into the"
                    " past (a UTC date like 2026-11-06 or time like 2026-11-06T12:00:00Z), so the"
                    " pull-request funnel of the week a regression started is one call.",
        schema={
            "type": "object",
            "properties": {
                "repo": {"type": "string", "enum": ["all", *REPOS],
                         "description": "One repository, or all for both."},
                "days": {"type": "integer", "minimum": 1, "maximum": PRS_MAX_DAYS,
                         "description": "The window length in days."},
                "end": {"type": "string",
                        "description": "window end: a UTC date (2026-11-06) or time (2026-11-06T12:00:00Z)"},
            },
            "required": ["repo", "days"],
        },
        handler=_pull_request_stats,
    ),
    Tool(
        name="pull_requests",
        description="The pull requests of a window as rows, latest first: number, title, author, when"
                    " it merged, who merged it and how (merged_via: queue or person, merged_by: the GitHub"
                    " merger), queue attempts and ejections. The change list behind a pass-rate"
                    " move: ask 'which PRs merged in this window' here, then pull_request_detail on"
                    " the suspects. end moves the window into the past (a UTC date like 2026-11-06"
                    " or time like 2026-11-06T12:00:00Z), so the merges of the week a regression"
                    " started are one call. More than 20 answer with next_page: the same call with"
                    " its before returns the next page of the same window.",
        schema={
            "type": "object",
            "properties": {
                "repo": {"type": "string", "enum": ["all", *REPOS],
                         "description": "One repository, or all for both."},
                "days": {"type": "integer", "minimum": 1, "maximum": PRS_MAX_DAYS,
                         "description": "The window length in days."},
                "state": {"type": "string", "enum": ["all", "merged", "open", "closed"],
                          "description": "Which pull requests; all when left out."},
                "end": {"type": "string",
                        "description": "window end: a UTC date (2026-11-06) or time (2026-11-06T12:00:00Z)"},
                "before": {"type": "string",
                           "description": "the next page: next_page.before of the previous answer"},
            },
            "required": ["repo", "days"],
        },
        handler=_pull_requests,
    ),
    Tool(
        name="pull_request_detail",
        description="One pull request: its stages, every queue attempt and how each ended"
                    " (the answer carries the whole attempt list, however many), and for a merged"
                    " pull request who merged it and how (merged_via: queue or person, merged_by:"
                    " the GitHub merger).",
        schema={
            "type": "object",
            "properties": {
                "number": {"type": "integer", "description": "The pull request number."},
                "repo": {"type": "string", "enum": ["all", *REPOS],
                         "description": "One repository, or all to look in both."},
            },
            "required": ["number", "repo"],
        },
        handler=_pull_request_detail,
    ),
])

# -- the fleet tools -----------------------------------------------------------------
#
# Three snapshot questions with no arguments: the runner fleet, the machines
# it runs on, and the queue. They read the exporter's /api/fleet/* documents
# -- the fleet data no ci-observe page holds (it lives in the central
# Prometheus, and the CI Fleet dashboards read it through Grafana) -- point
# their Grafana URLs at the CI Fleet dashboards, and answer "not answerable"
# with the document's own reason when the exporter could not read Prometheus.


def _fleet_document(config: Config, path: str, kind: str) -> tuple[dict, str]:
    """(document, refusal): the fleet document and why it cannot be trusted
    when it cannot. The exporter answers 200 even for a Prometheus it could
    not read; the reason then rides the document's notes."""
    status, body = fetch_json(config, path)
    if status != 200 or not isinstance(body, dict):
        return {}, f"the exporter answered HTTP {status} for the fleet {kind} document"
    return body, ""


def _runner_status(config: Config, arguments: dict) -> Answer:
    body, refused = _fleet_document(config, "/api/fleet/runners", "runners")
    rows: list[dict] = []
    notes = list(body.get("notes") or [])
    total = 0
    not_answerable = refused
    if not refused:
        runners = [row for row in body.get("runners") or [] if isinstance(row, dict)]
        totals = body.get("totals")
        # The headline first, like the test history's summary row: the cut
        # keeps the totals when the fleet is bigger than a page.
        every = ([dict(totals, totals=True)] if isinstance(totals, dict) else []) + runners
        total = len(every)
        rows, cut = _capped(every, "runner rows", "the totals row, then the runners by name")
        notes += cut
        if not rows:
            not_answerable = "; ".join(notes) or "the fleet runners document holds no runners"
    return Answer(
        question="GitHub self-hosted runner status",
        rows=rows,
        api_url=f"{config.exporter_url}/api/fleet/runners",
        grafana_url=f"{config.grafana_url}/d/osac-runner-status/ci-fleet-e28094-runner-status",
        about=(body.get("about") or [None])[0],
        window=None,
        not_answerable=not_answerable,
        notes=notes,
        rows_total=total,
    )


def _runner_health(config: Config, arguments: dict) -> Answer:
    body, refused = _fleet_document(config, "/api/fleet/hosts", "hosts")
    rows: list[dict] = []
    notes = list(body.get("notes") or [])
    total = 0
    not_answerable = refused
    if not refused:
        hosts = [row for row in body.get("hosts") or [] if isinstance(row, dict)]
        total = len(hosts)
        rows, cut = _capped(hosts, "host rows", "the hosts by name")
        notes += cut
        if not rows:
            not_answerable = "; ".join(notes) or "the fleet hosts document holds no hosts"
    return Answer(
        question="Runner host health",
        rows=rows,
        api_url=f"{config.exporter_url}/api/fleet/hosts",
        grafana_url=f"{config.grafana_url}/d/osac-runner-health/ci-fleet-e28094-runner-health",
        about=(body.get("about") or [None])[0],
        window=None,
        not_answerable=not_answerable,
        notes=notes,
        rows_total=total,
    )


def _ci_queue(config: Config, arguments: dict) -> Answer:
    body, refused = _fleet_document(config, "/api/fleet/queue", "queue")
    entries_status, entries_body = fetch_json(config, "/api/ci-observe/prs?mode=queue")
    entries_refused = (
        ""
        if entries_status == 200 and isinstance(entries_body, dict)
        and isinstance(entries_body.get("queue"), list)
        else f"the exporter answered HTTP {entries_status} for the merge queue's entries"
    )
    rows: list[dict] = []
    notes = list(body.get("notes") or [])
    total = 0
    not_answerable = refused
    if not refused:
        rate_limit = body.get("rate_limit") if isinstance(body.get("rate_limit"), dict) else {}
        runners = body.get("runners") if isinstance(body.get("runners"), dict) else {}
        queued_by_repo = body.get("queued_by_repo") if isinstance(body.get("queued_by_repo"), dict) else {}
        zombie_by_repo = body.get("zombie_by_repo") if isinstance(body.get("zombie_by_repo"), dict) else {}
        in_progress_by_repo = (body.get("in_progress_by_repo")
                               if isinstance(body.get("in_progress_by_repo"), dict) else {})
        entries = (
            [dict(entry, queue_entry=True) for entry in (entries_body.get("queue") or [])]
            if not entries_refused else []
        )
        headline = {
            "queued_org": body.get("queued_org"),
            "zombie_org": body.get("zombie_org"),
            "in_progress_org": body.get("in_progress_org"),
            "queue_entries": len(entries) if not entries_refused else None,
            "actions_api_remaining": rate_limit.get("actions_api_remaining"),
            "runner_api_remaining": rate_limit.get("runner_api_remaining"),
            "runners_online": runners.get("online"),
            "runners_busy": runners.get("busy"),
        }
        per_repo = [
            {"repo": repo, "queued": queued_by_repo.get(repo), "zombie": zombie_by_repo.get(repo),
             "in_progress": in_progress_by_repo.get(repo)}
            for repo in sorted(set(queued_by_repo) | set(zombie_by_repo) | set(in_progress_by_repo))
        ]
        # An all-null headline means the document said why it holds no numbers
        # (a Prometheus the exporter could not read); nulls would read
        # as an empty -- and healthy -- queue.
        every = ([headline] if any(value is not None for value in headline.values()) else []) + per_repo + entries
        total = len(every)
        rows, cut = _capped(every, "rows (the queue headline, then one row per repository, then the "
                            "merge queue's entries)", "the headline, then the repositories by name")
        notes += cut
        zombies = body.get("zombie_org")
        if isinstance(zombies, int) and zombies > 0:
            # The one discrepancy an investigator will otherwise hit: this
            # answer's queued is smaller than GitHub's own status=queued
            # total, on purpose, and the reason belongs in the answer, not
            # only in the about row.
            notes.append(
                f"{zombies} zombie run(s) are excluded from 'queued': queued on GitHub for over the "
                "zombie grace with no jobs ever created (outage artifacts that will never run), so "
                "GitHub's own status=queued total still counts them. See the zombie columns, not a "
                "contradiction."
            )
        if entries_refused:
            # Never a silent zero: the entries could not be read, and that
            # is a gap, not an empty queue.
            notes.append(
                f"The merge queue's entries are unknown: {entries_refused}. The queued and "
                "in_progress numbers count workflow runs -- a different population, not the queue's "
                "membership."
            )
        elif entries:
            notes.append(
                "Two populations, both labeled: queued and in_progress count workflow runs; the "
                "queue_entries rows count the pull requests in the merge queue, from the store's "
                "add and removal events -- an entry is an open pull request whose last queue event "
                "is an add, as fresh as the last ten-minute pass."
            )
        if not rows:
            not_answerable = "; ".join(notes) or "the fleet queue document holds no numbers"
    return Answer(
        question="The CI queue and its capacity",
        rows=rows,
        api_url=f"{config.exporter_url}/api/fleet/queue",
        grafana_url=f"{config.grafana_url}/d/osac-workflow-metrics/ci-fleet-e28094-workflow-metrics",
        about=(body.get("about") or [None])[0],
        window=None,
        not_answerable=not_answerable,
        notes=notes,
        rows_total=total,
    )


TOOLS.extend([
    Tool(
        name="runner_status",
        description="The self-hosted runner fleet right now: the online/offline/busy/idle totals, then"
                    " one row per runner -- its name, os, org labels, online or offline, busy or idle."
                    " Ask 'is a runner free / are runners down' here; with ci_queue it tells a busy"
                    " fleet from a stuck queue.",
        schema={"type": "object", "properties": {}, "required": []},
        handler=_runner_status,
    ),
    Tool(
        name="runner_health",
        description="The runner machines right now, one row per host: up state, CPU, memory, load,"
                    " uptime, the / and /disk1 disks and the systemd services the CI depends on"
                    " (runner agents, the libvirt daemon, haproxy, podman), keyed by their full unit"
                    " names. Ask 'is a runner host sick' when runs fail on one machine or everything"
                    " on one host stalls at once.",
        schema={"type": "object", "properties": {}, "required": []},
        handler=_runner_health,
    ),
    Tool(
        name="ci_queue",
        description="The workflow queue, its capacity and its membership right now: queued and"
                    " in-progress runs org-wide and per repository, the merge queue's entries"
                    " (one row per open pull request whose last queue event is an add, from the"
                    " store's add and removal events -- GitHub has no API for the queue's"
                    " membership), the zombie runs queued excludes (stuck queue entries GitHub"
                    " never created jobs for, which will never run -- so this answer's queued can"
                    " honestly read less than GitHub's own totals), both GitHub API rate limits,"
                    " and how many runners are online and busy. The runs and the entries are two"
                    " populations, both labeled: an entry waiting for its batch has no queued run,"
                    " and a queued run is not a merge-queue entry. Ask 'why is nothing running'"
                    " here: a deep queue with idle runners, a deep queue with everything busy,"
                    " zombies making GitHub's queue look deep, and a spent rate limit each mean"
                    " something different.",
        schema={"type": "object", "properties": {}, "required": []},
        handler=_ci_queue,
    ),
])


# -- the alert record -----------------------------------------------------------------
#
# The one tool over the recorded alert episodes: "did an alert fire while
# this was failing". Prometheus answers only what is firing now, so a
# short-lived alert is invisible to a query an hour later; the recorder
# (ci_observe_alerts.py, minute cadence) keeps the episodes, and this tool
# answers windows from that record -- an episode counts when its lifetime
# overlaps the window, even when it started before the window opened.


def _time_range(days: int, end: str) -> str:
    """A CI Fleet page's time range for a window of `days` ending at `end`
    ("" for now)."""
    if not end:
        return f"from=now-{days}d&to=now"
    moment = datetime.strptime(end, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    start = moment - timedelta(days=days)
    return f"from={int(start.timestamp() * 1000)}&to={int(moment.timestamp() * 1000)}"


def _alerts_history(config: Config, arguments: dict) -> Answer:
    days = _need_int(arguments, "days", 1, INSIGHT_MAX_DAYS)
    end = _need_end(arguments, days, INSIGHT_MAX_DAYS, "the alert episode record")
    params = {"days": str(days)}
    question = f"Alert episodes overlapping the last {days} days"
    if end:
        params["end"] = end
        question = f"Alert episodes overlapping the {days} days before {end}"
    status, body = fetch_json(config, f"/api/ci-observe/alerts-history?{urllib.parse.urlencode(params)}")
    rows: list[dict] = []
    notes: list[str] = []
    not_answerable = ""
    total = 0
    about = None
    window = None
    if status == 200 and isinstance(body, dict):
        about = (body.get("about") or [None])[0]
        window = (body.get("window") or [None])[0]
        notes = list(body.get("notes") or [])
        episodes = [row for row in body.get("episodes") or [] if isinstance(row, dict)]
        counts = body.get("counts") if isinstance(body.get("counts"), dict) else {}
        # The headline first, like the runner totals row: the per-alertname
        # episode counts survive the cut when the window holds more
        # episodes than a page.
        every = ([dict(counts, episodes=len(episodes), totals=True)] if episodes else []) + episodes
        total = len(every)
        rows, cut = _capped(every, "rows (the episode counts per alert, then the episodes)",
                            "the counts, then the episodes newest first")
        notes += cut
        if not rows:
            not_answerable = "; ".join(notes) or "no alert episode overlaps this window"
    else:
        not_answerable = f"the exporter answered HTTP {status} for the alert history document"
    return Answer(
        question=question,
        rows=rows,
        api_url=f"{config.exporter_url}/api/ci-observe/alerts-history?{urllib.parse.urlencode(params)}",
        # The CI Fleet Health Overview lists the same episodes (Alert
        # episodes) over its time range: the same window, relative when it
        # ends now, in epoch milliseconds when it ends in the past.
        grafana_url=f"{config.grafana_url}/d/osac-ci-health/ci-fleet-e28094-health-overview?{_time_range(days, end)}",
        about=about,
        window=window,
        not_answerable=not_answerable,
        notes=notes,
        rows_total=total,
        definitions=DEFINITIONS["alerts_history"],
    )


TOOLS.extend([
    Tool(
        name="alerts_history",
        description="The alert episodes whose lifetime overlaps the window, from the record a"
                    " minute-cadence recorder keeps of every Prometheus alert the monitoring stack"
                    " fires (the record keeps 90 days). Each row is one episode: the alert's name,"
                    " the labels identifying what fired (the machine, the runner, the unit, the"
                    " severity), the state last observed, and when it was alive -- active_since is"
                    " when Prometheus saw it start, seen_until is the last poll that saw it alive"
                    " (not the resolve instant; an episode the last poll still saw reads 'firing"
                    " since'). Ask this when a window looks bad and you suspect the fleet --"
                    " 'did DiskAlmostFull or a queue alert fire on those days' -- because live"
                    " Prometheus cannot answer it: an alert that lives twenty minutes is gone from"
                    " the live API an hour later, and answering 'no alerts fired' from a coarse"
                    " query step is a sampling artifact this record exists to prevent. The first"
                    " row counts the episodes per alert name. The notes say when the recorder last"
                    " polled, so 'no episodes' never reads as 'recorder not running'. The Grafana"
                    " link opens the CI Fleet Health Overview, whose Alert episodes panel lists"
                    " the same episodes over the same window: Grafana shows the fleet, the record"
                    " holds the alerts.",
        schema={
            "type": "object",
            "properties": {
                "days": {"type": "integer", "minimum": 1, "maximum": INSIGHT_MAX_DAYS,
                         "description": "The window length in days (the record keeps 90)."},
                "end": {"type": "string",
                        "description": "Optional window end, a UTC date (2026-12-11) or time"
                                       " (2026-12-11T12:00:00Z). Without it the window ends now. An"
                                       " episode counts when it overlaps the window, whatever its own"
                                       " start. The window must lie inside the record's 90 days."},
            },
            "required": ["days"],
        },
        handler=_alerts_history,
    ),
])


# -- the root-cause fingerprint tools -------------------------------------------------
#
# Every failed run the logs pass could read carries a root-cause id: a hash
# over its failing step's phase and name and the error classes read from
# that step's own job-log lines (rc_fingerprint.py owns the rules). The
# failures document serves the registry built over the ids -- one row per
# failure with its counts, first and last seen over the whole store, hosts,
# the evidence lines and the failing step's log URL -- and the rc_rows
# lookup that resolves a run, or a commit's failed runs, to the ids they
# hold, or to why they hold none. root_causes renders the registry;
# same_root_cause compares two sides' ids and answers same, different or
# partly only when every failed run on both sides holds one.


def _lookup_label(value: str) -> str:
    """How one comparison side is named in the question and the notes: the
    run number a GitHub run URL carries, or the commit whose failed runs a
    SHA stands for."""
    return f"run {value}" if len(value) <= 20 else f"commit {value[:8]}..."


def _registry_rows(document: dict, ids: set[str]) -> tuple[list[dict], list[str]]:
    """The registry summaries of exactly these ids, in the document's own
    order (heaviest first), and a note for every id the document's registry
    holds no row for: that is missing data, so it is said, not skipped."""
    rows = [row for row in document.get("root_causes") or [] if isinstance(row, dict)]
    picked = [row for row in rows if row.get("rc_id") in ids]
    notes = [f"the failures document's registry holds no row for {rc_id}"
             for rc_id in sorted(ids - {row.get("rc_id") for row in picked})]
    return picked, notes


def _root_causes(config: Config, arguments: dict) -> Answer:
    """The root-cause registry of one window's failed runs: the failures
    document's root_causes rows passed through untouched, for the same
    population every insight tool takes, or picked down to one rc_id. An
    id of an earlier scheme answers with the ids its runs carry now."""
    pop = _need_population(arguments)
    rc_id = _need_rc_id(arguments)
    status, document, api_url = _fetch_document(config, "failures", pop,
                                                extra={"rc_id": rc_id} if rc_id else None)
    not_answerable = _refusals(status, document, "failures")
    rows: list[dict] = []
    total = 0
    about = None
    window = None
    notes: list[str] = []
    if not not_answerable:
        every = [row for row in document.get("root_causes") or [] if isinstance(row, dict)]
        notes = list(document.get("notes") or [])
        if rc_id:
            wanted = {rc_id}
            lookup = (document.get("rc_lookup") or [{}])[0]
            if not lookup.get("current") and lookup.get("replaced_by"):
                wanted = set(lookup["replaced_by"])
                notes.append(f"{rc_id} is an earlier scheme's id; the runs it named carry"
                             f" {', '.join(sorted(wanted))} now")
            every = [row for row in every if row.get("rc_id") in wanted]
        total = len(every)
        rows, cut = _capped(every, "root_causes rows", "heaviest first (the window's failed-run count)")
        about = (document.get("about") or [None])[0]
        window = (document.get("window") or [None])[0]
        notes += cut
        if not rows:
            not_answerable = (
                f"no failed run of this window holds {rc_id}" if rc_id
                else "no failed run of this window holds a root-cause id; the notes say why"
            )
    return Answer(
        question=_population_question("Root causes", pop),
        rows=rows,
        api_url=api_url,
        grafana_url=(f"{config.grafana_url}/d/ci-observe-failures/ci-observe-e28094-why-runs-fail"
                     f"?{_grafana_vars(pop)}"),
        about=about,
        window=window,
        not_answerable=not_answerable,
        notes=notes,
        rows_total=total,
    )


def _verdict(sides: dict[str, list[dict]]) -> tuple[str, list[str]]:
    """(verdict, notes) of two resolved sides. Every failed run on both
    sides must hold an id: otherwise the verdict is unknown, and the notes
    name each run without one and why. With every id known: same when the
    two sides hold the same ids, different when they share none, partly
    when they share some -- the notes name the shared and the rest."""
    unsigned = [(side, row) for side, rows in sides.items() for row in rows if not row.get("rc_id")]
    ids = {side: {row["rc_id"] for row in rows if row.get("rc_id")} for side, rows in sides.items()}
    shared = ids["x"] & ids["y"]
    if unsigned:
        notes = [f"{side}: run {row.get('run')} ({row.get('suite')}) holds no root-cause id:"
                 f" {row.get('reason') or row.get('status')}" for side, row in unsigned]
        if shared:
            notes.append(f"the runs that hold an id share {', '.join(sorted(shared))}; the verdict waits"
                         " for the others")
        return "unknown", notes
    if ids["x"] == ids["y"]:
        return "same", []
    if not shared:
        return "different", []
    parts = [f"shared: {', '.join(sorted(shared))}"]
    parts += [f"only {side}: {', '.join(sorted(ids[side] - shared))}" for side in ("x", "y") if ids[side] - shared]
    return "partly", ["; ".join(parts)]


def _same_root_cause(config: Config, arguments: dict, now: datetime | None = None) -> Answer:
    """Whether two failures are one failure. Each side is a workflow run
    number or a 40-hex SHA, resolved by the failures document over the
    asked window (the archive's whole 90 days by default) to its failed
    latest-attempt runs (a SHA: every failed run that tested it, any
    suite). The verdict compares the ids those runs hold (see _verdict);
    a side that is no failed run of the window is unknown, and neither
    side being one refuses the question."""
    x = _need_run_or_sha(arguments, "x")
    y = _need_run_or_sha(arguments, "y")
    now = now or datetime.now(timezone.utc)
    days = _need_int(arguments, "days", 1, INSIGHT_MAX_DAYS) if "days" in arguments else INSIGHT_MAX_DAYS
    end = _need_end(arguments, days, INSIGHT_MAX_DAYS, "the suite-run archive", now)
    pop = {"suite": "all", "trigger": "all", "repo": "all", "days": days, "end": end}
    window_words = f"the window of the {days} days ending {end or 'now'}"
    status, document, api_url = _fetch_document(config, "failures", pop, extra={"rc_x": x, "rc_y": y})
    not_answerable = _refusals(status, document, "failures")
    sides: dict[str, list[dict]] = {"x": [], "y": []}
    verdict = ""
    rows: list[dict] = []
    total = 0
    notes: list[str] = []
    if not not_answerable:
        notes = list(document.get("notes") or [])
        if document.get("rc_rows") is None:
            not_answerable = ("the failures document serves no root-cause lookup (rc_rows): this exporter"
                              f" predates it, so {_lookup_label(x)} and {_lookup_label(y)} cannot be compared")
        else:
            for row in document["rc_rows"]:
                if isinstance(row, dict) and row.get("lookup") in sides:
                    sides[row["lookup"]].append(row)
            if not sides["x"] and not sides["y"]:
                not_answerable = (f"neither {_lookup_label(x)} nor {_lookup_label(y)} is a failed"
                                  f" latest-attempt run of {window_words}")
            elif not sides["x"] or not sides["y"]:
                empty, value = ("x", x) if not sides["x"] else ("y", y)
                verdict = "unknown"
                notes.append(f"{empty} ({_lookup_label(value)}) is not a failed latest-attempt run of"
                             f" {window_words}, so it holds no root cause to compare")
            else:
                verdict, verdict_notes = _verdict(sides)
                notes += verdict_notes
        ids = {row["rc_id"] for side_rows in sides.values() for row in side_rows if row.get("rc_id")}
        if ids:
            summaries, missing = _registry_rows(document, ids)
            notes += missing
            total = len(summaries)
            rows, cut = _capped(summaries, "root_causes rows", "the registry's order (heaviest first)")
            notes += cut
    return Answer(
        question=(f"Whether {_lookup_label(x)} and {_lookup_label(y)} failed for the same root cause,"
                  f" over {window_words}"),
        rows=rows,
        api_url=api_url,
        grafana_url=(f"{config.grafana_url}/d/ci-observe-failures/ci-observe-e28094-why-runs-fail"
                     f"?{_grafana_vars(pop)}"),
        about=(document.get("about") or [None])[0],
        window=(document.get("window") or [None])[0],
        not_answerable=not_answerable,
        notes=notes,
        rows_total=total,
        verdict=verdict,
        sides={side: [{key: row.get(key) for key in ("run", "suite", "rc_id", "status", "reason")}
                      for row in side_rows] for side, side_rows in sides.items()},
    )


TOOLS.extend([
    Tool(
        name="root_causes",
        description="The root-cause ids of the window's failed runs, one row per distinct failure: its id"
                    " (rc-<scheme>.<tier>-<hash>), the failing step's phase and name, the error classes"
                    " and the evidence lines they were read from (the failing step's own job-log lines;"
                    " source_url opens that log), how many runs hold it in the whole store (count) and"
                    " in this window (current_count), when it was first and last seen, whether it is"
                    " still active, the runner hosts it failed on and what runs of the same commits did"
                    " on other hosts, the bundle signatures most of its runs show (context, not part of"
                    " the id), example runs and the pull requests it blocked. Ask 'what is failing and"
                    " since when' here: first_seen and last_seen span the whole store, not the window."
                    " A failed run whose job log could not be read, or whose failing step reported no"
                    " error beyond GitHub's exit message, holds no id; the notes count those runs and say"
                    " why. Same population rules as every insight tool; rc_id picks one id's row (an"
                    " earlier scheme's id answers with the ids its runs carry now).",
        schema={
            "type": "object",
            "properties": {
                **_population_schema(),
                "rc_id": {"type": "string", "pattern": RC_ID_RULE,
                          "description": "Optional: one root-cause id, e.g. rc-2.2-0123456789abcdef"},
            },
            "required": ["suite", "trigger", "repo", "days"],
        },
        handler=_root_causes,
    ),
    Tool(
        name="same_root_cause",
        description="Whether two failures are one failure: x and y are each a workflow run number or"
                    " a 40-hex commit SHA, and a SHA stands for its failed latest-attempt runs (any"
                    " suite) in the archive's 90 days. The verdict compares the root-cause ids the"
                    " sides' failed runs hold: same (the same ids), different (no id shared) or partly"
                    " (some shared; the notes list them). It is unknown when any failed run on either"
                    " side holds no id -- not read yet, or its log said nothing to compare -- and the"
                    " notes name each such run and why: nothing else stands in for a missing id. sides"
                    " lists every run with its id or its reason; the rows are the ids' registry rows,"
                    " evidence lines included, so a 'same' answer shows what the shared failure is.",
        schema={
            "type": "object",
            "properties": {
                "x": {"type": ["string", "integer"],
                      "description": "One side of the comparison: a workflow run number, or a 40-hex"
                                     " commit SHA standing for its failed latest-attempt runs."},
                "y": {"type": ["string", "integer"],
                      "description": "The other side: a workflow run number or a 40-hex commit SHA."},
                "days": {"type": "integer", "minimum": 1, "maximum": INSIGHT_MAX_DAYS,
                         "description": "The window the sides are resolved in (the archive's whole"
                                        f" {INSIGHT_MAX_DAYS} days by default)."},
                "end": {"type": "string",
                        "description": "window end: a UTC date (2026-11-06) or time (2026-11-06T12:00:00Z)"},
            },
            "required": ["x", "y"],
        },
        handler=_same_root_cause,
    ),
])

def _coverage_status(config: Config, arguments: dict) -> Answer:
    """The coverage watermarks, one row per store, and the overall run
    watermark in the about row. No population arguments: the ledger covers
    every in-scope run and pull request. A row whose proof failed or is
    older than 30 minutes reads unverified; its last values are not a fresh
    timestamp."""
    api_url = f"{config.exporter_url}/api/ci-observe/coverage"
    status, body = fetch_json(config, "/api/ci-observe/coverage")
    not_answerable = _refusals(status, body, "coverage")
    rows: list[dict] = []
    about: dict | None = None
    notes: list[str] = []
    if not not_answerable:
        stores = body.get("stores")
        rows = [row for row in body.get("store_rows") or [] if isinstance(row, dict)]
        if not rows and isinstance(stores, dict):
            rows = [
                dict(row, store=row.get("store", name))
                for name, row in stores.items() if isinstance(row, dict)
            ]
        overall = body.get("overall")
        if not isinstance(overall, dict):
            not_answerable = "the coverage document has no overall watermark row"
        elif not rows:
            not_answerable = "the coverage document holds no store rows"
        else:
            about = dict(overall)
            about["pending"] = list(body.get("pending") or [])
            about["terminal"] = list(body.get("terminal") or [])
            about["generated_at"] = body.get("generated_at")
            if isinstance(stores, dict) and isinstance(stores.get("pull_requests"), dict):
                about["pull_requests"] = stores["pull_requests"]
            if about.get("status") == "unverified" or about.get("proof_ok") == 0:
                notes.append(
                    "overall coverage is unverified: "
                    + (about.get("unverified_reason") or "no current proof")
                )
            for row in rows:
                if row.get("status") == "unverified" or row.get("proof_ok") == 0:
                    notes.append(
                        f"{row.get('store', 'store')}: unverified: "
                        + (row.get("unverified_reason") or "no current proof")
                    )
    return Answer(
        question=("Coverage watermarks: the last instant each store is proved complete through,"
                  " and every pending or terminal gap"),
        rows=rows,
        api_url=api_url,
        grafana_url=f"{config.grafana_url}/d/ci-observe-home/ci-observe-e28094-overview",
        about=about,
        window=None,
        not_answerable=not_answerable,
        notes=notes,
        rows_total=len(rows),
        definitions=DEFINITIONS.get("coverage_status", []),
    )


TOOLS.append(Tool(
    name="coverage_status",
    description=("Verified coverage watermarks for every store, the overall run watermark, and"
                 " the pending and terminal gaps with their reasons and next retry. No arguments."
                 " proof_ok 0 means unverified, never a fresh timestamp."),
    schema={"type": "object", "properties": {}, "required": []},
    handler=_coverage_status,
))


TOOL_BY_NAME = {tool.name: tool for tool in TOOLS}


def call_tool(config: Config, name: str, arguments: dict) -> dict:
    tool = TOOL_BY_NAME.get(name)
    if tool is None:
        raise ToolError(f"unknown tool {name!r}; call tools/list")
    if not isinstance(arguments, dict):
        raise ToolError("arguments must be an object")
    return tool.handler(config, arguments).document()


# -- JSON-RPC ----------------------------------------------------------------------


class JsonRpcError(Exception):
    def __init__(self, code: int, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


def handle_rpc(config: Config, payload: dict, now: float) -> tuple[HTTPStatus, dict | None]:
    """One JSON-RPC message. Notifications answer 202 with no body."""
    method = payload.get("method")
    if not isinstance(method, str):
        raise JsonRpcError(-32600, "the request names no method")
    message_id = payload.get("id")
    is_request = message_id is not None or "id" in payload

    def result(value: dict) -> tuple[HTTPStatus, dict | None]:
        if not is_request:
            return HTTPStatus.ACCEPTED, None
        return HTTPStatus.OK, {"jsonrpc": "2.0", "id": message_id, "result": value}

    params = payload.get("params") if isinstance(payload.get("params"), dict) else {}
    if method == "initialize":
        wanted = params.get("protocolVersion")
        version = wanted if wanted in PROTOCOL_VERSIONS else PROTOCOL_VERSIONS[0]
        return result({"protocolVersion": version, "capabilities": {"tools": {}},
                       "serverInfo": SERVER_INFO, "instructions": INSTRUCTIONS})
    if method == "ping":
        return result({})
    if method == "tools/list":
        return result({"tools": [{"name": tool.name, "description": tool.description,
                                  "inputSchema": tool.schema} for tool in TOOLS]})
    if method == "tools/call":
        try:
            answer = call_tool(config, params.get("name"), params.get("arguments") or {})
        except ToolError as error:
            if not is_request:
                return HTTPStatus.ACCEPTED, None
            return HTTPStatus.OK, {
                "jsonrpc": "2.0", "id": message_id,
                "result": {"content": [{"type": "text", "text": str(error)}],
                           "structuredContent": {"error": str(error), "rows": []},
                           "isError": True},
            }
        except ExporterError as error:
            if not is_request:
                return HTTPStatus.ACCEPTED, None
            return HTTPStatus.OK, {
                "jsonrpc": "2.0", "id": message_id,
                "result": {"content": [{"type": "text", "text": f"not answerable: {error}"}],
                           "structuredContent": {"error": str(error), "rows": []},
                           "isError": True},
            }
        except Exception as error:  # a defect here must be an answer, not a reset connection
            logger.exception("the tool %r failed", params.get("name"))
            if not is_request:
                return HTTPStatus.ACCEPTED, None
            return HTTPStatus.OK, {
                "jsonrpc": "2.0", "id": message_id,
                "result": {"content": [{"type": "text", "text": f"the server failed answering: {error!r}"}],
                           "structuredContent": {"error": f"the server failed answering: {error!r}",
                                                 "rows": []},
                           "isError": True},
            }
        return result({
            "content": [{"type": "text", "text": json.dumps(answer, indent=2)}],
            "structuredContent": answer,
        })
    if is_request:
        raise JsonRpcError(-32601, f"unknown method {method!r}")
    return HTTPStatus.ACCEPTED, None


# -- the logins and codes in flight (short-lived, in memory, bounded) ---------------

# Both maps are shared by the server's threads, so every read and write
# holds the lock; each is purged of expired entries when it grows, and a
# full map refuses a new entry instead of growing without bound.
_IN_FLIGHT_LOCK = threading.Lock()
CODES: dict[str, dict] = {}


def _purge(entries: dict[str, dict], now: float) -> None:
    for key in [key for key, entry in entries.items() if entry["expires"] < now]:
        entries.pop(key, None)


def mint_code(login: str, challenge: str, redirect_uri: str, client_id: str, now: float) -> str | None:
    """A one-use authorization code, or None when MAX_CODES_IN_FLIGHT are
    already waiting to be exchanged."""
    with _IN_FLIGHT_LOCK:
        _purge(CODES, now)
        if len(CODES) >= MAX_CODES_IN_FLIGHT:
            return None
        code = secrets.token_urlsafe(24)
        CODES[code] = {"login": login, "challenge": challenge, "redirect_uri": redirect_uri,
                       "client_id": client_id, "expires": now + CODE_SECONDS}
        return code


def take_code(code: str, now: float) -> dict | None:
    with _IN_FLIGHT_LOCK:
        entry = CODES.pop(code, None)
    if entry is None or entry["expires"] < now:
        return None
    return entry


# The logins in flight: /authorize sends GitHub a short random state and
# keeps the client's parameters (its id, redirect URI, PKCE challenge and
# state) here instead. Carrying them through GitHub's state -- a ~300
# character blob -- made GitHub mint codes it then refused at exchange
# (bad_verification_code, isolated by a controlled experiment: the same
# authorize with a short state exchanges fine), so the blob never leaves
# this process. Fifteen minutes of life; a restart forces a new login.
AUTHORIZES: dict[str, dict] = {}
AUTHORIZE_SECONDS = 15 * 60


def mint_authorize(redirect_uri: str, challenge: str, state: str, client_id: str, now: float) -> str | None:
    """The nonce GitHub carries as the state, or None when
    MAX_LOGINS_IN_FLIGHT logins are already waiting for GitHub."""
    with _IN_FLIGHT_LOCK:
        _purge(AUTHORIZES, now)
        if len(AUTHORIZES) >= MAX_LOGINS_IN_FLIGHT:
            return None
        nonce = secrets.token_urlsafe(16)
        AUTHORIZES[nonce] = {"redirect_uri": redirect_uri, "challenge": challenge, "state": state,
                             "client_id": client_id, "expires": now + AUTHORIZE_SECONDS}
        return nonce


def take_authorize(nonce: str, now: float) -> dict | None:
    with _IN_FLIGHT_LOCK:
        entry = AUTHORIZES.pop(nonce, None)
    if entry is None or entry["expires"] < now:
        return None
    return entry


# -- the HTTP server ----------------------------------------------------------------


def log_tool_call(login: str, payload: dict, answer: dict | None) -> None:
    """One line per tool call: who asked which tool with which arguments,
    and what the answer was (its row count, its verdict, why it was not
    answerable) -- so an investigation can be traced back to the answers it
    was built on."""
    params = payload.get("params") if isinstance(payload.get("params"), dict) else {}
    result = (answer or {}).get("result") or {}
    content = result.get("structuredContent") if isinstance(result.get("structuredContent"), dict) else {}
    logger.info("tool call %s", json.dumps({
        "login": login,
        "tool": params.get("name"),
        "arguments": params.get("arguments") or {},
        "rows_total": content.get("rows_total"),
        "verdict": content.get("verdict", ""),
        "not_answerable": content.get("not_answerable", ""),
        "error": bool(result.get("isError")),
    }, sort_keys=True)[:2000])


class McpState:
    """What the handler needs beyond the config. Nothing about clients is
    kept: a client id carries its registration (see mint_client_id)."""

    def __init__(self, config: Config):
        self.config = config
        # login -> (checked at, refusal): the last Grafana admission check
        # of each logged-in user (see admission).
        self.admissions: dict[str, tuple[float, str]] = {}
        self.lock = threading.Lock()

    def admission(self, login: str, now: float) -> str:
        """Why Grafana does not admit this login now, "" when it does, from
        a check at most ADMISSION_RECHECK_SECONDS old. A token outlives no
        Grafana user: disabling or removing the user ends its MCP access
        within the recheck. Raises AuthError when Grafana cannot answer --
        an unchecked token is refused, never served."""
        with self.lock:
            held = self.admissions.get(login)
        if held is not None and now - held[0] < ADMISSION_RECHECK_SECONDS:
            return held[1]
        refusal = grafana_admission(self.config, login)
        with self.lock:
            self.admissions[login] = (now, refusal)
        return refusal


class BodyRefused(Exception):
    """The request body was refused and answered; the connection closes."""


class McpHandler(BaseHTTPRequestHandler):
    state: McpState
    protocol_version = "HTTP/1.1"
    # A connection silent this long is dropped (StreamRequestHandler puts it
    # on the socket), so a slow or stalled client cannot hold a thread.
    timeout = SOCKET_TIMEOUT_SECONDS

    def log_message(self, fmt: str, *args) -> None:
        # The request line of /oauth/callback carries GitHub's login code:
        # log the path only.
        message = fmt % args
        if "/oauth/callback?" in message:
            message = re.sub(r"/oauth/callback\?\S*", "/oauth/callback?…", message)
        logger.info("%s %s", self.address_string(), message)

    # -- helpers ------------------------------------------------------------

    def _send(self, status: HTTPStatus, body: bytes, content_type: str,
              extra_headers: dict[str, str] | None = None) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        for name, value in (extra_headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)

    def _send_json(self, status: HTTPStatus, document: object,
                   extra_headers: dict[str, str] | None = None) -> None:
        self._send(status, json.dumps(document).encode(), "application/json", extra_headers)

    def _redirect(self, location: str) -> None:
        self.send_response(HTTPStatus.FOUND)
        self.send_header("Location", location)
        self.send_header("Content-Length", "0")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()

    def _external(self, path: str) -> str:
        return f"{self.state.config.external_url}{path}"

    def _body(self) -> bytes:
        """The request body, at most MAX_BODY_BYTES. A body of unknown or
        excessive length is answered (411, 400 or 413) and the connection
        closed, never read: it is how one unauthenticated caller would
        fill the server's memory or hold a thread."""
        if "chunked" in (self.headers.get("Transfer-Encoding") or "").lower():
            self._refuse(HTTPStatus.LENGTH_REQUIRED, "send a Content-Length, not a chunked body")
        raw = (self.headers.get("Content-Length") or "").strip()
        if not raw:
            return b""
        if not raw.isdigit():
            self._refuse(HTTPStatus.BAD_REQUEST, "Content-Length is not a number")
        try:
            length = int(raw)
        except ValueError:
            # isdigit() passes a 5000-digit number; int() refuses it.
            self._refuse(HTTPStatus.BAD_REQUEST, "Content-Length is not a length")
        if length > MAX_BODY_BYTES:
            self._refuse(HTTPStatus.REQUEST_ENTITY_TOO_LARGE, f"a request body is at most {MAX_BODY_BYTES} bytes")
        return self.rfile.read(length) if length else b""

    def _refuse(self, status: HTTPStatus, reason: str) -> None:
        self._send_json(status, {"error": reason}, {"Connection": "close"})
        raise BodyRefused(reason)

    # -- OAuth: the discovery documents and the token endpoint -------------

    def _well_known(self) -> None:
        config = self.state.config
        if urllib.parse.urlparse(self.path).path == "/.well-known/oauth-protected-resource":
            self._send_json(HTTPStatus.OK, {
                "resource": self._external("/mcp"),
                "authorization_servers": [config.external_url],
            })
            return
        self._send_json(HTTPStatus.OK, {
            "issuer": config.external_url,
            "authorization_endpoint": self._external("/authorize"),
            "token_endpoint": self._external("/token"),
            "registration_endpoint": self._external("/register"),
            "response_types_supported": ["code"],
            "grant_types_supported": ["authorization_code"],
            "token_endpoint_auth_methods_supported": ["none"],
            "code_challenge_methods_supported": ["S256"],
        })

    def _register(self) -> None:
        try:
            request = json.loads(self._body() or b"{}")
        except (ValueError, RecursionError):
            # RecursionError: a body of nested brackets is valid JSON shape
            # but unbounded depth.
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid_client_metadata"})
            return
        redirect_uris = request.get("redirect_uris") if isinstance(request, dict) else None
        if not isinstance(redirect_uris, list) or not redirect_uris:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid_redirect_uri",
                                                     "error_description": "redirect_uris is required"})
            return
        if len(redirect_uris) > MAX_REDIRECT_URIS or not all(loopback_redirect(uri) for uri in redirect_uris):
            self._send_json(HTTPStatus.BAD_REQUEST, {
                "error": "invalid_redirect_uri",
                "error_description": "only plain loopback http redirect URIs are accepted (http://localhost or"
                                     f" http://127.0.0.1, no user part or backslash), at most {MAX_REDIRECT_URIS}",
            })
            return
        client_id = mint_client_id(self.state.config.session_secret, redirect_uris)
        self._send_json(HTTPStatus.CREATED, {"client_id": client_id, "redirect_uris": redirect_uris,
                                             "token_endpoint_auth_method": "none"})

    def _authorize(self, now: float) -> None:
        config = self.state.config
        query = urllib.parse.parse_qs(self.path.split("?", 1)[1] if "?" in self.path else "")
        response_type = (query.get("response_type") or [""])[0]
        client_id = (query.get("client_id") or [""])[0]
        redirect_uri = (query.get("redirect_uri") or [""])[0]
        challenge = (query.get("code_challenge") or [""])[0]
        challenge_method = (query.get("code_challenge_method") or [""])[0]
        state = (query.get("state") or [""])[0]
        if response_type != "code":
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "unsupported_response_type"})
            return
        registered = read_client_id(config.session_secret, client_id)
        if registered is None:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid_client",
                                                     "error_description": "unknown client_id; register first"})
            return
        # Never redirect to an address the client did not register: an
        # authorization code sent elsewhere is a login handed to whoever
        # receives it.
        if not any(same_redirect(uri, redirect_uri) for uri in registered):
            self._send_json(HTTPStatus.BAD_REQUEST, {
                "error": "invalid_redirect_uri",
                "error_description": "redirect_uri is not one this client registered"})
            return
        if not challenge or challenge_method != "S256":
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid_request",
                                                     "error_description": "PKCE with S256 is required"})
            return
        # The client's parameters stay here (see AUTHORIZES); GitHub gets a
        # short nonce as the state. Every login goes through GitHub: its
        # session makes that one hop, and no cookie of ours stands for it.
        nonce = mint_authorize(redirect_uri, challenge, state, client_id, now)
        if nonce is None:
            self._send_json(HTTPStatus.SERVICE_UNAVAILABLE, {
                "error": "temporarily_unavailable",
                "error_description": f"{MAX_LOGINS_IN_FLIGHT} logins are already waiting for GitHub;"
                                     " try again in a few minutes"})
            return
        github = ("https://github.com/login/oauth/authorize?"
                  + urllib.parse.urlencode({
                      "client_id": config.github_client_id,
                      "redirect_uri": self._external("/oauth/callback"),
                      "scope": "read:user",
                      "state": nonce,
                  }))
        self._redirect(github)

    def _oauth_callback(self, now: float) -> None:
        config = self.state.config
        query = urllib.parse.parse_qs(self.path.split("?", 1)[1] if "?" in self.path else "")
        code = (query.get("code") or [""])[0]
        nonce = (query.get("state") or [""])[0]
        if not code or not nonce:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "the login was refused"})
            return
        entry = take_authorize(nonce, now)
        if entry is None:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "the login state was broken"})
            return
        try:
            login = github_login(config, code)
        except AuthError as error:
            logger.error("the GitHub login of the OAuth callback was refused: %s", error)
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(error)})
            return
        try:
            refusal = grafana_admission(config, login)
        except AuthError as error:
            logger.error("the Grafana check of the OAuth callback failed: %s", error)
            self._send_json(HTTPStatus.BAD_GATEWAY, {"error": str(error)})
            return
        if refusal:
            logger.warning("the login of %s was refused: %s", login, refusal)
            self._send_json(HTTPStatus.FORBIDDEN, {"error": refusal})
            return
        # Back to the client's redirect URI with a fresh authorization code.
        auth_code = mint_code(login, entry["challenge"], entry["redirect_uri"], entry["client_id"], now)
        if auth_code is None:
            self._send_json(HTTPStatus.SERVICE_UNAVAILABLE, {
                "error": f"{MAX_CODES_IN_FLIGHT} login codes are already waiting to be exchanged;"
                         " try again in a few minutes"})
            return
        redirect_uri = entry["redirect_uri"]
        target = f"{redirect_uri}{'&' if '?' in redirect_uri else '?'}code={urllib.parse.quote(auth_code)}"
        if entry["state"]:
            target += f"&state={urllib.parse.quote(entry['state'])}"
        self._redirect(target)

    def _token(self, now: float) -> None:
        config = self.state.config
        form = urllib.parse.parse_qs(self._body().decode("utf-8", "replace"))
        if (form.get("grant_type") or [""])[0] != "authorization_code":
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "unsupported_grant_type"})
            return
        code = (form.get("code") or [""])[0]
        verifier = (form.get("code_verifier") or [""])[0]
        entry = take_code(code, now)
        if entry is None:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid_grant",
                                                     "error_description": "the code is unknown or"
                                                     " older than two minutes"})
            return
        # Bytes: a non-ASCII challenge (stored from a query string) would
        # make compare_digest raise TypeError instead of refusing.
        if not secrets.compare_digest(_sha256_b64(verifier).encode(), entry["challenge"].encode()):
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid_grant",
                                                     "error_description": "the code verifier"
                                                     " does not match"})
            return
        # The exchange is the authorization's own client and redirect URI.
        # The client id is required: the client is public (no secret to
        # authenticate it), so its id is the only thing that names it
        # (RFC 6749 4.1.3 and OAuth 2.1 alike). The redirect URI is checked
        # when sent and may be left out: OAuth 2.1 (10.2), which MCP's
        # authorization builds on, drops it from the token request, since
        # PKCE binds the code to its client; a server MUST accept and
        # enforce it when a client sends it.
        sent_client = (form.get("client_id") or [""])[0]
        sent_redirect = (form.get("redirect_uri") or [""])[0]
        if sent_client != entry["client_id"] or (sent_redirect and sent_redirect != entry["redirect_uri"]):
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid_grant",
                                                     "error_description": "the code was issued to another"
                                                     " client or redirect URI"})
            return
        self._send_json(HTTPStatus.OK, {
            "access_token": mint_token(config.session_secret, entry["login"], now),
            "token_type": "Bearer",
            "expires_in": TOKEN_SECONDS,
        })

    def _mcp(self, now: float) -> None:
        config = self.state.config
        # Read the (bounded) body before any answer, the 401 included: on a
        # keep-alive connection an unread body becomes the next request's
        # request line, and the client's retry arrives as garbage (a 501
        # quoting the body). No body on GET.
        raw = self._body()
        header = self.headers.get("Authorization") or ""
        login = None
        session = False
        if header.startswith("Bearer "):
            presented = header[len("Bearer "):].strip()
            login = read_token(config.session_secret, presented, now)
            session = login is not None
            if login is None:
                login = read_service_token(config, presented)
        if session:
            # A login token is a Grafana user's: it serves only while
            # Grafana still admits the user (see McpState.admission).
            try:
                refusal = self.state.admission(login, now)
            except AuthError as error:
                logger.error("the Grafana access of %s could not be checked: %s", login, error)
                self._send_json(HTTPStatus.SERVICE_UNAVAILABLE,
                                {"error": f"your Grafana access could not be checked: {error}"})
                return
            if refusal:
                logger.warning("an MCP call of %s was refused: %s", login, refusal)
                self._send_json(HTTPStatus.FORBIDDEN, {"error": refusal})
                return
        if login is None:
            logger.warning("an MCP call without a valid token was refused")
            self._send_json(HTTPStatus.UNAUTHORIZED, {"error": "log in first"},
                            {"WWW-Authenticate": f'Bearer resource_metadata='
                                                 f'{self._external("/.well-known/oauth-protected-resource")}'})
            return
        if self.command != "POST":
            self._send_json(HTTPStatus.METHOD_NOT_ALLOWED, {"error": "the MCP endpoint answers POST"})
            return
        try:
            payload = json.loads(raw or b"")
        except (ValueError, RecursionError):
            # RecursionError: a body of nested brackets is valid JSON shape
            # but unbounded depth.
            self._send_json(HTTPStatus.BAD_REQUEST, {"jsonrpc": "2.0", "id": None,
                                                     "error": {"code": -32700, "message": "no JSON"}})
            return
        if not isinstance(payload, dict):
            self._send_json(HTTPStatus.BAD_REQUEST, {"jsonrpc": "2.0", "id": None,
                                                     "error": {"code": -32600,
                                                               "message": "not a JSON-RPC message"}})
            return
        try:
            status, answer = handle_rpc(config, payload, now)
            if payload.get("method") == "tools/call":
                log_tool_call(login, payload, answer)
        except JsonRpcError as error:
            self._send_json(HTTPStatus.BAD_REQUEST, {"jsonrpc": "2.0", "id": payload.get("id"),
                                                     "error": {"code": error.code,
                                                               "message": error.message}})
            return
        if answer is None:
            self._send(status, b"", "application/json")
        else:
            self._send_json(status, answer)

    # -- routing ---------------------------------------------------------------

    # The routes that read their own body; every other route's body is read
    # (bounded) and dropped first, so it cannot desynchronize a keep-alive
    # connection.
    READS_BODY = frozenset({"/mcp", "/register", "/token"})

    def _route(self, routes: dict[str, Callable[[float], None]]) -> None:
        path = urllib.parse.urlparse(self.path).path
        handler = routes.get(path)
        try:
            if handler is None or path not in self.READS_BODY:
                self._body()
            if handler is None:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": f"no {path} here"})
            else:
                handler(time.time())
        except BodyRefused:
            return

    def _no_sessions(self, now: float) -> None:
        self._body()
        self._send_json(HTTPStatus.METHOD_NOT_ALLOWED, {"error": "sessions are not stored"})

    def do_GET(self) -> None:
        self._route({
            "/.well-known/oauth-protected-resource": lambda now: self._well_known(),
            "/.well-known/oauth-authorization-server": lambda now: self._well_known(),
            "/authorize": self._authorize,
            "/oauth/callback": self._oauth_callback,
            "/healthz": lambda now: self._send_json(HTTPStatus.OK, {"ok": True}),
            "/mcp": self._mcp,
        })

    def do_POST(self) -> None:
        self._route({
            "/register": lambda now: self._register(),
            "/token": self._token,
            "/mcp": self._mcp,
        })

    def do_DELETE(self) -> None:
        self._route({"/mcp": self._no_sessions})


class McpServer(ThreadingHTTPServer):
    """A thread per connection, at most MAX_CONNECTIONS at once: past that
    a connection is closed at once and logged, not queued."""

    daemon_threads = True

    def __init__(self, address, handler, limit: int = MAX_CONNECTIONS):
        super().__init__(address, handler)
        self._slots = threading.BoundedSemaphore(limit)

    def process_request(self, request, client_address) -> None:
        if not self._slots.acquire(blocking=False):
            logger.warning("refused a connection from %s: %d are already open", client_address[0],
                           MAX_CONNECTIONS)
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except Exception:
            self._slots.release()
            raise

    def process_request_thread(self, request, client_address) -> None:
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._slots.release()


def _sha256_b64(verifier: str) -> str:
    """The S256 code challenge of a verifier, base64url without padding."""
    return base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()


def serve(config: Config) -> None:
    state = McpState(config)
    McpHandler.state = state
    server = McpServer((config.bind, config.port), McpHandler)
    logger.info("ci-observe MCP server on http://%s:%d (external %s), reading %s",
                config.bind, config.port, config.external_url, config.exporter_url)
    server.serve_forever()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="The ci-observe MCP server")
    parser.add_argument("--check-config", action="store_true",
                        help="validate the configuration and exit")
    args = parser.parse_args(argv)
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO").upper(),
                        format="%(asctime)s %(levelname)s %(message)s")
    config = Config.from_env()
    if args.check_config:
        logger.info("configuration is complete: %s", config.external_url)
        return 0
    serve(config)
    return 0


if __name__ == "__main__":
    sys.exit(main())
