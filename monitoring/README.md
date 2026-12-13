# OSAC CI Monitoring Stack

Prometheus + Grafana + Alertmanager monitoring for the OSAC e2e CI fleet:
GitHub Actions runner health, workflow queue depth/history, and per-machine
service health (libvirt, haproxy, podman, runner agents).

Assumes each machine (central and agents) is already set up per
[`docs/new-ci-machine-setup.md`](../docs/new-ci-machine-setup.md) — this
document only covers the monitoring layer on top of that base.

## Architecture

One **central** machine runs the full stack (Prometheus, Grafana,
Alertmanager, plus two GitHub-API exporters). Every other CI machine
(**agent**) runs only `node_exporter`, `haproxy-exporter`, and a small
textfile collector, and is reached over an SSH tunnel initiated *from* the
central machine — agents never need to expose a port publicly.

```
                              central machine (osac-ci-1)
                              ============================
                              Grafana :3000  (HTTPS, GitHub OAuth)
                                  | queries
                                  v
                              Prometheus :9091 <---- alert-rules.yml
                                  |                       |
                                  | fires alerts          v
                                  +---------------> Alertmanager :9093 ---> Slack (#osac-ci)
                                  |
                                  | scrapes
          +---------------------+---------------------+---------------------+
          |                     |                     |                     |
          v                     v                     v                     v
    node_exporter        org-runner-exporter    workflow-exporter     node_exporter (remote,
    :9100 (local)        :9102 (GitHub API)     :9103 (GitHub API)    via SSH tunnel below)
                                                                              |
                    monitoring-tunnel@<host>--<port>.service:                |
                    ssh -L 127.0.0.1:<port>:127.0.0.1:9100 \
                        -L 127.0.0.1:<port+1>:127.0.0.1:9104 github-runner@<host>
                                                                              |
                  +---------------------------------+---------------------------------+
                  |                                                                   |
          agent machine (osac-3)                                          agent machine (osac-N)
          ========================                                        ========================
          node_exporter :9100                                              node_exporter :9100
          haproxy_exporter :9104                                           haproxy_exporter :9104
          service-health-textfile.timer (30s)                              service-health-textfile.timer (30s)
```

Every machine, central and agent alike, also runs `haproxy-exporter`
(request rate / backend health / error rate, via HAProxy's Unix stats
socket -- see OSAC-2206) and `service-health-textfile.timer`, which writes
`osac_service_active{unit=...}` gauges for services `node_exporter`'s
built-in collectors can't see in this rootless setup: `haproxy.service`,
`podman.socket`, `libvirtd`/`virtqemud` (checked via socket units, since
both are socket-activated), and any `actions.runner.*` GitHub runner agent
units on that host.

## What counts as an "e2e" run

The `workflow-exporter` puts every run in a category (`e2e`, `ci`, `lint`,
`automation`, ...), mostly by the workflow name. The pull-request flow
(`e2e-pr.yml`, `e2e-queue.yml`, `e2e-review-relay.yml`, `e2e-comment.yml`, shared from `osac-ci`) is
the exception: one run of it holds a few seconds of orchestration jobs
(`decide`, `track`, `finish`, `plan`) and, only when the change needs them,
one or more suites, each a few jobs under its caller job id (`vmaas`, `caas`,
`bmaas`, `netris`: `<suite> / e2e-<suite>-full-install / e2e`, hours on our own
runners). The run itself is bookkeeping, not an e2e test, so each suite is its
own row:

- the run is always `automation`, under the workflow's own name (`E2E for pull
  requests`, `E2E for the merge queue`, `E2E review relay`, `E2E comment`), not under one name per
  commit. It still shows when no category filter is applied, with the conclusion of
  the whole run (for example `cancelled`);
- each suite that produced a result is one `e2e` row and counts as one e2e test,
  named `E2E <suite> (pull requests)` or `E2E <suite> (merge queue)`: `success` when
  its test job passed, `failure` when any of its jobs failed or timed out (with the
  failed step and the infra/test reason). A suite with several jobs (netris) is one
  row;
- a suite that was skipped, never started or cancelled (replaced by a newer push,
  dropped from the queue) is no result: it has no row and is in no e2e count;
- an active run has an `e2e` row for each suite that is queued or running, so the
  "E2E Queue Depth" panel still shows the suites waiting for a runner;
- a failure of an orchestration job is never an e2e failure (it is skipped in the
  failed-step and infra/test breakdown, like the `*-gate` jobs).

Runs stored before this rule are moved to `automation` on the next start; their
suites cannot be rebuilt (the jobs are not stored), so the e2e history of the flow
starts from that deploy. Every panel and the daily digest filter on
`category=e2e`, so they need no change. Tests:
`monitoring/tests/test_exporter_pipeline.py` (see [Unit tests](#unit-tests)).

## Components

| Component | Runs on | Port | Purpose |
|---|---|---|---|
| `prometheus` | central only | 127.0.0.1:9091 | Scrapes all exporters, evaluates `config/alert-rules.yml`, 30d retention |
| `grafana` | central only | 0.0.0.0:3000 (HTTPS) | Dashboards, GitHub OAuth login (org: `osac-project`) |
| `caddy` | central only | 0.0.0.0:3443 (HTTPS) | Reverse proxy to Grafana with an on-demand, self-signed cert matching whatever hostname/IP the client used — avoids the certificate-name-mismatch warning `grafana`'s own fixed-hostname cert (needed for OAuth callback matching) gives on any other address. See caveat below. Also serves the ci-observe live OTLP ingest on :4319 (see [The ci-observe live OTLP ingest](#the-ci-observe-live-otlp-ingest-caddy-vhost--haproxy-route)). |
| `alertmanager` | central only | 127.0.0.1:9093 | Routes alerts to Slack `#osac-ci` |
| `node-exporter` | every machine | 127.0.0.1:9100 | Host-level metrics (CPU, memory, disk, filesystem) |
| `haproxy-exporter` | every machine | 127.0.0.1:9104 | HAProxy request rate / backend health / error rate, via a Unix stats socket (no TCP stats port -- zero new network exposure) |
| `org-runner-exporter` | central only | 127.0.0.1:9102 | GitHub Actions runner online/offline status (org-wide, via GitHub API) |
| `workflow-exporter` | central only | 127.0.0.1:9103 | Workflow queue depth, run history/duration, failed-step counts (via GitHub API); SQLite-backed, 30-day retention. Also serves the JSON API the ci-observe dashboards read, including `/api/ci-observe/runs`, which joins the run history to Tempo's recording ids, the at-a-glance insight windows (`/api/ci-observe/{health,time,failures,tests,test,waits}` and `failure_hosts`, which groups a window's runs by runner machine — the host is the runner name's part before `-runner-` — with failed runs, pass rate, one count per failure cause and the share of the window's failures per host); the fleet endpoints `/api/fleet/runners`, `/api/fleet/hosts` and `/api/fleet/queue` (runner status/busy, per-host health with the systemd service units, and the queue with per-repo depth, API rate limits and runner totals), which read the central Prometheus via `CI_OBSERVE_PROMETHEUS_URL` (default `http://127.0.0.1:9091`, the store the CI Fleet dashboards query; results cached ~30 s; an unreadable Prometheus is a note in a 200, never a 500); and `/api/ci-observe/alerts-history`, which answers "did an alert fire during this window" from the `alerts_history` table the alert recorder (`ci_observe_alerts.py`, `ci-observe-alerts.timer`) writes minute by minute — a record that exists because Prometheus only answers what fires *now*, and the December 9-12 storm's three 10-20 minute DiskAlmostFull firings were invisible to a later one-hour-step query ("no alerts fired" — a sampling artifact). Always 200: a recorder that never ran, or whose last poll is older than its minute cadence allows, is a loud note, never an empty success. The container runs with `Network=host` so it can reach the host's Tempo on 127.0.0.1:3210 (`CI_OBSERVE_TEMPO_URL` overrides it); `BIND_ADDRESS=127.0.0.1` keeps its own API off the network interfaces. |
| `service-health-textfile.timer` | every machine | n/a | Writes `osac_service_active` textfile-collector metrics every 30s |
| `ci-observe-audit.timer` | central only | n/a | Daily at 03:35 UTC: `ci_observe_audit.py` checks the ci-observe stores and API against GitHub (every completed E2E run of 28 days listed, a sample of runs and pull requests compared field by field, the Overview recounted, the test results' coverage, and the newest failed runs' failed tests on the run page and in the test history against their own JUnit files) and writes `ci-observe-audit.json`, which every ci-observe page shows under **About these numbers** |
| `ci-observe-logs.timer` | central only | n/a | Hourly at 55 past: `ci_observe_logs.py` reads the artifact bundle of every in-scope suite run of the last 30 days whose latest attempt it has not read (60 runs a pass at most, and none once the GitHub budget the exporter shares falls to `CI_OBSERVE_LOGS_GITHUB_RESERVE`, 1,000): the failed runs' error lines into Loki (`{source="artifact"} \| run_id="<id>"`; repository, suite, kind and the stamp's UTC day are stream labels, run, attempt and signature structured metadata), every run's error signatures into trends.db for the Why runs fail page's signature table. A pass that read what it could is recorded as the `logs` rollup pass with the runs it left, which the pages show (`CiObserveHourlyStoreStale`; a pass that read nothing it had to is not one) |
| `ci-observe-alerts.timer` | central only | n/a | About once a minute: `ci_observe_alerts.py` reads the monitoring Prometheus's `/api/v1/alerts` (everything Prometheus will ever say about what fires *now*) and keeps one row per alert *episode* in trends.db's `alerts_history` — an alert the next poll still sees refreshes its episode's `seen_until` (the last poll that saw it alive, not the resolve instant) and `state`; a poll that stops seeing it closes the episode by silence; a re-firing with a new `activeAt` opens a new one. Why a record at all: the December 9-12 storm's DiskAlmostFull firings on the monitoring host lived 10-20 minutes each and were invisible to the later one-hour-step ALERTS investigation ("no alerts fired" — a sampling artifact). A pass Prometheus refused writes nothing, exits non-zero and records no pass -- a failed poll must never read as a minute without alerts; a successful poll records the `alerts` pass, from which `/api/ci-observe/alerts-history` tells "no episodes" from "recorder not running" |
| `ci-observe-mcp.service` | central only | 127.0.0.1:9105 | The ci-observe MCP server (`ci_observe_mcp.py`): typed questions over the exporter's JSON API, answered with rows, the exact API URL, a Grafana URL and the about row — the ci-observe suite/PR/run questions, three no-argument fleet snapshots (`runner_status`, `runner_health`, `ci_queue`) served from the exporter's `/api/fleet/*` endpoints, whose Grafana URLs open the CI Fleet dashboards, `alerts_history` (the recorded alert episodes whose lifetime overlaps a window, from the record `ci-observe-alerts.timer` keeps — the windowed answer live Prometheus cannot give), and `failure_hosts` (the window's failures grouped by runner machine, with pass rate and cause columns per host — the "did the failures cluster on particular hosts" question). The machine's firewall leaves only `:443` open to the VPN, so it shares Caddy's OTLP vhost: HAProxy's SNI route for `osac-ci-1.redhat.com` ends at that vhost, which routes `/mcp` and the OAuth endpoints to the server (no basic auth; the server's own GitHub-OAuth gate protects them). Clients on the VPN reach it at `https://osac-ci-1.redhat.com/mcp`. Login is GitHub OAuth, and only the GitHub login of an enabled Grafana user who signs in with GitHub is admitted (a disabled user is refused; a local Grafana account with the same name is not that GitHub account). Client registrations are signed, not stored, so a restart forgets none; a request body is at most 1 MiB, a silent connection is dropped after 30 s, and at most 64 connections are served at once. Only its `MCP_*` keys enter its container, not the whole `.env`. Starts only once its secrets are in `~/.monitoring-server/.env` (`monitoring-setup.sh` warns and skips it otherwise) |
| `monitoring-tunnel@<host>--<port>.service` | central only, one per agent | n/a | Persistent SSH tunnel forwarding an agent's `node_exporter:9100` and `haproxy_exporter:9104` to local ports `<port>`/`<port>+1` on the central machine |
| `ci-observe-tempo210` | central only | 127.0.0.1:3210 (API), 14418 (OTLP) | Tempo 2.10 traces backend for ci-observe, separate from the LGTM bundle (Tempo 3.1.1's TraceQL search bug grafana/tempo#8054 drops ~1/3 of matching spans). The LGTM bundle's Tempo stays up on 3200 as the read-only archive datasource `ci-observe-traces-archive`. See [The ci-observe live OTLP ingest](#the-ci-observe-live-otlp-ingest-caddy-vhost--haproxy-route). |
| `otelcol-router.service` | central only (host service, root) | 127.0.0.1:14318 (OTLP), 127.0.0.1:18888 (self-metrics) | Splits the runner fleet's OTLP pushes by signal: traces → `ci-observe-tempo210` on 14418, logs + metrics → the ci-observe LGTM bundle's OTLP receiver on 4318. A host process on purpose (rootless podman/pasta cross-container networking silently ate OTLP in earlier container-based router attempts); deployed as root by `scripts/deploy-otelcol-router.sh`, not by `monitoring-setup.sh`. Scraped by central Prometheus for exporter errors and accepted/sent counters. |

`runner-exporter.container` exists in `quadlet/` but is **not currently
deployed** — no published container image is available yet for it, so
`monitoring-setup.sh` never installs it and its `prometheus.yml` scrape jobs
are commented out. Re-enable it once an image exists.

`caddy` was found already live on `osac-ci-1` (OSAC-2209 audit) — hand-created
directly on the host, never committed or wired into `monitoring-setup.sh`
until now. Its purpose above is inferred from its config (`tls internal {
on_demand }` only makes sense as a name-mismatch workaround, and this repo
uses that exact same pattern for Vault's relay-facing listener — see
`vpn-relay-access.md`), not confirmed by whoever originally added it. If you
know the real reason, update this note.

Config lives under `config/` (Prometheus, Alertmanager, alert rules, Grafana
provisioning + dashboards), container definitions under `quadlet/` (Podman
Quadlet units) and `containers/` (the workflow-exporter's `Containerfile`),
scripts under `scripts/`, and plain systemd units (the SSH tunnel template
and the textfile-collector timer) under `systemd/`.

## Deploy procedures

All deployment goes through `scripts/monitoring-setup.sh`, which detects
`XDG_RUNTIME_DIR`/`DBUS_SESSION_BUS_ADDRESS` defaults automatically so it
works both interactively and from a GitHub Actions runner job (neither of
which necessarily has a login-shell D-Bus session).

### Provisioning a new central machine

```bash
cd osac-test-infra
bash monitoring/scripts/monitoring-setup.sh --central
```

This creates `~/.monitoring-server/`, copies config, installs the Quadlet
units, and starts every central service. Two things need manual, one-time
setup afterwards (the script prints warnings and exits successfully without
them — it doesn't block on them):

1. **GitHub credential** for `org-runner-exporter` and `workflow-exporter`:
   the [monitoring GitHub app](#the-monitoring-github-app), which the automated
   CI deploy requires. A manual setup may instead edit
   `~/.monitoring-server/.env` and set `PRIVATE_GITHUB_TOKEN` to a PAT with
   `admin:org` scope. The Pull requests page also reads each pull
   request's code-owner teams, so the token must be able to read the
   organization's teams: `admin:org` or `read:org` on a classic token, the
   organization permission **Members: Read-only** on a fine-grained one.
   Scheduled and manual E2E runs publish their logs artifact (with the
   JUnit file) to the private repository `osac-project/osac-ci-artifacts`,
   so the run pages' failed tests and the test history need a token that
   can read it: the `repo` scope on a classic token, that repository with
   **Actions: Read-only** on a fine-grained one. Without it the Failed
   tests panel shows the error, the test history pass exits 1, and the
   daily check (`ci-observe-audit.timer`) says so on every E2E page.
2. **Grafana**: place a real TLS cert/key at
   `~/.monitoring-server/certs/grafana.{crt,key}` (Grafana won't start
   without both), and edit `~/.monitoring-server/.env.grafana` with a
   [GitHub OAuth app](https://github.com/organizations/osac-project/settings/applications)'s
   client id/secret, `GF_SERVER_ROOT_URL=https://<canonical-host>:3000`, and
   an initial `GF_SECURITY_ADMIN_PASSWORD` (only takes effect on Grafana's
   first-ever boot — harmless to keep set afterwards). When creating the
   OAuth app, set its "Authorization callback URL" to
   `https://<canonical-host>:3000/login/github`.

   `<canonical-host>` must be **exactly** the one address people actually
   type into their browser to reach this Grafana instance — `GF_SERVER_ROOT_URL`
   and the OAuth app's callback URL must always match each other, or login
   fails with "Missing saved oauth state". If a
   [relay](vpn-relay-access.md) is in front of the direct `<central-host>`
   address, the relay's address is the canonical one, and direct
   `<central-host>` access loses working login (GitHub OAuth Apps only
   support a single registered callback URL, so only one address can be
   canonical at a time). This bit both of us in practice: switching the
   canonical host requires updating the OAuth app's callback URL *first*,
   then `GF_SERVER_ROOT_URL` — doing it in the other order breaks login from
   every address until both sides match again.

### Provisioning a new agent machine

```bash
cd osac-test-infra
bash monitoring/scripts/monitoring-setup.sh --agent
```

Then, **on the central machine**, wire the new agent in:

```bash
bash monitoring/scripts/monitoring-setup.sh --add-tunnel <agent-hostname> <local-port>
```

`<local-port>` is an unused port on the central machine (1024-65535) that
will forward to the agent's `node_exporter:9100`; `<local-port>+1` is used
for the agent's `haproxy_exporter:9104` (OSAC-2206) over the same tunnel —
**choose ports at least 2 apart** from every other registered agent so the
two never collide. This starts the
`monitoring-tunnel@<host>--<port>.service`, registers the agent in
`~/.monitoring-server/config/remote-runners.txt`, regenerates the
`# BEGIN/END REMOTE TARGETS` block in the deployed `prometheus.yml`, and
reloads Prometheus. **Never hand-edit between those markers** — the next
`--add-tunnel`/`--remove-tunnel` run overwrites them.

The tunnel authenticates as `github-runner@<host>` using
`~/.monitoring-server/.ssh/monitoring_ed25519` (generated on first
`--add-tunnel` if it doesn't exist) — copy this key's public half to the
agent's `github-runner` user via the printed `ssh-copy-id` hint.

To remove an agent:

```bash
bash monitoring/scripts/monitoring-setup.sh --remove-tunnel <label>
```

`<label>` is whatever was used as the agent's hostname (or explicit label)
at `--add-tunnel` time.

### Automated deploy on merge (CI)

`.github/workflows/deploy-monitoring.yml` deploys every push to `main` that
touches `monitoring/**` except a change limited to `monitoring/tests/**`,
which is never deployed (or a manual `workflow_dispatch` against `main`).
It runs on a dedicated self-hosted GitHub Actions runner labeled
`monitoring-central`, which **must be the central machine itself** — see
[`scripts/runners/README.md`](../scripts/runners/README.md#registering-a-dedicated-runner-different-labelspurpose)
for how that runner was registered (`LABELS=self-hosted,monitoring-central`,
distinct from the `osac-ci` e2e runners on the same host).

It has no `pull_request` trigger and therefore never shows up, even as
"skipped", on a PR's checks. PR-time validation (promtool config/rules
check, dashboard JSON validation) lives in the separate
`.github/workflows/validate-monitoring.yml` instead.

Steps: fetch secrets from Vault (see below), write them into
`~/.monitoring-server/.env` and `.env.grafana`, run
`monitoring-setup.sh --update-central` on the runner itself, then fan out to
every agent in `remote-runners.txt` over SSH (`rsync` the repo, then run
`monitoring-setup.sh --update-agent` remotely) — best-effort per host, so
one unreachable agent doesn't block the rest, but the job still fails
overall if any agent failed. Finally it runs
`monitoring-health-check.sh` as a gate, retrying up to 3 times (20s apart)
to allow for Prometheus's scrape interval to catch up on a just-updated
agent.

`--update-central`/`--update-agent` refresh config, quadlets, and scripts
from git and `restart` (not reload) the affected services — they're safe to
re-run repeatedly and are what keeps a manually-provisioned central/agent in
sync with git going forward. Three things they deliberately do *not*
overwrite with the git template: the deployed `alertmanager.yml`'s Slack
webhook, `prometheus.yml`'s remote-targets block, and the deployed
Caddyfile's ci-observe basic-auth hash (rendered from a machine-local
secret instead — see
[The ci-observe live OTLP ingest](#the-ci-observe-live-otlp-ingest-caddy-vhost--haproxy-route)),
all of which only exist on the live host and would otherwise get silently
clobbered on every deploy — the first two happened in production during the
first automated rollout and broke both Alertmanager's Slack routing and
Grafana's HTTPS/OAuth config, and the third wiped the live OTLP ingest
vhost entirely (2026-11-01 incident); see PRs
[#167](https://github.com/osac-project/osac-test-infra/pull/167),
[#168](https://github.com/osac-project/osac-test-infra/pull/168), and
[#169](https://github.com/osac-project/osac-test-infra/pull/169) for the
full incident writeups and fixes.

**Vault secrets** (KV v2, paths shown in raw `secret/data/...` form as used
by the ACL policy below and by `vault-action` in the workflow — note that
the `vault kv` CLI subcommand omits the `data/` segment itself, e.g.
`vault kv get secret/osac/monitoring/slack-webhook-url`). They are read through
the `osac-monitoring` AppRole, which only the `monitoring` user on
`osac-ci-1` holds. The central stack and the `monitoring-central` runner run
as that user; the runner is in the `monitoring-central` runner group, which
admits only the monitoring workflows on `main`):

| Path | Field(s) | Used for |
|---|---|---|
| `secret/data/osac/monitoring/slack-webhook-url` | `url` | Alertmanager's Slack webhook |
| `secret/data/osac/monitoring/grafana-oauth` | `client_id`, `client_secret`, `root_url`, `admin_password` | Grafana GitHub OAuth + root URL + admin password |

Each path is granted individually in the `osac-monitoring` policy
(`vault/scripts/vault-setup.sh`). The `osac-e2e` role, which every runner job
holds, reads neither of the two above; of the monitoring secrets it has only
`slack-bot`, for e2e failure alerts.

### The ci-observe live OTLP ingest (Caddy vhost + HAProxy route)

The E2E runner fleet pushes ci-observe telemetry live (during the run, not
as an artifact) to `https://osac-ci-1.redhat.com` on 443; the HAProxy SNI
route forwards that to the Caddy vhost on `:4319`, because runners cannot
reach `:4319` directly. Three pieces carry it; the first two are deployed
from this repository:

1. **The Caddy vhost** (`config/caddy/Caddyfile`, deployed by
   `monitoring-setup.sh` like every other config file): terminates TLS with
   Caddy's internal CA, enforces HTTP basic auth (user `ci-observe`), and
   reverse-proxies to the host otelcol-router service on
   `127.0.0.1:14318`. The repo file carries a `CI_OBSERVE_OTLP_HASH`
   placeholder where the live file has the real bcrypt hash — a credential
   is never committed. `monitoring-setup.sh`'s `deploy_caddyfile` renders the
   placeholder at deploy time, taking the hash (in priority order) from:

   - the `CI_OBSERVE_OTLP_HASH` environment variable,
   - the machine-local secret file
     `~/.monitoring-server/secrets/ci-observe-otlp-hash` (one line: the
     bcrypt hash; create it root- or `monitoring`-readable, mode 600),
   - the hash already present in the deployed live Caddyfile — so a
     re-deploy keeps the live credential instead of clobbering it.

   With no valid hash available at all, the deployed Caddyfile is left
   untouched and the deploy warns loudly (the same policy as
   `alertmanager.yml`'s Slack webhook).

   **Rotating the credential** (do all four, then redeploy):
   1. regenerate the hash: `caddy hash-password` (prompts for the new
      password),
   2. write that hash to
      `~/.monitoring-server/secrets/ci-observe-otlp-hash` on osac-ci-1,
   3. set the same *password* (not the hash) as the
      `CI_OBSERVE_OTLP_PASSWORD` secret in **both** the `osac` and
      `osac-test-infra` repositories (the capture action builds the basic
      auth header from it),
   4. re-run the monitoring deploy (push to main touching `monitoring/**`,
      or `workflow_dispatch` of `deploy-monitoring.yml`).

   Rotation has an unavoidable brief mismatch window: between updating the
   hash and the repo secrets (in either order), pushes with one credential
   hit an endpoint enforcing the other and fail with 401. The capture
   action's verification step reports those runs loudly; finish the
   rotation and the next runs deliver again.

   This vhost was originally added live on the machine and never committed
   (2026-11-01 incident): the next `deploy-monitoring` run copied the repo's
   Caddyfile over the live one, wiping the vhost, and 30 E2E runs pushed
   into a dead endpoint that no one noticed — every telemetry failure in the
   capture action used to degrade to a warning. The capture action now
   verifies delivery after the test and fails the job on a dead endpoint;
   see `.github/actions/ci-observe-capture/action.yml`.

2. **The host otelcol-router service** (`config/ci-observe/otelcol-router/`
   + `scripts/deploy-otelcol-router.sh`): an `otelcol-contrib` binary
   running as a plain systemd system service (not a container), listening
   on `127.0.0.1:14318` and splitting OTLP by signal — traces to the Tempo
   2.10 container on `127.0.0.1:14418`, logs and metrics to the LGTM
   bundle's OTLP receiver on `127.0.0.1:4318`. It runs on the host on
   purpose: every hop in the routing path is loopback TCP, and rootless
   podman's (pasta) cross-container networking silently ate OTLP in the
   earlier container-based router attempts. Because it is a system unit
   under `/etc/systemd/system/`, the `monitoring` user that runs
   `monitoring-setup.sh` cannot deploy it; run
   `sudo monitoring/scripts/deploy-otelcol-router.sh` on the central
   machine instead (it extracts the pinned otelcol-contrib 0.164.0 binary
   from the collector image, creates the `otelcol-router` system user, and
   installs the config and unit from this repo). Its self-metrics on
   `127.0.0.1:18888` are scraped by central Prometheus (`job_name:
   otelcol-router` in `config/prometheus.yml`), so a silently dropped
   signal shows up as accepted-but-never-sent counters.

   The traces backend is **Tempo 2.10** (`quadlet/ci-observe-tempo210.container`,
   deployed by `monitoring-setup.sh` like the other central quadlets, config
   from `config/ci-observe/tempo210/tempo.yaml`), a separate container from
   the LGTM bundle: Tempo 3.1.1 inside the bundle has a TraceQL search bug
   (grafana/tempo#8054) that returns only about two thirds of the matching
   spans, which made the ci-observe dashboards undercount. The bundle's
   Tempo 3.1.1 keeps running on port 3200 as the read-only
   `ci-observe-traces-archive` datasource for traces ingested before the
   2026-11-01 cutover; all new traces go to Tempo 2.10 on port 3210
   (`ci-observe-traces`). This split is also why the central Grafana must
   stay on **v13 or newer**: v12's Tempo datasource plugin does not support
   backend TraceQL search against Tempo 2.10, which every panel of the CI
   Observe dashboard depends on.

3. **The HAProxy SNI route** (system config, NOT deployed by this repo):
   the runners cannot reach the machine's `:4319` directly, so the SNI route
   in `/etc/haproxy/haproxy.cfg` on osac-ci-1 (managed by hand, like the
   rest of that file) forwards `osac-ci-1.redhat.com` traffic on `:443`
   there. The ci-observe-relevant part of that file, reproduced so a new
   central machine can be set up:

   ```
   # ci-observe live OTLP ingest: the runner fleet's collectors push to
   # https://osac-ci-1.redhat.com (443); Caddy on 4319 does TLS + basic
   # auth and proxies to the LGTM stack's OTLP receiver on 4318.
   backend otlp-ci-observe
       mode tcp
       server otlp-ci-observe 127.0.0.1:4319 check

   # Inside the existing *:443 frontend (merge with what is already there;
   # the frontend's bind and default_backend are that machine's own):
   frontend https
       bind *:443
       tcp-request inspect-delay 5s
       tcp-request content accept if { req.ssl_hello_type 1 }
       use_backend otlp-ci-observe if { req.ssl_sni -i osac-ci-1.redhat.com }
   ```

   The `use_backend` line must come before the frontend's existing
   catch-all/default routing so the SNI match wins. After editing, reload
   with `systemctl reload haproxy` (system service, root).

### Unit tests

`monitoring/tests/` holds the unit tests for the scripts in `monitoring/scripts/`
(`workflow-exporter.py`, `post-ci-digest.py`, the `ci_observe_*` capture,
backfill and rollup scripts, the capture supervisor, and the MCP server), plus the dashboard
checks in `test_*_dashboard.py`. They fake the GitHub, exporter, and Slack
APIs, so they need no network access and no secrets.
`.github/workflows/monitoring-unit-tests.yml` runs them on pull requests that
change `monitoring/scripts/**` or `monitoring/tests/**`, and fails when
coverage of `monitoring/scripts/` drops below 80%. To run them locally (from
`monitoring/tests`, since the coverage path in `pytest.ini` is relative to it):

```bash
cd monitoring/tests
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/pytest
```

### The monitoring GitHub app

The collectors can read GitHub with a read-only app instead of a personal
token. Its permissions are Actions, Issues, Pull requests and Metadata
(read) on repositories and Self-hosted runners and Members (read) on the
organization. Without Members, GitHub hides every team from the Pull requests
page and reports no error. The app must be installed on `osac`,
`osac-test-infra` and the private artifacts repository `osac-ci-artifacts`.

On the central machine, as the `monitoring` user, put the app id in
`~/.monitoring-server/secrets/github-app-id` and its private key in
`~/.monitoring-server/secrets/github-app.pem` (both mode 600). The next
monitoring deploy gives the exporters the app through Quadlet drop-ins.
`ci-observe-sync.yml` takes its token from the same app. After a successful
update, the CI deploy removes `PRIVATE_GITHUB_TOKEN` from
`~/.monitoring-server/.env` once the app is configured and GitHub gives it a
token; otherwise it fails and keeps the token.

### The ci-observe MCP server

`monitoring/scripts/ci_observe_mcp.py` serves the ci-observe questions over
the MCP protocol (Streamable HTTP). Every population dimension is a required
parameter (suite, trigger, repository -- one value or `all`, what the pages
open on -- and the window; an optional window end), and every answer carries
the evidence rows (at most 20), the exact exporter API URL it read, a
Grafana URL that opens the page showing the same rows over the same window,
the document's about row, and a plain reason when the question is not
answerable. It reads only the exporter API, never a database, and it never
writes anywhere: no comment, no message, no post.

At `initialize` the server sends the evidence rules clients put in the
model's context (`INSTRUCTIONS`): every claim cites a tool answer, a gap
stays a gap, and a root cause is an id with its evidence lines and the
failing step's log. `same_root_cause` answers same, different or partly
only when every failed run on both sides holds a root-cause id, and unknown
otherwise, naming each run without one and why. Every tool call is logged
with the login, the tool, its arguments and its outcome, so an
investigation traces back to the answers it was built on.

A login token serves only while Grafana still admits its GitHub login: the
server checks again at most five minutes after its last check, so a user
disabled or removed in Grafana loses MCP access within five minutes, and a
token is refused (503) while Grafana cannot be asked.

One-time setup, all three manual:

1. **GitHub OAuth app** (org settings → Developer settings → OAuth Apps):
   callback URL `https://osac-ci.redhat.com:9445/oauth/callback`. Put its
   client id and secret in `~/.monitoring-server/.env` as
   `MCP_GITHUB_CLIENT_ID` / `MCP_GITHUB_CLIENT_SECRET`.
2. **Grafana service account** (Administration → Users and access →
   Service accounts): create one named `ci-observe-mcp` with the **Admin**
   basic role, then create a token for it (no expiration, or as long as you
   like) and set it as `MCP_GRAFANA_SERVICE_TOKEN`. The account needs no
   permission beyond its role: the server reads the org's user list
   (`GET /api/org/users`) to decide whether a GitHub login has a Grafana
   user. Verify on the central host — expect your colleagues' logins:

```bash
curl -sk -H "Authorization: Bearer <TOKEN>" https://127.0.0.1:3000/api/org/users | jq -r '.[].login'
```
3. **Secrets** in the same `.env`: `MCP_SESSION_SECRET` (any long random
   string; it signs the bearer tokens; `MCP_TOKEN_SECONDS` sets how long
   they live, 90 days by default) and
   `MCP_EXTERNAL_URL=https://osac-ci.redhat.com:9445` (the VPN-only relay
   address, see [`vpn-relay-access.md`](vpn-relay-access.md); the MCP
   endpoint is `<origin>/mcp`). A client that cannot run the browser login -- a Slack
   bot or an IDE integration -- uses one shared, read-only identity instead:
   set `MCP_SERVICE_TOKEN` (at least 32 characters) and rotate it by editing
   `.env` and restarting.

Then `systemctl --user restart ci-observe-mcp.service` (a monitoring deploy
does it, and warns loudly while the variables are missing).

The server is reachable only over the VPN, through the relay. The public
`:443` route answers 404 for its paths. The relay certificate is the one
Grafana uses; trust it once per machine:

```bash
curl -sL https://raw.githubusercontent.com/osac-project/osac-test-infra/main/monitoring/scripts/trust-relay-certs.sh \
  | bash -s -- osac-ci.redhat.com 9445
```

Clients:

```bash
opencode mcp add --global ci-observe --url https://osac-ci.redhat.com:9445/mcp
claude mcp add --transport http ci-observe https://osac-ci.redhat.com:9445/mcp
```

Both then open the browser for the GitHub login on first use.
claude.ai and Claude Desktop connectors cannot reach a VPN-only server;
Claude Desktop can bridge with a local `npx mcp-remote`.

## Alerting

Rules live in `config/alert-rules.yml`, routed by Alertmanager
(`config/alertmanager.yml`) to Slack `#osac-ci` based on the `severity`
label: `critical` alerts repeat hourly, `warning` alerts every 4h, and a
firing critical alert inhibits warnings for the same `instance`.

| Alert | Severity | Fires when |
|---|---|---|
| `RunnerDown` | critical | A machine's `node_exporter` hasn't been scraped for 2m |
| `DiskAlmostFull` | critical | Root filesystem >80% full for 5m |
| `HighMemoryUsage` | warning | Available memory <10% for 5m |
| `GitHubRunnerOffline` | critical | A registered GitHub Actions runner shows offline for 5m |
| `SustainedQueueBacklog` | warning | Organization workflow queue depth stays at or above 15 runs for 30m |
| `HighQueueDepth` | critical | Organization workflow queue depth stays at or above 30 runs for 30m |
| `QueuedRunWaitingTooLong` | warning | The longest-waiting queued run (zombies excluded) has waited more than 1h, for 10m |
| `ExporterDown` | warning | Any scrape target down for 5m |
| `ServiceDown` | critical | A textfile-collector-tracked service (haproxy, podman, libvirt, runner agent) inactive for 5m |

Queue alerts ignore **zombie** runs: runs still `queued` with no jobs after
`ZOMBIE_GRACE_MINUTES` (default 15). These are triggers GitHub accepted during
an Actions outage but never created jobs for, so they will never run. The
workflow exporter reports them separately as
`github_actions_zombie_queued_runs{repo}` / `github_actions_zombie_queued_runs_org`
and subtracts them from `github_actions_queued_runs*`. A confirmed zombie is
re-checked for jobs every `ZOMBIE_RECHECK_MINUTES` (default 15). No alert fires on them;
the cancel/force-cancel APIs reject them (409), and they do not expire on
their own, so they stay until deleted.

`github_actions_oldest_queued_run_age_seconds{org}` is the age of the
longest-waiting queued run that is not a zombie (0 when nothing is queued); the
`QueuedRunWaitingTooLong` alert reads it. It is computed from the run list alone, so
a transient failure to read one run's jobs does not affect it, and that failure no
longer makes the zombies count as queued (only the by-category gauges and the
in-progress total keep their previous values for that cycle).

## Grafana access

Direct HTTPS on the central machine, GitHub OAuth login restricted to the
`osac-project` org: `https://<central-host>:3000`. Dashboards are
auto-provisioned into three folders. **CI Fleet** holds five: **CI Fleet —
Runner Health**, **CI Fleet — Runner Status**, **CI Fleet — Workflow Jobs**,
**CI Fleet — Workflow Metrics**, and **CI Fleet — Health Overview** (a
team-facing summary -- pass rate trend, flake rate, MTTR -- for standups and
sprint reviews, see OSAC-2064). **ci-observe** holds seven pages for the
VMaaS, CaaS and BMaaS E2E suites and the four integration suites of the
Tests workflow: **CI Observe — Overview** (the entry page),
**CI Observe — Where the time goes**, **CI Observe — Why runs fail**, **CI
Observe — Test history**, **CI Observe — Pull requests**, **CI Observe — Runs**
and **CI Observe — E2E run**. See
[`ci-observe/README.md`](ci-observe/README.md) for the reader guide and
[`ci-observe/observability.md`](ci-observe/observability.md) for the design
rules, current gaps and roadmap. **Autopilot** holds two pages for the
Autopilot service: **Autopilot — Service** (its health, work, merges and cost)
and **Autopilot — Resources** (the CPU and memory its task has and uses, and
how many tasks run).

While Autopilot is not released, restrict its folder by hand, once: as a
Grafana admin open **Dashboards → Autopilot → Folder actions → Manage
permissions**, give yourself (or a team) a permission, then remove the
**Viewer** and **Editor** role entries. Grafana keeps this in its database, so
deploys do not undo it; a change takes about a minute to apply. It hides the
pages only: anyone who can log in can
still query the same numbers from the Prometheus data source.

Also reachable via an internal relay machine instead of the central host's
public IP -- see [`vpn-relay-access.md`](vpn-relay-access.md) for why and
how to set one up.

## Retention

Each store drops its data on its own schedule. A Grafana time range wider than
the shortest store shows gaps, not zeros.

| Data | Store | Kept for |
|---|---|---|
| Traces | Tempo 2.10 and archive | 30 days; searches over 7 days are rejected |
| ci-observe metrics (one sample per 60 seconds) | ci-observe Prometheus | 30 days |
| Kubernetes events | Loki | 30 days |
| Logs (adapter, router) | Loki | 30 days |
| Run artifact: failed tests, JUnit, `failure.json`, pod logs, cluster snapshots | GitHub | 30 days |
| Job history | workflow exporter SQLite | 30 days; every 30 minutes the exporter lists the completed runs of the last 48 hours and stores what its polling missed |
| The last check against GitHub | `ci-observe-audit.json` next to the stores | until the next daily check |
| ci-observe suite runs (E2E and integration) with their job timelines | `trends.db` (`suite_runs`) | 90 days (`CI_OBSERVE_KEEP_DAYS`) |
| Per-test results and the daily rollup | `trends.db` | 90 days |
| Per-test time split, waits and fixtures from the traces | `trends.db` (span rollup) | 90 days |
| Pull request history, rebases, reviews and queue attempts | exporter `prs.db` | 90 days |
| Fleet metrics | central Prometheus | 30 days |

## Troubleshooting

Run the health check on any machine (central or agent — it auto-detects
which by checking for an enabled `prometheus.service`):

```bash
bash monitoring/scripts/monitoring-health-check.sh
```

On failure it prints `podman ps -a` / `podman logs <name>` /
`systemctl --user status <service>` hints. A few checks are conditional:

- The Grafana-datasource check only runs if `GRAFANA_API_TOKEN` (a Grafana
  service-account token) is set in the environment — without one it's
  reported as `[SKIP]`, not `[FAIL]`, since `/api/datasources` requires auth
  now that anonymous access is disabled.
- Per-agent checks only appear for hosts registered in
  `~/.monitoring-server/config/remote-runners.txt`, and check both that the
  SSH tunnel is active *and* that Prometheus is actually receiving scrapes
  through it — a live tunnel to a dead `node_exporter` fails this even
  though the tunnel itself looks healthy.

### `systemctl --user: Failed to connect to user scope bus via local transport`

`systemctl --user` needs `XDG_RUNTIME_DIR`/`DBUS_SESSION_BUS_ADDRESS` set to
reach the user's systemd/D-Bus instance. An interactive login shell always
has these; a process spawned outside one (e.g. a GitHub Actions self-hosted
runner job) may not, even with `loginctl enable-linger` keeping the user
instance running. Both `monitoring-setup.sh` and
`monitoring-health-check.sh` default these to the standard
`/run/user/<uid>` path if unset — if you hit this error from a script that
calls `systemctl --user` directly, add the same defaulting rather than
assuming the caller's environment has it.

### Alertmanager rejects its config / Slack messages stop arriving

Check whether `~/.monitoring-server/config/alertmanager.yml` still has the
literal `SLACK_WEBHOOK_URL` placeholder instead of a real webhook — this
means `--update-central` ran without `SLACK_WEBHOOK_URL` set in its
environment (it deliberately leaves the file untouched rather than
clobbering a working webhook with the placeholder, but that also means a
first-ever central provision needs it set manually once).

### Prometheus config edits don't seem to take effect

`prometheus.yml` and `alertmanager.yml` are bind-mounted into their
containers as single files; Podman's single-file bind mounts follow the
inode, not the path. Always edit/replace these via `cp -f` onto the
existing file (as `monitoring-setup.sh` does), never `mv` — a rename swaps
in a new inode the running container never sees, so the config would look
updated on disk but the container keeps serving the old one until it's
restarted.

### Remote agent's targets disappeared from Prometheus after a deploy

The registry file (`~/.monitoring-server/config/remote-runners.txt`) holds
the live list of agents, but it isn't in git — the repo's `prometheus.yml`
has empty `BEGIN/END REMOTE TARGETS` markers. `--update-central` calls
`regenerate_remote_targets` immediately after copying `prometheus.yml` for
exactly this reason; if you're seeing this after a *manual* config copy
outside the setup script, re-run `--update-central` (or
`--add-tunnel`/`--remove-tunnel` for a single host) to rebuild the block
from the registry.
