# Capy → InstaBox wake bridge

Send a follow-up in an **existing** Capy thread. An always-on listener outside the VM notices fresh work and takes one short InstaBox activity lease. For a naturally sleeping machine, the lease itself requests wake-up. Dock can then reconnect. **Getting the same pending command to run before Capy gives up is a live acceptance test, not a guarantee.** This repo does not send or retry prompts.

### What gets watched

* Run one bridge for **one** machine. The selected threads must all use that personal Dock; Capy's public read APIs do not establish that mapping for us. Do not use broad discovery if you also use cloud/other devices or share a workspace.
* Prefer specifying `CAPY_THREAD_IDS` (comma-separated). Otherwise `CAPY_PROJECT_ID` restricts discovery to one project; without either, all visible non-archived threads compete for slots. Idle and waiting threads remain eligible so the next follow-up is caught. Four live streams by default (set `MAX_STREAMS` to 1–8). If more threads qualify, active slots are retained and remaining slots follow API page order. Overflow **does not** have instant wake coverage.
* Opens one [Capy SSE stream](https://docs.capy.ai/api-reference/streaming) per selected thread; [discovery](https://docs.capy.ai/api-reference/threads/list-threads) runs on startup and every five minutes, not every minute. New threads cannot be started from Capy's device selector while that device is offline. This bridge is for *existing* threads.
* The first status on every connection is a baseline. A fresh committed user message or subsequent transition into `working` is actionable; an old `waiting` thread, old transcript, generic tool text, or an initial `working` snapshot is not. A user message unconfirmed by `working` is abandoned after 60 seconds. Reconnect uses the saved transcript cursor; replay from before connection is intentionally ineligible for waking. Work that began entirely during an outage/overflow may therefore need a manual wake. Keep the host clock synchronized.
* One idempotent lease (`capy-bridge`) covers overlapping work. Renew every two minutes while active; release when the last thread finishes or waits. A dead stream is removed: if no other work remains, let the five-minute lease expire. A clean service stop releases its current lease. Releasing does not force the machine to sleep; normal idle rules still apply. Only one service instance per machine.
* No simulated CPU load, SSH, shell execution, device settings changes, or traffic to Capy models. Manual suspension stays manual by default. Never start stopped machines, skip transitions, and honor cooldowns/rate limits. Wake and leases do **not** extend free-plan max runtime. See [InstaBox auto-pause](https://instabox.sh/docs/machines/auto-pause) and [lifecycle](https://instabox.sh/docs/machines/lifecycle).
* Capy can show `working` before local execution. A previous late wake reconnected Dock but didn't replay the failed command. Neither `working` nor a successful lease proves that a shell command finished.

### Run locally or on Altare

Node **22.9+**, no npm dependencies, inbound ports, database, Docker or plugin. The machine running this program must remain awake when InstaBox sleeps. Use a private persistent directory for cursors.

```sh
npm test                     # loopback + unit tests; no accounts or credits
umask 077
cp .env.example .env
# Fill .env in a private editor. Never commit it.
npm start
```

1. Set a Capy key scoped as narrowly as possible, the exact immutable InstaBox machine ID (not its name), and your thread IDs or project. Use a least-privilege machine credential for live mode. The default **dry run** reads Capy but makes **no InstaBox requests**. A terminal log of `watching` means the stream connected; `dry_run_lease` means a fresh event would have acquired a lease. Dry run is not a full offline simulation; use `npm test` for that.
2. On Altare, use its existing Process Compose supervisor to include the process from [deploy/process-compose.yaml](deploy/process-compose.yaml). Start from the checkout root or set the process working directory / absolute command path to the checkout. Example when running a standalone config: `process-compose -f deploy/process-compose.yaml up`. Do not replace unrelated processes or expose the supervisor publicly.
   For PM2/Hawkeye, start `src/main.js` directly with the checkout as the working directory and inject the environment through the supervisor. The dedicated entry point supports symlinked releases and supervisor imports. Check for `dry_run_start` or `live_start` and then `watching`; a PM2 online label alone does not prove that a listener connected.
3. Only after checking scope, set `INSTABOX_API_KEY`, `BRIDGE_LIVE=true` and `ONLY_INSTABOX_CONFIRMED=true`; restart just this process. No values are stored in Git. Disable with `BRIDGE_LIVE=false` and restart, or stop the bridge entirely.
4. Normally leave `RESUME_MANUAL_SUSPEND=false`. For a deliberate manual-pause test only, opting in permits an explicit resume for a suspended machine without an auto-sleep marker or recorded cooldown. On platforms that cannot distinguish a previous manual pause from another non-auto suspension, this exception can resume either; do not leave it on. Stopped machines are never started. Revert immediately after the test.

### Acceptance: one naturally sleeping machine, one existing thread

1. Keep the listener online **before** sending anything. Select a non-critical, known thread that already uses this Dock. Let InstaBox sleep naturally; use machine *metadata* to verify sleep, not its Files/Terminal panels (which can wake it).
2. In Capy send one request for a fresh terminal result, e.g. `hostname; date -u`. Do not send it again. Record the send time, bridge work/lease timestamps, Dock reconnect time, and whether this exact turn returns the expected hostname and fresh timestamp.
3. Pass = original command completes once without another prompt; the last thread settles, lease releases, and the machine can idle again. A lease success or model text about the machine is not enough. A delay of roughly 78 s led to an offline failure in one earlier test; **not** a documented timeout. The mocked timing test covers event-to-lease dispatch, not vendor wake or Dock latency.
4. On timeout, inspect this thread rather than resending automatically. After reconnect, a user can explicitly request a new harmless command. To recover from scope/auth errors, repair the key or allowlist and restart. If the cursor is rejected, stop the bridge, move the state directory aside, and restart to baseline; this does not replay actions.

### Privacy and limits

Only trusted fixed HTTPS API origins are used, redirects are refused, transport credentials stay separate. The state's atomic JSON file contains thread IDs, cursors and recent user-message IDs, never transcript bodies or secrets. Logs contain event labels, numeric counts, timings and HTTP status, not prompts, command output or tokens. The reader does receive transcript frames in memory; use a narrow thread scope. There are no outbound webhooks, global Capy streams, fake keep-alives, scheduled model runs, automated message retries, or automatic deployment in this project.
