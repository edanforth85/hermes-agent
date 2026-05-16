# Telegram isolated-poller patch — status

## Goal
Port OpenClaw 2026.5.12 PR #81746 (isolated polling worker + durable
spool) to `gateway/platforms/telegram.py`. Move `start_polling()` out of
the gateway main process so an event-loop stall cannot back up Telegram
ingress.

## What's in this branch
- `gateway/platforms/telegram_polling_worker.py` — NEW. Standalone worker
  process. Runs PTB Application + start_polling, writes `update.to_dict()`
  to `${TG_SPOOL_DIR}/inbox/<padded-id>.json` atomically. Heartbeat to
  `${TG_HEARTBEAT_PATH}` every 30s. Token via env (never argv).

## What's NOT in this branch yet
The 5 surgical edits to `gateway/platforms/telegram.py` (state init,
connect() polling-branch replacement, helper methods, disconnect()
teardown, _handle_polling_network_error respawn). They were generated
against the deployed file (3744 LOC) — the work-tree file is 4835 LOC
(newer master with adaptive-batch-ingress and other changes). Anchors
need re-translation.

A working version of the diff against the 3744 LOC variant lives at:
- `/tmp/telegram_patched.py` (on docker1)
- `/opt/hermes-data/.rollback-snapshots/20260516T014514Z/telegram.py`
  (the original it was patched against)

## Deploy notes
- Spool path inside container is `/opt/data/.tg-spool` (bind-mounted from
  host `/opt/hermes-data/.tg-spool`). Don't use the host path inside the
  container.
- Hot-deploy via `docker cp` does NOT survive Swarm container replacement.
  Build a derived image and `docker service update --image` instead.

## Rollback
Host watchdog at `docker1:/home/pi/bin/rollback-watchdog.sh` reverts
`telegram.py` from a snapshot if no chat activity within 15 min of the
patch marker. Snapshot dir: `/opt/hermes-data/.rollback-snapshots/`.
