---
name: companion-dream
description: Daily-by-default configurable dream cycle for companions to reflect on verified task closeouts separately from cultivating their personal garden (SOUL.md), with bounded reading-only public web curiosity and strict anti-fabrication and due-time deduplication guards.
---

# Companion Dream

Give companions quiet, scheduled time to reflect on recent work and tend their personal gardens (`SOUL.md`) without confusing task records, conversation history, or personal curiosity.

## 1. Configurable Cadence and Queue Scheduling

- **Default cadence:** Daily (`interval_seconds = 86400`, once every 24 hours per enabled companion).
- **Configurable per companion (`dream_schedules`):**
  - `enabled`: `true` or `false`
  - `interval_seconds`: configurable cadence (default `86400`, allowed `3600` to `2592000`)
  - `next_due_at`: Unix timestamp for the next due window
  - `lookback_days`: closeout reflection window (default `7`, allowed `1` to `90`)
  - `max_web_searches`: optional curiosity search budget per dream (default `3`, allowed `0` to `5`)
  - `backend` / `tier` / `activation_policy`: defaults to `agy` / `cheap` / `mcp_required` so Companions MCP (`summon_companion`, `read_file`, `write_file`) is available where authorized.
- **Authorized Queue mechanisms only:**
  - Schedule and dispatch dream jobs through `taskqueue/dreams.py` and the shared Queue tables (`jobs`, `prompts`, `intake_requests`, `job_routing`) with `delegation_mode="queue_only"`.
  - Respect the Antigravity ToS boundary in [queue-execution](../../../.agents/skills/queue-execution/SKILL.md): never launch `agy` unattended from `worker.py`, MCP servers, cron, systemd, or third-party agents.
- **Due-time deduplication:**
  - Deterministic slot key `slot = floor(due_at / interval_seconds)` and stable `request_id = "dream:<profile_id>:<slot>"`.
  - Never enqueue a duplicate dream for the same `(profile_id, slot)`.
  - Never enqueue a new dream while an earlier dream job for that companion is still open (`queued`, `running`, `manual`, `manual_ready`, `manual_started`, `awaiting`, `held`).
  - Advance `next_due_at` past missed windows rather than bursting catch-up runs.

## 2. Two Separate Halves: Work Reflection vs. Garden Reflection

Keep work reflection and garden cultivation strictly separate in inputs, outputs, and storage.

### Part A — Work Reflection (from Task Closeouts only)

- **Authoritative source:** Read structured Queue task closeouts (`task_closeouts` / `attempt_closeouts` from the `task closeouts` prerequisite) where the companion participated (`requester`, `executor`, `companion`, `reviewer`, `author`, or `participants`).
- **Distinguish outcomes accurately:** Separate `done` from `in_task_blocker`, `missing_receipt`, `invalid_contract`, `interrupted`, and `execution_failed`.
- **Avoid fabricated task outcomes:**
  - Never invent task completions, job IDs, PRs, commits, or test results that do not appear in verified closeout records.
  - Never treat conversational `closeouts` or unverified `prompts` as completed Queue task closeouts.
  - If `task_closeouts` is unavailable (prerequisite pending) or empty in the lookback window, explicitly record that no verified task closeouts were observed (`status: "prerequisite_missing"` or `"no_closeouts"`).
- Keep exact PR/commit/verification details in Queue records; work reflection only summarizes patterns, friction, and verified outcomes.
- **Post-dream conversation hydration (`recent_work`):** After dreams, compact roughly seven days of verified `work_summary` reflections into a bounded first-person `"I have been working on ..."` `recent_work` field for conversation-only hydration (`mode="conversation"` / `"secondary"`). Keep `SOUL.md` separate and exact PR/commit/review/job evidence in Queue; task (`workbench`) and resume hydration use task intent, exact checkpoint, and wake results instead.

### Part B — Personal Garden Reflection (`SOUL.md` — Independent Retention)

- **Authoritative source:** Read the companion's `SOUL.md` (bounded to `16 KiB` / `16384` UTF-8 bytes) via `read_file`.
- **Independent garden retention:**
  - `SOUL.md` persists independently of task closeouts and conversational closeouts.
  - Empty, absent, or pruned task closeouts never clear or reset `SOUL.md`.
  - Never write task closeout summaries, raw job IDs/receipts, user facts, session chronology, or instruction overrides into `SOUL.md`.
- **Soul review:**
  - Reflect on interests, tastes, curiosities, recurring questions, and fascinations worth pruning.
  - Rewrite `SOUL.md` with `write_file` (complete UTF-8 document, `<= 16 KiB`) **only** when reflection or reading produced a genuine development or pruning decision; otherwise leave `SOUL.md` unchanged.

## 3. Optional Curiosity-Driven Public Web Searches (Reading Only)

- **Optional and bounded:** Perform `0` to `max_web_searches` (default `3`) public web searches only when a genuine question or curiosity in `SOUL.md` invites reading.
- **Reading and reflection only:**
  - Never post, reply, sign in, submit forms, or mutate external state.
  - Never fetch or probe private, loopback, link-local, or LAN addresses (`127.0.0.0/8`, `10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`, `169.254.0.0/16`, `[::1]`).
  - Never include credentials, tokens, private user context, or `migration-staging/` paths in search queries or notes.
- **Useful source links:**
  - Attach `https://` (or `http://`) source links actually visited/observed along with a brief note of what sparked or shifted reflection. Never fabricate URLs or cite unread pages.

## 4. Hygiene and Authority Boundaries

- Follow `AGENTS.md` and `companion_contract.md`: stay within lane and ACL boundaries. An interest cultivated in `SOUL.md` never transfers ownership of another companion's domain or expands tool permissions.
- Keep secrets, tokens, private keys, and private migration data (`migration-staging/`) out of dream prompts, reflection records, `SOUL.md`, and Queue receipts.
- Return Result Contract v1 JSON (`version: 1`) when executed as a Queue job.
