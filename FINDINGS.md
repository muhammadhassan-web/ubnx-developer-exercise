# Findings

## 1. Cross-workspace requestId collision
- **Reproduce:** Enqueue `requestId: "r1"` for `workspaceId: "ws-a"`, then again for `workspaceId: "ws-b"`.
- **Observed:** Returned `ws-a`'s job instead of creating a separate `ws-b` job.
- **Expected:** Deduplicate only on the `(workspaceId, requestId)` pair.
- **Change:** Updated `enqueue` in `queue.mjs` to match both `workspaceId` and `requestId`.
- **Test:** `deduplicates by (workspaceId, requestId) independently per workspace` in `test/smoke.test.mjs` catches this because `b1.id` equals `a1.id` on the starter code.

## 2. Due-time boundary and status filtering in processDue
- **Reproduce:** Enqueue a job with `scheduledAt === now`, and cancel another queued job before calling `processDue(now)`.
- **Observed:** `< now` skipped exact-timestamp jobs, and the status filter allowed non-queued rows.
- **Expected:** Process only `queued` jobs with `scheduledAt <= now`.
- **Change:** Changed the comparator to `scheduledAt <= now` and restricted eligibility to `status === 'queued'`.
- **Test:** `publishes jobs due at exact now, skips future and cancelled jobs` in `test/smoke.test.mjs`.

## 3. Global quota instead of per-workspace, per-UTC-day quota
- **Reproduce:** Set `dailyLimit: 1`, then enqueue one job for `ws-a` and one for `ws-b` on the same UTC day.
- **Observed:** `ws-b` was blocked after `ws-a` published.
- **Expected:** Track quota separately per `(workspaceId, UTC day)` using `sentAt`.
- **Change:** Added `utcDayKey(epochMs)` and `sentCountFor(workspaceId, dayKey)` so a full workspace stays queued while other workspaces proceed.
- **Test:** `enforces dailyLimit per workspace and UTC day, and retries up to 3 failures` in `test/smoke.test.mjs`.

## 4. Retry off-by-one, loop abort, and stale lastError
- **Reproduce:** Make `publish` reject three times for one job while another eligible job is queued, and test a job that fails once then succeeds.
- **Observed:** Throwing inside `catch` aborted the loop, jobs needed 4 failures to become `failed`, and `lastError` stayed set after a later success.
- **Expected:** Record errors without aborting other jobs, mark `failed` on the 3rd failed attempt, and clear `lastError` on success.
- **Change:** Removed the re-throw, changed the terminal check to `job.attempts >= MAX_ATTEMPTS`, and reset `job.lastError = null` on success.
- **Test:** `enforces dailyLimit per workspace and UTC day, and retries up to 3 failures` and `clears lastError after a later successful publish` in `test/smoke.test.mjs`.

## 5. Concurrent processDue races and cancel window
- **Reproduce:** Call `processDue(now)` twice concurrently and invoke `cancel(id)` inside `publish`.
- **Observed:** Overlapping calls could double-dispatch jobs or exceed quota, and `cancel` could mutate a job already handed to `publish`.
- **Expected:** Single-flight execution per job, reserved quota while sending, and `cancel(id)` returning `false` once sending begins.
- **Change:** Added `inFlightIds`, `reservedByDayWorkspace`, the `'sending'` status transition before `publish`, and a `withLock` promise serializer around state and quota updates.
- **Test:** `prevents duplicate concurrent publishes and blocks cancel while sending` in `test/smoke.test.mjs`.

## Tradeoffs and uncovered cases
- Quota reservations are released using the starting `dayKey` of the `processDue` call; if a caller passes a `now` that crosses UTC midnight mid-flight, tracking remains scoped to the starting day.
- All state is kept in memory with no persistence or vendor-timeout reconciliation (per scope).

## Tools and verification
- Built in VS Code with Node.js 22+ (`node --test`), Git, and AI coding assistance.
- Verified by reviewing the diff in `queue.mjs` and running `npm test` (5/5 tests passing).