# Findings

## Issues Addressed

### 1. Idempotency ignored `workspaceId`
- **How to reproduce:** Enqueue a job for `ws-a` with `requestId: 'req-1'`, then enqueue a job for `ws-b` with `requestId: 'req-1'`.
- **Observed behavior:** `enqueue` matched only on `job.requestId === requestId`, returning `ws-a`'s job instead of creating an independent job for `ws-b`.
- **Expected behavior:** Idempotency is scoped to the `(workspaceId, requestId)` pair; different workspaces can reuse the same `requestId` independently, while replays with the same pair return the existing row with its original `destination` and `scheduledAt`.
- **Change:** Replaced `jobs.find(job => job.requestId === requestId)` with a two-level `Map` (`jobsByWorkspace`: `workspaceId -> requestId -> job`) in `queue.mjs`.
- **Test:** `idempotency scopes by (workspaceId, requestId) and preserves original job` in `test/queue.test.mjs` verifies independent `id`s across workspaces and replay preservation across `queued`, `sent`, and `cancelled` states.

### 2. Due-time boundary (`<` vs `<=`) and cancelled jobs reaching the publisher
- **How to reproduce:** Enqueue a job with `scheduledAt === now` or cancel a due job before calling `processDue(now)`.
- **Observed behavior:** `job.scheduledAt < now` skipped jobs scheduled exactly at `now`, and `job.status !== 'sent' && job.status !== 'failed'` allowed `cancelled` jobs to be passed to `publish`.
- **Expected behavior:** Jobs with `scheduledAt <= now` and `status === 'queued'` are due; future and cancelled jobs never reach `publish`.
- **Change:** Filtered `due` by `job.status === 'queued' && job.scheduledAt <= now`, and added an in-loop `if (job.status !== 'queued') continue;` guard so jobs cancelled mid-pass are also skipped.
- **Test:** `processes jobs due at or before now in scheduledAt then enqueue order, skipping future and cancelled` and `skips a job cancelled mid-pass while an earlier job is sending` in `test/queue.test.mjs`.

### 3. Global daily limit and early `return` blocking other workspaces
- **How to reproduce:** Set `dailyLimit: 1`, enqueue two due jobs for `ws-a` and one for `ws-b`, then call `processDue(now)`.
- **Observed behavior:** `sent` counted all `sent` jobs globally across all workspaces and all days, and `if (sent >= dailyLimit) return;` exited `processDue` immediately, starving `ws-b` and ignoring UTC day boundaries.
- **Expected behavior:** `dailyLimit` is counted per `workspaceId` and per UTC calendar day (`Math.floor(epochMs / 86_400_000)` using `sentAt`), full workspaces stay `queued` while other workspaces continue, and a new UTC day resets capacity.
- **Change:** Computed `sentTodayByWorkspace` for `getUtcDayKey(now)` from `sent` jobs' `sentAt` timestamps and used `continue` instead of `return` when a workspace hits `dailyLimit`.
- **Test:** `enforces dailyLimit per workspace and UTC day without blocking other workspaces` in `test/queue.test.mjs`.

### 4. Retry threshold off-by-one, error rethrow aborting the pass, and stale `lastError`
- **How to reproduce:** Have `publish` reject 3 times for one job while another eligible job is queued, or fail once and succeed on retry.
- **Observed behavior:** `job.attempts > MAX_ATTEMPTS` required 4 failures to reach `'failed'`, `throw error;` aborted `processDue` so remaining jobs did not run, and `lastError` remained populated after a subsequent success.
- **Expected behavior:** Failures 1 and 2 leave the job `'queued'`; the 3rd failure (`job.attempts >= MAX_ATTEMPTS`) marks it `'failed'`. `processDue` records `lastError` and continues to other eligible jobs. A later success sets `lastError = null`.
- **Change:** Removed `throw error;`, changed the terminal check to `job.attempts >= MAX_ATTEMPTS`, and cleared `job.lastError = null` on success in `runProcessDue`.
- **Test:** `retries up to 3 failures, continues other jobs, clears error on success, and consumes no quota on failure` in `test/queue.test.mjs`.

### 5. Overlapping `processDue` calls and `'sending'` state
- **How to reproduce:** Invoke `processDue(now)` twice without awaiting the first call while `publish` is still pending, or call `cancel(id)` while `publish` is awaiting.
- **Observed behavior:** Both calls entered `processDue` concurrently, could double-publish the same job, could exceed `dailyLimit`, and left `job.status` as `'queued'` during `publish`, allowing `cancel(id)` to return `true` mid-publish.
- **Expected behavior:** Each `processDue` call finishes its own pass, a job publishes at most once at a time, `cancel(id)` returns `false` once handed to `publish`, overlapping calls respect `dailyLimit`, and a later/overlapping call can retry a previous call's failure after the first call finishes.
- **Change:** Added a FIFO mutex (`isProcessing` + `waitQueue`) around `runProcessDue` in `processDue`, and transitioned `job.status = 'sending'` before `await publish({ ...job })`.
- **Test:** `overlapping processDue calls serialize safely, respect dailyLimit, block cancel during sending, and retry failures` and `overlapping processDue retries a previous failure after the first call finishes` in `test/queue.test.mjs`.

## Tradeoffs & Uncovered Cases

- **Tradeoff (serialized `processDue` vs. concurrent multi-job publishing):** Serializing `processDue` passes with a FIFO queue guarantees strict `dailyLimit` accounting, prevents double-publishing, and ensures an overlapping call retries a failure from the prior call without complex reservation/rollback logic. The tradeoff is lower throughput if multiple workspaces have slow publishers and could otherwise publish in parallel.
- **Uncovered case:** Input validation for malformed inputs (e.g., `dailyLimit <= 0`, `NaN` timestamps, missing fields) is not added because the requirements specify well-formed caller inputs. Also, the local environment runs Node `v20.19.6` rather than Node 22+, though no Node 22-specific APIs were used.

## Tools Used & Verification

- **Tools:** Antigravity AI coding assistant (Gemini Hydrogen) to analyze requirements, edit `queue.mjs`, write `test/queue.test.mjs` and `FINDINGS.md`, and run `node --test`.
- **Verification:** Reviewed all code changes line-by-line against every requirement in `README.md` and ran `npm test` (`node --test`), confirming all 9 tests pass.
