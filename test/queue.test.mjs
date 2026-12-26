import test from 'node:test';
import assert from 'node:assert/strict';
import { createQueue } from '../queue.mjs';

test('idempotency scopes by (workspaceId, requestId) and preserves original job', async () => {
  const queue = createQueue({ dailyLimit: 5, publish: async () => {} });
  const t1 = Date.UTC(2027, 0, 5, 10);
  const t2 = Date.UTC(2027, 0, 5, 12);

  const a1 = queue.enqueue({
    workspaceId: 'ws-a',
    requestId: 'req-1',
    destination: 'chan-a',
    scheduledAt: t1,
  });
  const b1 = queue.enqueue({
    workspaceId: 'ws-b',
    requestId: 'req-1',
    destination: 'chan-b',
    scheduledAt: t2,
  });

  assert.notEqual(a1.id, b1.id);
  assert.equal(queue.list().length, 2);

  const replayQueued = queue.enqueue({
    workspaceId: 'ws-a',
    requestId: 'req-1',
    destination: 'chan-other',
    scheduledAt: t2,
  });
  assert.equal(replayQueued.id, a1.id);
  assert.equal(replayQueued.destination, 'chan-a');
  assert.equal(replayQueued.scheduledAt, t1);

  await queue.processDue(t1);
  const replaySent = queue.enqueue({
    workspaceId: 'ws-a',
    requestId: 'req-1',
    destination: 'chan-other',
    scheduledAt: t2,
  });
  assert.equal(replaySent.status, 'sent');
  assert.equal(replaySent.destination, 'chan-a');

  assert.equal(queue.cancel(b1.id), true);
  const replayCancelled = queue.enqueue({
    workspaceId: 'ws-b',
    requestId: 'req-1',
    destination: 'chan-other',
    scheduledAt: t1,
  });
  assert.equal(replayCancelled.status, 'cancelled');
  assert.equal(replayCancelled.destination, 'chan-b');
  assert.equal(replayCancelled.scheduledAt, t2);
});

test('processes jobs due at or before now in scheduledAt then enqueue order, skipping future and cancelled', async () => {
  const published = [];
  const queue = createQueue({
    dailyLimit: 10,
    publish: async job => published.push(job.requestId),
  });

  const t10 = Date.UTC(2027, 0, 5, 10);
  const t11 = Date.UTC(2027, 0, 5, 11);
  const t12 = Date.UTC(2027, 0, 5, 12);

  queue.enqueue({ workspaceId: 'ws', requestId: 'at-11-first', destination: 'c', scheduledAt: t11 });
  const toCancel = queue.enqueue({ workspaceId: 'ws', requestId: 'cancelled', destination: 'c', scheduledAt: t10 });
  queue.enqueue({ workspaceId: 'ws', requestId: 'at-10', destination: 'c', scheduledAt: t10 });
  queue.enqueue({ workspaceId: 'ws', requestId: 'at-11-second', destination: 'c', scheduledAt: t11 });
  queue.enqueue({ workspaceId: 'ws', requestId: 'future-12', destination: 'c', scheduledAt: t12 });

  assert.equal(queue.cancel(toCancel.id), true);

  await queue.processDue(t11);
  assert.deepEqual(published, ['at-10', 'at-11-first', 'at-11-second']);
});

test('skips a job cancelled mid-pass while an earlier job is sending', async () => {
  const published = [];
  let secondId;
  let queue;

  queue = createQueue({
    dailyLimit: 10,
    publish: async job => {
      published.push(job.id);
      if (job.requestId === 'first') {
        assert.equal(queue.cancel(secondId), true);
      }
    },
  });

  const now = Date.UTC(2027, 0, 5, 10);
  const first = queue.enqueue({ workspaceId: 'ws', requestId: 'first', destination: 'c', scheduledAt: now });
  const second = queue.enqueue({ workspaceId: 'ws', requestId: 'second', destination: 'c', scheduledAt: now });
  secondId = second.id;

  await queue.processDue(now);
  assert.deepEqual(published, [first.id]);
  assert.equal(queue.list().find(j => j.id === second.id).status, 'cancelled');
});

test('enforces dailyLimit per workspace and UTC day without blocking other workspaces', async () => {
  const published = [];
  const queue = createQueue({
    dailyLimit: 1,
    publish: async job => published.push(`${job.workspaceId}:${job.requestId}`),
  });

  const day1End = Date.UTC(2027, 0, 5, 23, 59, 59, 999);
  const day2Start = Date.UTC(2027, 0, 6, 0, 0, 0, 0);

  queue.enqueue({ workspaceId: 'ws-a', requestId: 'a1', destination: 'c', scheduledAt: day1End });
  queue.enqueue({ workspaceId: 'ws-a', requestId: 'a2', destination: 'c', scheduledAt: day1End });
  queue.enqueue({ workspaceId: 'ws-b', requestId: 'b1', destination: 'c', scheduledAt: day1End });

  await queue.processDue(day1End);
  assert.deepEqual(published, ['ws-a:a1', 'ws-b:b1']);
  assert.equal(queue.list().find(j => j.requestId === 'a2').status, 'queued');

  await queue.processDue(day2Start);
  assert.deepEqual(published, ['ws-a:a1', 'ws-b:b1', 'ws-a:a2']);
  const a2 = queue.list().find(j => j.requestId === 'a2');
  assert.equal(a2.status, 'sent');
  assert.equal(a2.sentAt, day2Start);
});

test('retries up to 3 failures, continues other jobs, clears error on success, and consumes no quota on failure', async () => {
  let failFlaky = true;
  const published = [];

  const queue = createQueue({
    dailyLimit: 2,
    publish: async job => {
      if (job.requestId === 'always-fail') {
        throw new Error(`boom-${job.attempts}`);
      }
      if (job.requestId === 'flaky' && failFlaky) {
        throw new Error('temporary');
      }
      published.push(job.requestId);
    },
  });

  const now = Date.UTC(2027, 0, 5, 10);
  queue.enqueue({ workspaceId: 'ws', requestId: 'always-fail', destination: 'c', scheduledAt: now });
  queue.enqueue({ workspaceId: 'ws', requestId: 'flaky', destination: 'c', scheduledAt: now });
  queue.enqueue({ workspaceId: 'ws', requestId: 'healthy', destination: 'c', scheduledAt: now });

  // Pass 1: always-fail (1st fail -> queued), flaky (1st fail -> queued), healthy (sent)
  await queue.processDue(now);
  assert.deepEqual(published, ['healthy']);
  let rows = queue.list();
  assert.equal(rows[0].status, 'queued');
  assert.equal(rows[0].attempts, 1);
  assert.equal(rows[0].lastError, 'boom-1');
  assert.equal(rows[1].status, 'queued');
  assert.equal(rows[1].attempts, 1);
  assert.equal(rows[1].lastError, 'temporary');

  // Pass 2: always-fail (2nd fail -> queued), flaky succeeds (clears lastError, consumes 2nd quota slot)
  failFlaky = false;
  await queue.processDue(now);
  assert.deepEqual(published, ['healthy', 'flaky']);
  rows = queue.list();
  assert.equal(rows[0].status, 'queued');
  assert.equal(rows[0].attempts, 2);
  assert.equal(rows[0].lastError, 'boom-2');
  assert.equal(rows[1].status, 'sent');
  assert.equal(rows[1].attempts, 2);
  assert.equal(rows[1].lastError, null);

  // Pass 3 on next day: always-fail reaches 3rd failure -> terminally failed
  const nextDay = Date.UTC(2027, 0, 6, 10);
  await queue.processDue(nextDay);
  rows = queue.list();
  assert.equal(rows[0].status, 'failed');
  assert.equal(rows[0].attempts, 3);
  assert.equal(rows[0].lastError, 'boom-3');
  assert.equal(queue.cancel(rows[0].id), false);
});

test('overlapping processDue calls serialize safely, respect dailyLimit, block cancel during sending, and retry failures', async () => {
  let releaseFirst;
  let firstStartedResolve;
  const firstStarted = new Promise(resolve => {
    firstStartedResolve = resolve;
  });

  const calls = [];
  const queue = createQueue({
    dailyLimit: 1,
    publish: async job => {
      calls.push(`${job.requestId}#${job.attempts}`);
      if (job.requestId === 'j1' && job.attempts === 1) {
        firstStartedResolve();
        await new Promise(resolve => {
          releaseFirst = resolve;
        });
        throw new Error('first attempt failed');
      }
    },
  });

  const now = Date.UTC(2027, 0, 5, 10);
  const j1 = queue.enqueue({ workspaceId: 'ws', requestId: 'j1', destination: 'c', scheduledAt: now });
  queue.enqueue({ workspaceId: 'ws', requestId: 'j2', destination: 'c', scheduledAt: now });

  const p1 = queue.processDue(now);
  await firstStarted;

  // While j1 is in-flight: status is 'sending' and cancel returns false
  assert.equal(queue.list()[0].status, 'sending');
  assert.equal(queue.cancel(j1.id), false);

  // Start overlapping processDue while p1 is still in-flight
  const p2 = queue.processDue(now);

  // Let p1's first publish reject -> p1 moves on to publish j2 (consumes dailyLimit=1)
  // Then p2 runs and sees dailyLimit=1 reached, so j1 is not retried past dailyLimit
  releaseFirst();
  await Promise.all([p1, p2]);

  assert.deepEqual(calls, ['j1#1', 'j2#1']);
  const rows = queue.list();
  assert.equal(rows[0].status, 'queued');
  assert.equal(rows[0].attempts, 1);
  assert.equal(rows[1].status, 'sent');
});

test('overlapping processDue retries a previous failure after the first call finishes', async () => {
  let releaseFirst;
  let firstStartedResolve;
  const firstStarted = new Promise(resolve => {
    firstStartedResolve = resolve;
  });

  const calls = [];
  const queue = createQueue({
    dailyLimit: 5,
    publish: async job => {
      calls.push(`${job.requestId}#${job.attempts}`);
      if (job.attempts === 1) {
        firstStartedResolve();
        await new Promise(resolve => {
          releaseFirst = resolve;
        });
        throw new Error('transient');
      }
    },
  });

  const now = Date.UTC(2027, 0, 5, 10);
  queue.enqueue({ workspaceId: 'ws', requestId: 'j1', destination: 'c', scheduledAt: now });

  const p1 = queue.processDue(now);
  await firstStarted;
  const p2 = queue.processDue(now);

  releaseFirst();
  await Promise.all([p1, p2]);

  assert.deepEqual(calls, ['j1#1', 'j1#2']);
  const [row] = queue.list();
  assert.equal(row.status, 'sent');
  assert.equal(row.attempts, 2);
  assert.equal(row.lastError, null);
});

test('list returns detached snapshots in enqueue order and cancel rejects non-queued states', async () => {
  const queue = createQueue({ dailyLimit: 5, publish: async () => {} });
  const t1 = Date.UTC(2027, 0, 5, 12);
  const t2 = Date.UTC(2027, 0, 5, 10);

  const first = queue.enqueue({ workspaceId: 'ws', requestId: 'first', destination: 'c', scheduledAt: t1 });
  const second = queue.enqueue({ workspaceId: 'ws', requestId: 'second', destination: 'c', scheduledAt: t2 });

  const snapshot = queue.list();
  assert.deepEqual(snapshot.map(j => j.id), [first.id, second.id]);

  // Mutating returned snapshot does not mutate internal state
  snapshot[0].status = 'sent';
  snapshot.push({ id: '999' });
  assert.equal(queue.list().length, 2);
  assert.equal(queue.list()[0].status, 'queued');

  assert.equal(queue.cancel('nonexistent'), false);
  assert.equal(queue.cancel(first.id), true);
  assert.equal(queue.cancel(first.id), false);

  await queue.processDue(t1);
  assert.equal(queue.cancel(second.id), false);
});
