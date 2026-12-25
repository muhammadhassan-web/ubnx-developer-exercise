import test from 'node:test';
import assert from 'node:assert/strict';
import { createQueue } from '../queue.mjs';

test('deduplicates by (workspaceId, requestId) independently per workspace', async () => {
  const published = [];
  const queue = createQueue({
    dailyLimit: 10,
    publish: async job => published.push(`${job.workspaceId}:${job.destination}`),
  });

  const t0 = Date.UTC(2027, 0, 5, 10);
  const a1 = queue.enqueue({ workspaceId: 'ws-a', requestId: 'r1', destination: 'd1', scheduledAt: t0 });
  const a2 = queue.enqueue({ workspaceId: 'ws-a', requestId: 'r1', destination: 'd2', scheduledAt: t0 + 5000 });
  const b1 = queue.enqueue({ workspaceId: 'ws-b', requestId: 'r1', destination: 'd3', scheduledAt: t0 });

  assert.equal(a2.id, a1.id);
  assert.equal(a2.destination, 'd1');
  assert.notEqual(b1.id, a1.id);

  await queue.processDue(t0);
  assert.deepEqual(published, ['ws-a:d1', 'ws-b:d3']);
});

test('publishes jobs due at exact now, skips future and cancelled jobs', async () => {
  const published = [];
  const exact = Date.UTC(2027, 0, 5, 12);
  const queue = createQueue({
    dailyLimit: 10,
    publish: async job => published.push(job.requestId),
  });

  const j1 = queue.enqueue({ workspaceId: 'ws', requestId: 'exact', destination: 'c', scheduledAt: exact });
  queue.enqueue({ workspaceId: 'ws', requestId: 'future', destination: 'c', scheduledAt: exact + 1 });
  const j3 = queue.enqueue({ workspaceId: 'ws', requestId: 'cancel-me', destination: 'c', scheduledAt: exact - 10 });

  assert.equal(queue.cancel(j3.id), true);
  assert.equal(queue.cancel(j3.id), false);

  await queue.processDue(exact);
  assert.deepEqual(published, ['exact']);
  assert.equal(queue.list().find(j => j.id === j1.id).status, 'sent');
});

test('enforces dailyLimit per workspace and UTC day, and retries up to 3 failures', async () => {
  const day1 = Date.UTC(2027, 0, 5, 10);
  const day2 = Date.UTC(2027, 0, 6, 10);
  const calls = [];

  const queue = createQueue({
    dailyLimit: 1,
    publish: async job => {
      calls.push(job.requestId);
      if (job.requestId === 'flaky') throw new Error('boom');
    },
  });

  queue.enqueue({ workspaceId: 'ws-a', requestId: 'flaky', destination: 'c', scheduledAt: day1 });
  queue.enqueue({ workspaceId: 'ws-a', requestId: 'a2', destination: 'c', scheduledAt: day1 });
  queue.enqueue({ workspaceId: 'ws-b', requestId: 'b1', destination: 'c', scheduledAt: day1 });

  // Attempt 1 for flaky (fails, stays queued), b1 still runs under ws-b quota
  await queue.processDue(day1);
  assert.deepEqual(calls, ['flaky', 'b1']);

  // Attempt 2 for flaky (fails, stays queued)
  await queue.processDue(day1);
  assert.equal(queue.list().find(j => j.requestId === 'flaky').status, 'queued');

  // Attempt 3 for flaky (fails, becomes terminally failed)
  await queue.processDue(day1);
  const flakyAfter3 = queue.list().find(j => j.requestId === 'flaky');
  assert.equal(flakyAfter3.status, 'failed');
  assert.equal(flakyAfter3.attempts, 3);
  assert.equal(flakyAfter3.lastError, 'boom');

  // Day 2 opens new capacity for ws-a's remaining queued job
  await queue.processDue(day2);
  assert.equal(queue.list().find(j => j.requestId === 'a2').status, 'sent');
});

test('prevents duplicate concurrent publishes and blocks cancel while sending', async () => {
  let releasePublish;
  let publishCount = 0;
  let cancelDuringPublish = null;

  const queue = createQueue({
    dailyLimit: 5,
    publish: async job => {
      publishCount += 1;
      cancelDuringPublish = queue.cancel(job.id);
      await new Promise(resolve => {
        releasePublish = resolve;
      });
    },
  });

  const t0 = Date.UTC(2027, 0, 5, 10);
  queue.enqueue({ workspaceId: 'ws', requestId: 'r1', destination: 'c', scheduledAt: t0 });

  const p1 = queue.processDue(t0);
  const p2 = queue.processDue(t0);

  await new Promise(resolve => setImmediate(resolve));
  assert.equal(publishCount, 1);
  assert.equal(cancelDuringPublish, false);

  releasePublish();
  await Promise.all([p1, p2]);
  assert.equal(publishCount, 1);
});

test('clears lastError after a later successful publish', async () => {
  let shouldFail = true;
  const t0 = Date.UTC(2027, 0, 5, 10);
  const queue = createQueue({
    dailyLimit: 5,
    publish: async () => {
      if (shouldFail) throw new Error('temporary');
    },
  });

  const job = queue.enqueue({ workspaceId: 'ws', requestId: 'r1', destination: 'c', scheduledAt: t0 });
  await queue.processDue(t0);
  assert.equal(queue.list()[0].lastError, 'temporary');

  shouldFail = false;
  await queue.processDue(t0 + 1000);
  const updated = queue.list().find(j => j.id === job.id);
  assert.equal(updated.status, 'sent');
  assert.equal(updated.lastError, null);
});