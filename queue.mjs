const MAX_ATTEMPTS = 3;
const MS_PER_DAY = 24 * 60 * 60 * 1000;

function utcDayKey(epochMs) {
  return Math.floor(epochMs / MS_PER_DAY);
}

export function createQueue({ dailyLimit, publish }) {
  if (!Number.isInteger(dailyLimit) || dailyLimit <= 0) {
    throw new RangeError('dailyLimit must be a positive integer');
  }

  const jobs = [];
  const inFlightIds = new Set();
  const reservedByDayWorkspace = new Map();
  let nextId = 1;
  let stateLock = Promise.resolve();

  function withLock(fn) {
    const next = stateLock.then(fn, fn);
    stateLock = next.catch(() => {});
    return next;
  }

  function quotaKey(dayKey, workspaceId) {
    return `${dayKey}:${workspaceId}`;
  }

  function sentCountFor(workspaceId, dayKey) {
    return jobs.filter(
      job =>
        job.workspaceId === workspaceId &&
        job.status === 'sent' &&
        job.sentAt !== null &&
        utcDayKey(job.sentAt) === dayKey
    ).length;
  }

  function enqueue({ workspaceId, requestId, destination, scheduledAt }) {
    const existing = jobs.find(
      job => job.workspaceId === workspaceId && job.requestId === requestId
    );
    if (existing) return { ...existing };

    const job = {
      id: String(nextId++),
      workspaceId,
      requestId,
      destination,
      scheduledAt,
      status: 'queued',
      attempts: 0,
      sentAt: null,
      lastError: null,
    };
    jobs.push(job);
    return { ...job };
  }

  function cancel(id) {
    const job = jobs.find(row => row.id === id);
    if (!job || job.status !== 'queued' || inFlightIds.has(job.id)) {
      return false;
    }
    job.status = 'cancelled';
    return true;
  }

  function list() {
    return jobs.map(job => ({ ...job }));
  }

  async function processDue(now) {
    const dayKey = utcDayKey(now);

    const candidates = await withLock(() => {
      const due = jobs
        .filter(
          job =>
            job.status === 'queued' &&
            !inFlightIds.has(job.id) &&
            job.scheduledAt <= now
        )
        .sort(
          (a, b) => a.scheduledAt - b.scheduledAt || Number(a.id) - Number(b.id)
        );

      const selected = [];
      for (const job of due) {
        const key = quotaKey(dayKey, job.workspaceId);
        const sent = sentCountFor(job.workspaceId, dayKey);
        const reserved = reservedByDayWorkspace.get(key) ?? 0;
        if (sent + reserved >= dailyLimit) continue;

        reservedByDayWorkspace.set(key, reserved + 1);
        inFlightIds.add(job.id);
        job.status = 'sending';
        job.attempts += 1;
        selected.push(job);
      }
      return selected;
    });

    for (const job of candidates) {
      const key = quotaKey(dayKey, job.workspaceId);
      try {
        await publish({ ...job });
        await withLock(() => {
          job.status = 'sent';
          job.sentAt = now;
          job.lastError = null;
        });
      } catch (error) {
        await withLock(() => {
          job.lastError = error instanceof Error ? error.message : String(error);
          job.status = job.attempts >= MAX_ATTEMPTS ? 'failed' : 'queued';
        });
      } finally {
        await withLock(() => {
          inFlightIds.delete(job.id);
          const current = reservedByDayWorkspace.get(key) ?? 0;
          if (current <= 1) {
            reservedByDayWorkspace.delete(key);
          } else {
            reservedByDayWorkspace.set(key, current - 1);
          }
        });
      }
    }
  }

  return { enqueue, cancel, list, processDue };
}