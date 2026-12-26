const MAX_ATTEMPTS = 3;
const MS_PER_DAY = 86_400_000;

function getUtcDayKey(epochMs) {
  return Math.floor(epochMs / MS_PER_DAY);
}

export function createQueue({ dailyLimit, publish }) {
  const jobs = [];
  const jobsByWorkspace = new Map();
  let nextId = 1;
  let isProcessing = false;
  const waitQueue = [];

  function enqueue({ workspaceId, requestId, destination, scheduledAt }) {
    const existing = jobsByWorkspace.get(workspaceId)?.get(requestId);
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

    let workspaceJobs = jobsByWorkspace.get(workspaceId);
    if (!workspaceJobs) {
      workspaceJobs = new Map();
      jobsByWorkspace.set(workspaceId, workspaceJobs);
    }
    workspaceJobs.set(requestId, job);

    return { ...job };
  }

  function cancel(id) {
    const job = jobs.find(row => row.id === id);
    if (job?.status !== 'queued') return false;
    job.status = 'cancelled';
    return true;
  }

  function list() {
    return jobs.map(job => ({ ...job }));
  }

  async function runProcessDue(now) {
    const currentDay = getUtcDayKey(now);
    const due = jobs
      .filter(job => job.status === 'queued' && job.scheduledAt <= now)
      .sort((a, b) => a.scheduledAt - b.scheduledAt || Number(a.id) - Number(b.id));

    const sentTodayByWorkspace = new Map();
    for (const job of jobs) {
      if (job.status === 'sent' && job.sentAt !== null && getUtcDayKey(job.sentAt) === currentDay) {
        sentTodayByWorkspace.set(
          job.workspaceId,
          (sentTodayByWorkspace.get(job.workspaceId) ?? 0) + 1,
        );
      }
    }

    for (const job of due) {
      if (job.status !== 'queued') continue;

      const sentCount = sentTodayByWorkspace.get(job.workspaceId) ?? 0;
      if (sentCount >= dailyLimit) continue;

      job.status = 'sending';
      job.attempts += 1;
      try {
        await publish({ ...job });
        job.status = 'sent';
        job.sentAt = now;
        job.lastError = null;
        sentTodayByWorkspace.set(job.workspaceId, sentCount + 1);
      } catch (error) {
        job.lastError = error instanceof Error ? error.message : String(error);
        job.status = job.attempts >= MAX_ATTEMPTS ? 'failed' : 'queued';
      }
    }
  }

  async function processDue(now) {
    if (isProcessing) {
      await new Promise(resolve => waitQueue.push(resolve));
    }
    isProcessing = true;
    try {
      await runProcessDue(now);
    } finally {
      const next = waitQueue.shift();
      if (next) {
        next();
      } else {
        isProcessing = false;
      }
    }
  }

  return { enqueue, cancel, list, processDue };
}
