import {
  AdaptiveConcurrencyController,
  type ConcurrencyMetrics,
  type TaskResult,
} from './index';

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function delay(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

/** Task factory that always succeeds after `ms` milliseconds. */
function okTask(ms = 5): () => Promise<string> {
  return () => delay(ms).then(() => 'ok');
}

/** Task factory that always fails after `ms` milliseconds. */
function failTask(ms = 5): () => Promise<never> {
  return () => delay(ms).then(() => {
    throw new Error('boom');
  });
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe('AdaptiveConcurrencyController', () => {
  it('uses defaults when no options given', () => {
    const ctrl = new AdaptiveConcurrencyController();
    const m = ctrl.metrics();
    expect(m.concurrency).toBe(10);
    expect(m.inFlight).toBe(0);
    expect(m.totalCompleted).toBe(0);
  });

  it('clamps initialConcurrency to [min, max]', () => {
    const a = new AdaptiveConcurrencyController({
      minConcurrency: 5,
      maxConcurrency: 20,
      initialConcurrency: 99,
    });
    expect(a.metrics().concurrency).toBe(20);

    const b = new AdaptiveConcurrencyController({
      minConcurrency: 5,
      maxConcurrency: 20,
      initialConcurrency: -1,
    });
    expect(b.metrics().concurrency).toBe(5);
  });

  it('executes a single task successfully', async () => {
    const ctrl = new AdaptiveConcurrencyController({ maxConcurrency: 5 });
    const result = await ctrl.execute(okTask());
    expect(result.ok).toBe(true);
    expect(result.value).toBe('ok');
    expect(result.durationMs).toBeGreaterThanOrEqual(0);
    expect(ctrl.metrics().totalCompleted).toBe(1);
    expect(ctrl.metrics().totalSuccesses).toBe(1);
    expect(ctrl.metrics().totalFailures).toBe(0);
  });

  it('captures task failures without throwing', async () => {
    const ctrl = new AdaptiveConcurrencyController({ maxConcurrency: 5 });
    const result = await ctrl.execute(failTask());
    expect(result.ok).toBe(false);
    expect(result.value).toBeInstanceOf(Error);
    expect(ctrl.metrics().totalFailures).toBe(1);
  });

  it('runAll processes multiple tasks', async () => {
    const ctrl = new AdaptiveConcurrencyController({
      maxConcurrency: 5,
      initialConcurrency: 3,
    });
    const tasks = Array.from({ length: 10 }, () => okTask(2));
    const results = await ctrl.runAll(tasks);
    expect(results).toHaveLength(10);
    expect(results.every((r) => r.ok)).toBe(true);
    expect(ctrl.metrics().totalCompleted).toBe(10);
  });

  it('reduces concurrency when error rate is high', async () => {
    const ctrl = new AdaptiveConcurrencyController({
      minConcurrency: 1,
      maxConcurrency: 50,
      initialConcurrency: 10,
      targetSuccessRate: 0.9,
      decreaseFactor: 0.5,
      increaseBy: 1,
      windowSize: 10,
      warmupObservations: 5,
    });

    // Run enough failing tasks to trigger backoff
    const tasks = Array.from({ length: 10 }, () => failTask(1));
    await ctrl.runAll(tasks);

    const m = ctrl.metrics();
    // With 100% failure rate and decreaseFactor 0.5, concurrency should have dropped
    expect(m.concurrency).toBeLessThan(10);
    expect(m.backoffCount).toBeGreaterThan(0);
  });

  it('increases concurrency when success rate is healthy', async () => {
    const ctrl = new AdaptiveConcurrencyController({
      minConcurrency: 1,
      maxConcurrency: 50,
      initialConcurrency: 5,
      targetSuccessRate: 0.9,
      decreaseFactor: 0.7,
      increaseBy: 2,
      windowSize: 10,
      warmupObservations: 5,
    });

    const tasks = Array.from({ length: 20 }, () => okTask(1));
    await ctrl.runAll(tasks);

    // After many successes, concurrency should have increased from initial 5
    expect(ctrl.metrics().concurrency).toBeGreaterThan(5);
  });

  it('acquire/release act as a semaphore', async () => {
    const ctrl = new AdaptiveConcurrencyController({
      maxConcurrency: 2,
      initialConcurrency: 2,
    });

    let maxInFlight = 0;
    let currentInFlight = 0;

    const tasks = Array.from({ length: 10 }, () => {
      return async () => {
        await ctrl.acquire();
        currentInFlight++;
        maxInFlight = Math.max(maxInFlight, currentInFlight);
        await delay(10);
        currentInFlight--;
        ctrl.release();
      };
    });

    await Promise.all(tasks.map((fn) => fn()));
    expect(maxInFlight).toBeLessThanOrEqual(2);
  });

  it('reset clears all state', async () => {
    const ctrl = new AdaptiveConcurrencyController({
      initialConcurrency: 5,
      maxConcurrency: 50,
    });

    await ctrl.runAll(Array.from({ length: 5 }, () => okTask(1)));
    expect(ctrl.metrics().totalCompleted).toBe(5);

    ctrl.reset();
    const m = ctrl.metrics();
    expect(m.concurrency).toBe(5);
    expect(m.totalCompleted).toBe(0);
    expect(m.totalSuccesses).toBe(0);
    expect(m.totalFailures).toBe(0);
    expect(m.backoffCount).toBe(0);
    expect(m.inFlight).toBe(0);
  });

  it('idle() waits for in-flight tasks', async () => {
    const ctrl = new AdaptiveConcurrencyController({
      maxConcurrency: 5,
      initialConcurrency: 5,
    });

    // Start some tasks
    const p = ctrl.execute(okTask(50));

    // idle should resolve after the task completes
    await ctrl.idle();
    await p; // ensure no unhandled rejection
    expect(ctrl.metrics().inFlight).toBe(0);
  });

  it('metrics returns a snapshot with all fields', async () => {
    const ctrl = new AdaptiveConcurrencyController({ maxConcurrency: 5 });
    await ctrl.execute(okTask(1));

    const m: ConcurrencyMetrics = ctrl.metrics();
    expect(m).toHaveProperty('concurrency');
    expect(m).toHaveProperty('inFlight');
    expect(m).toHaveProperty('successRate');
    expect(m).toHaveProperty('totalCompleted');
    expect(m).toHaveProperty('totalSuccesses');
    expect(m).toHaveProperty('totalFailures');
    expect(m).toHaveProperty('avgDurationMs');
    expect(m).toHaveProperty('backoffCount');
  });

  it('TaskResult type is correct for success and failure', async () => {
    const ctrl = new AdaptiveConcurrencyController({ maxConcurrency: 5 });

    const okRes: TaskResult<string> = await ctrl.execute(okTask());
    expect(okRes.ok).toBe(true);
    if (okRes.ok) {
      expect(typeof okRes.value).toBe('string');
    }

    const failRes: TaskResult<never> = await ctrl.execute(failTask());
    expect(failRes.ok).toBe(false);
    if (!failRes.ok) {
      expect(failRes.value).toBeInstanceOf(Error);
    }
  });
});
