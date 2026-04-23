/**
 * ts-adaptive-concurrency
 *
 * Adaptive concurrency control for TypeScript — dynamically adjusts parallel
 * task throughput based on real-time error rates and latency signals.
 * Inspired by TCP congestion control (AIMD) and AWS adaptive concurrency.
 */

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

/** Configuration options for the AdaptiveConcurrencyController. */
export interface AdaptiveConcurrencyOptions {
  /** Minimum number of concurrent tasks (default: 1). */
  readonly minConcurrency: number;
  /** Maximum number of concurrent tasks (default: 100). */
  readonly maxConcurrency: number;
  /**
   * Initial concurrency guess (default: 10).
   * Clamped to [minConcurrency, maxConcurrency].
   */
  readonly initialConcurrency: number;
  /**
   * Target success ratio (0–1). If actual success ratio falls below this,
   * concurrency is reduced. (default: 0.95)
   */
  readonly targetSuccessRate: number;
  /**
   * Additive increase — number of slots to add per probe when the system
   * is healthy. (default: 1)
   */
  readonly increaseBy: number;
  /**
   * Multiplicative decrease factor — on backoff, concurrency is multiplied
   * by this value (0–1). (default: 0.7)
   */
  readonly decreaseFactor: number;
  /**
   * Number of observations in the sliding window used to compute the
   * current success rate. (default: 20)
   */
  readonly windowSize: number;
  /**
   * Minimum number of observations before the controller starts adjusting.
   * (default: 5)
   */
  readonly warmupObservations: number;
}

/** Slim result returned for every task executed through the controller. */
export interface TaskResult<T = unknown> {
  /** Whether the task resolved (true) or rejected (false). */
  readonly ok: boolean;
  /** Task return value when ok=true, or the rejection reason when ok=false. */
  readonly value: T | unknown;
  /** Wall-clock time the task took, in milliseconds. */
  readonly durationMs: number;
}

/** Observable metrics exposed by the controller. */
export interface ConcurrencyMetrics {
  /** Current concurrency limit. */
  readonly concurrency: number;
  /** Number of currently in-flight tasks. */
  readonly inFlight: number;
  /** Rolling success rate (0–1) over the observation window. */
  readonly successRate: number;
  /** Total tasks completed (successful + failed). */
  readonly totalCompleted: number;
  /** Total tasks that succeeded. */
  readonly totalSuccesses: number;
  /** Total tasks that failed. */
  readonly totalFailures: number;
  /** Average task duration (ms) over the observation window. */
  readonly avgDurationMs: number;
  /** Number of times the controller backed off. */
  readonly backoffCount: number;
}

// ---------------------------------------------------------------------------
// Defaults
// ---------------------------------------------------------------------------

const DEFAULT_OPTIONS: Readonly<Required<AdaptiveConcurrencyOptions>> = {
  minConcurrency: 1,
  maxConcurrency: 100,
  initialConcurrency: 10,
  targetSuccessRate: 0.95,
  increaseBy: 1,
  decreaseFactor: 0.7,
  windowSize: 20,
  warmupObservations: 5,
};

// ---------------------------------------------------------------------------
// Internal ring-buffer for the sliding window
// ---------------------------------------------------------------------------

class ObservationWindow {
  private readonly buffer: Array<{ ok: boolean; durationMs: number }>;
  private idx = 0;
  private count = 0;

  constructor(private readonly size: number) {
    this.buffer = new Array(size);
  }

  push(obs: { ok: boolean; durationMs: number }): void {
    this.buffer[this.idx % this.size] = obs;
    this.idx++;
    this.count = Math.min(this.count + 1, this.size);
  }

  get length(): number {
    return this.count;
  }

  successRate(): number {
    if (this.count === 0) return 1;
    let successes = 0;
    for (let i = 0; i < this.count; i++) {
      if (this.buffer[i].ok) successes++;
    }
    return successes / this.count;
  }

  avgDurationMs(): number {
    if (this.count === 0) return 0;
    let total = 0;
    for (let i = 0; i < this.count; i++) {
      total += this.buffer[i].durationMs;
    }
    return total / this.count;
  }

  reset(): void {
    this.idx = 0;
    this.count = 0;
  }
}

// ---------------------------------------------------------------------------
// Controller
// ---------------------------------------------------------------------------

/**
 * AdaptiveConcurrencyController dynamically adjusts how many async tasks may
 * run in parallel. When the success rate is high it slowly increases the
 * concurrency window; when errors spike it multiplicatively backs off.
 *
 * @example
 * ```ts
 * const ctrl = new AdaptiveConcurrencyController({ maxConcurrency: 50 });
 *
 * const urls = ['https://api.example.com/1', 'https://api.example.com/2'];
 *
 * for (const url of urls) {
 *   await ctrl.acquire();
 *   ctrl.execute(() => fetch(url).then(r => r.json()))
 *     .then(result => { console.log(result); })
 *     .finally(() => ctrl.release());
 * }
 *
 * await ctrl.idle();
 * console.log(ctrl.metrics());
 * ```
 */
export class AdaptiveConcurrencyController {
  private readonly opts: Readonly<Required<AdaptiveConcurrencyOptions>>;
  private concurrency: number;
  private inFlight = 0;
  private readonly window: ObservationWindow;
  private totalCompleted = 0;
  private totalSuccesses = 0;
  private totalFailures = 0;
  private backoffCount = 0;
  private readonly waitingQueue: Array<() => void> = [];

  constructor(options: Partial<AdaptiveConcurrencyOptions> = {}) {
    this.opts = { ...DEFAULT_OPTIONS, ...options };
    this.concurrency = clamp(
      this.opts.initialConcurrency,
      this.opts.minConcurrency,
      this.opts.maxConcurrency,
    );
    this.window = new ObservationWindow(this.opts.windowSize);
  }

  // ------ Semaphore-style acquire / release ------

  /**
   * Wait until a concurrency slot is available, then return.
   * Every `acquire()` **must** be paired with exactly one `release()`.
   */
  async acquire(): Promise<void> {
    if (this.inFlight < this.concurrency) {
      this.inFlight++;
      return;
    }
    return new Promise<void>((resolve) => {
      this.waitingQueue.push(() => {
        this.inFlight++;
        resolve();
      });
    });
  }

  /**
   * Release a concurrency slot (call after your task finishes).
   */
  release(): void {
    this.inFlight--;
    if (this.waitingQueue.length > 0 && this.inFlight < this.concurrency) {
      const next = this.waitingQueue.shift();
      if (next) next();
    }
  }

  // ------ Higher-level helpers ------

  /**
   * Execute a single async task through the controller, automatically
   * handling acquire/release and recording the outcome.
   */
  async execute<T>(fn: () => Promise<T>): Promise<TaskResult<T>> {
    await this.acquire();
    const start = Date.now();
    try {
      const value = await fn();
      const durationMs = Date.now() - start;
      this.record(true, durationMs);
      return { ok: true, value, durationMs };
    } catch (err: unknown) {
      const durationMs = Date.now() - start;
      this.record(false, durationMs);
      return { ok: false, value: err, durationMs };
    } finally {
      this.release();
    }
  }

  /**
   * Run an iterable of task factories with adaptive concurrency.
   * Returns all results once every task has settled.
   */
  async runAll<T>(
    tasks: Iterable<() => Promise<T>>,
  ): Promise<Array<TaskResult<T>>> {
    const results: Array<TaskResult<T>> = [];
    const promises: Array<Promise<void>> = [];

    for (const fn of tasks) {
      const p = this.execute(fn).then((r) => {
        results.push(r);
      });
      promises.push(p);
    }

    await Promise.all(promises);
    return results;
  }

  /**
   * Resolves when there are no in-flight tasks and no waiting callers.
   */
  async idle(): Promise<void> {
    while (this.inFlight > 0 || this.waitingQueue.length > 0) {
      await new Promise((r) => setTimeout(r, 10));
    }
  }

  // ------ Metrics ------

  /** Snapshot of the current controller metrics. */
  metrics(): ConcurrencyMetrics {
    return {
      concurrency: this.concurrency,
      inFlight: this.inFlight,
      successRate: this.window.successRate(),
      totalCompleted: this.totalCompleted,
      totalSuccesses: this.totalSuccesses,
      totalFailures: this.totalFailures,
      avgDurationMs: this.window.avgDurationMs(),
      backoffCount: this.backoffCount,
    };
  }

  /** Reset internal counters and the observation window. */
  reset(): void {
    this.inFlight = 0;
    this.totalCompleted = 0;
    this.totalSuccesses = 0;
    this.totalFailures = 0;
    this.backoffCount = 0;
    this.concurrency = clamp(
      this.opts.initialConcurrency,
      this.opts.minConcurrency,
      this.opts.maxConcurrency,
    );
    this.window.reset();
    this.waitingQueue.length = 0;
  }

  // ------ Internal ------

  private record(ok: boolean, durationMs: number): void {
    this.window.push({ ok, durationMs });
    this.totalCompleted++;
    if (ok) {
      this.totalSuccesses++;
    } else {
      this.totalFailures++;
    }
    this.adjust();
  }

  private adjust(): void {
    if (this.window.length < this.opts.warmupObservations) return;

    const rate = this.window.successRate();

    if (rate < this.opts.targetSuccessRate) {
      // Back off: multiplicative decrease
      const next = Math.max(
        this.opts.minConcurrency,
        Math.floor(this.concurrency * this.opts.decreaseFactor),
      );
      if (next < this.concurrency) {
        this.concurrency = next;
        this.backoffCount++;
      }
    } else {
      // Probe: additive increase
      const next = Math.min(
        this.opts.maxConcurrency,
        this.concurrency + this.opts.increaseBy,
      );
      this.concurrency = next;
    }
  }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function clamp(value: number, min: number, max: number): number {
  return Math.max(min, Math.min(max, value));
}
