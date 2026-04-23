# ts-adaptive-concurrency

**Adaptive concurrency control for TypeScript** — dynamically adjusts parallel task throughput based on real-time error rates and latency signals. Like TCP congestion control for your async workloads.

## Why?

Static concurrency limits are fragile: too low and you waste throughput; too high and you overwhelm downstream services. This package uses an **AIMD** (Additive Increase / Multiplicative Decrease) algorithm — the same approach used in TCP congestion control — to automatically find the optimal concurrency level based on real-time success/error signals.

## Install

```bash
npm install ts-adaptive-concurrency
```

## Quick Start

```typescript
import { AdaptiveConcurrencyController } from 'ts-adaptive-concurrency';

const ctrl = new AdaptiveConcurrencyController({
  minConcurrency: 1,
  maxConcurrency: 50,
  initialConcurrency: 10,
  targetSuccessRate: 0.95,
});

// Run many tasks — the controller adjusts concurrency automatically
const urls = ['https://api.example.com/1', 'https://api.example.com/2', /* ... */];

const results = await ctrl.runAll(
  urls.map(url => () => fetch(url).then(r => r.json()))
);

console.log(ctrl.metrics());
// { concurrency: 32, successRate: 0.98, totalCompleted: 100, ... }
```

## Manual Acquire/Release

For more control over task lifecycle:

```typescript
await ctrl.acquire();
try {
  const data = await fetchData();
} finally {
  ctrl.release();
}
```

## API

### `new AdaptiveConcurrencyController(options?)`

| Option | Default | Description |
|---|---|---|
| `minConcurrency` | `1` | Floor for concurrency |
| `maxConcurrency` | `100` | Ceiling for concurrency |
| `initialConcurrency` | `10` | Starting guess |
| `targetSuccessRate` | `0.95` | Success rate threshold (0–1) |
| `increaseBy` | `1` | Slots added per probe when healthy |
| `decreaseFactor` | `0.7` | Multiplicative backoff factor (0–1) |
| `windowSize` | `20` | Observations in the sliding window |
| `warmupObservations` | `5` | Minimum observations before adjusting |

### Methods

- **`acquire(): Promise<void>`** — wait for a concurrency slot
- **`release(): void`** — free a slot
- **`execute<T>(fn: () => Promise<T>): Promise<TaskResult<T>>`** — run one task with auto-tracking
- **`runAll<T>(tasks: Iterable<() => Promise<T>>): Promise<TaskResult<T>[]>`** — run all with adaptive concurrency
- **`idle(): Promise<void>`** — resolves when nothing is in-flight
- **`metrics(): ConcurrencyMetrics`** — current stats snapshot
- **`reset(): void`** — clear all state

## License

MIT © [AVA-ICONIC](https://github.com/ava-avant-iconic)
