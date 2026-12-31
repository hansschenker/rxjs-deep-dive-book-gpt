# Configuration Composition and Operator Composition

[Book](../README.md) · [Chapter 6](../journey.md#6--functions-operators-and-composition) · [TypeScript](../src/configuration-composition.ts) · [Demo](../src/configuration-composition-demo.ts) · [Tests](../test/configuration-composition.test.mjs) · [Course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/configuration-composition.md#worksheet)

*Companion to Chapters 6 and 7 · RxJS 7.8.2 · Hans Schenker, author and teaching direction · ChatGPT (OpenAI), AI co-author*

## Intuition · One display closes, another opens

A station display shows the latest bike count. A second display opens later. It should show the most recent count immediately, then every new count. Once everyone closes the display, the feed should stop working until somebody needs it again.

We can ask two people for the requirements. The designer says “remember one count.” The operator of the feed says “disconnect when the last reader leaves.” Can we implement each decision separately and combine them?

The answer depends on **what we combine**. Two settings can describe one shared feed. Two calls to `shareReplay` create two places where a value can be remembered and a connection can be kept alive.

## Specification · What does the plus sign mean?

In the [previous chapter](curried-operator-functions.md) we fixed an update rule before choosing a seed. Here we want to fix a lifetime policy before choosing how much history to keep.

| Question | Setting | Decision in this example |
| --- | --- | --- |
| What should a newcomer receive immediately? | `bufferSize` | Up to one recent value |
| When the last reader leaves an active feed, should we disconnect? | `refCount` | Yes |
| Which readers share the calculation? | Placement of the operator | Both subscribe to the same output Observable |

In the design shorthand **Behavior = Strategy + Policy + Parameterization**, the strategy is to share one connection and replay history. The policy governs what happens at zero readers. The number 1 sets the capacity. The plus signs describe design decisions. In JavaScript, we can express the combination with object spread.

```ts
import { shareReplay, type ShareReplayConfig } from 'rxjs'

const shareReplayBufferSize = (bufferSize: number) => ({ bufferSize })
const shareReplayRefCount = (refCount: boolean) => ({ refCount })

const config = {
  ...shareReplayBufferSize(1),
  ...shareReplayRefCount(true)
} satisfies ShareReplayConfig

const display$ = counts$.pipe(shareReplay(config))
```

Each helper returns a small record. Neither helper touches a source. Reversing these two spreads gives the same settings because the keys are disjoint. Combining two values for `refCount` gives the last one precedence. In a builder that accepts conflicting settings, choose whether to reject conflicts or let the last decision win.

If both settings are already known, `shareReplay({ bufferSize: 1, refCount: true })` is the simplest expression. The helpers earn their place when the choices arrive separately.

### Turn the policy into a reusable factory

The [implementation](../src/configuration-composition.ts) uses the same helpers in a curried factory. Here is the short form with the fields written directly.

```ts
const shareReplayWith = (refCount: boolean) =>
  <T,>(bufferSize: number) => shareReplay<T>({ bufferSize, refCount })

const replayWhileObserved = shareReplayWith(true)
const replayKeepConnected = shareReplayWith(false)

const curriedDisplay$ = counts$.pipe(replayWhileObserved(1))
```

The first call fixes the answer to the lifetime question. The second fixes the capacity. Now `pipe` can supply the source. We can reuse `replayWhileObserved` for a display that needs one value or a chart that needs ten. To share one execution across two displays, construct `display$` once and give that same Observable to both.

The two choices can be made separately, but their effects interact. Disconnecting at zero readers while the source is active also discards the current replay buffer.

## Operator composition · Who counts the readers?

Consider this second construction.

```ts
const chained$ = counts$.pipe(
  shareReplay(1),
  shareReplay({ refCount: true })
)
```

Both calls return complete operators. The second receives the first operator's output as its source. It cannot change the configuration of the first.

| Layer in source order | Buffer | At zero readers while active |
| --- | --- | --- |
| First · `shareReplay(1)` | One value | Stays connected because `refCount` defaults to `false` |
| Second · `shareReplay({ refCount: true })` | No count or time limit by default | Releases its subscription to the first layer and resets |

The first layer has one direct reader during the run, the second layer. The second layer has the two displays. When the last display closes, the second layer lets go. The first layer can still receive values. The two layers share a single original source subscription in this run.

## Experiment · Ask the late reader

Use a fresh cold source in each run. It schedules **a, b, c, d** at **1, 3, 5, 7 ms** and successful completion at **9 ms**. A subscribes at 0 ms, B at 4 ms. Both cancel at 6 ms. No reader receives a completion notification on cancellation.

| Run | B receives immediately at 4 ms | B receives live at 5 ms | Upstream closes | Does the source produce d? |
| --- | --- | --- | --- | --- |
| One configured operator | b | c | 6 ms | No |
| Two operators with the defaults above | a, b | c | 9 ms | Yes |
| Two operators, both buffers limited to one | b | c | 9 ms | Yes |

**Why can the second layer replay a if the first remembers only b?** The second layer has been listening since A joined. It received a live at 1 ms and kept its own copy. At 4 ms B joins the second layer. B gets both stored values synchronously. No new connection to the original source is needed.

### The counterexample that survives a values-only test

Change only the second operator to `shareReplay({ bufferSize: 1, refCount: true })`. A now sees a, b, c and B sees b, c, exactly as in the one-operator run. A test that checks every value and timestamp at both displays still passes.

Look upstream. At 7 ms the chained version receives d, even though nobody is watching. The original source closes on completion at 9 ms. With an open-ended source, it could keep running indefinitely. A bounded history limits stored values. It places no bound on the lifetime of the connection.

**One more observation.** In a separate run C joins at 8 ms. With one configured operator, C starts the cold source again and receives a at 9 ms. In both chains C immediately gets d from the still-connected first layer through a fresh second layer, then observes completion at 9 ms.

## Verification

From the book root with Node.js 22 or later, run the following commands.

```bash
npm ci
npm run demo:configuration
npm test
```

The [demo](../src/configuration-composition-demo.ts) logs the readers and the original source separately. Compare the source's `complete` and `disconnected` lines. Only the latter appears at 6 ms in the configured run. The [tests](../test/configuration-composition.test.mjs) record both values delivered in the same virtual millisecond, assert upstream subscription intervals and vary one setting at a time. They also check reconnection, completion and error.

[Continue with Functional RxJS Programming](functional-rxjs-programming.md). Use these replay policies as two words in a station application's vocabulary, then build an operator for a different kind of decision.

## Sources and interpretation

- RxJS 7.8.2 [`shareReplay`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/shareReplay.ts#L155-L172) chooses a `ReplaySubject`, defaults the omitted limits to infinity and passes `refCount` to `share` as `resetOnRefCountZero`.
- [`share`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/share.ts#L195-L240) distinguishes losing the last reader while active from reaching a terminal event. With these `shareReplay` settings, successful completion retains the final buffered value for later readers. An error resets the sharing state for the next subscription.
- The [curried operator project](https://github.com/hansschenker/rxjs-curried/blob/b01372f5d1e9f054c5cc32792d9e2cbd1cbd881b/examples/functional/account.ts) uses a single replayed balance for two views. Our named configuration helpers, station example and choice of policy names are teaching tools. The runtime behavior comes from RxJS.

## Essential Statements

> **Configuration composition combines behavioral decisions into one operator. Operator composition combines operators into a new reactive computation.**

> **Currying allows behavioral decisions to be made independently and assembled incrementally.**

> **A configurable RxJS operator is a composition of behavioral policies expressed through a single OperatorFunction.**

[Read the three statements in the glossary](https://github.com/hansschenker/rxjs-cse-glossary/blob/main/ESSENTIAL-STATEMENTS.md#configuration-composition-and-operator-composition)
