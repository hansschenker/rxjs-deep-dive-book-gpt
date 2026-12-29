# RxJS operators as transformations

[Book](../README.md) · [Chapter 9](../journey.md#9--find-an-operator-by-intention) · [Choose by theme](operator-themes.md) · [TypeScript](../src/operator-transformations.ts) · [Tests](../test/operator-transformations.test.mjs)

*Companion to Chapter 9 · RxJS 7.8.2 · Hans Schenker and ChatGPT (OpenAI), AI co-author*

A bike station reports **8, 11, 9, 10** available bikes. A display opens just after the station reports 11. When the count falls to 9, can the new display show **“Down two”**?

It never saw the 11. Someone has to remember it. As you read, ask **what changes, what stays the same, and who remembers what?**

## One station, five transformations

A group of ten riders wants to leave together. The dispatcher also needs the highest count seen today. Each row follows the same four readings from the beginning. The recording closes at 50 ms. A dash means silence.

| Question | Operator | 10 ms | 20 ms | 30 ms | 40 ms | 50 ms |
| --- | --- | --- | --- | --- | --- | --- |
| How many bikes are here? | Source | 8 | 11 | 9 | 10 | Complete |
| Are there enough? | `map` | No | Yes | No | Yes | Complete |
| Which counts are enough? | `filter` | — | 11 | — | 10 | Complete |
| What was the previous count? | `pairwise` | — | [8, 11] | [11, 9] | [9, 10] | Complete |
| What is the peak so far? | `scan` | 8 | 11 | 11 | 11 | Complete |
| What was the day's peak? | `reduce` | — | — | — | — | 11, then complete |

**One predicate, two uses.** Ask whether the count is at least ten. With `map`, the display receives the answer. With `filter`, the answer decides whether the display receives the original count.

**One update rule, two delivery policies.** Keep the larger of the previous peak and the new count, starting at zero. The [implementation of `scan`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/scan.ts#L88-L95) and the [implementation of `reduce`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/reduce.ts#L59-L61) even use the [same helper](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/scanInternals.ts). They choose different moments to deliver the answer. A reader who leaves at 45 ms has seen the running peak four times and received no closing report.

Now look at [`pairwise`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/pairwise.ts#L48-L61). It changes the shape of each result, remembers one count and waits for the second reading. For `n` readings it delivers `max(0, n − 1)` pairs. Each pair arrives with its second member. A single label such as “one-to-one” would miss two of those decisions.

## Three questions about a transformation

We use the [21 themes](operator-themes.md) to find a candidate operator. We use these three questions to predict what it will do. The groupings below are a teaching proposal. An operator can answer several questions.

| Look at | Ask | Examples |
| --- | --- | --- |
| **A value** | What does one reading become? | `map` projects a value. `timestamp` adds a clock reading. |
| **A sequence** | What does one reader receive, in what order, at what times and with what ending? | `filter` selects, `scan` remembers, `bufferCount` collects a Batch, `delayWhen` controls release and `materialize` represents notifications as values. |
| **The connections** | Which inputs or Branches are active? Which readers share work? When does it stop? | `switchMap` replaces a Branch, `retry` reconnects after failure, `takeUntil` closes on a control value and `share` lets readers use a common connection. |

The familiar “collection over time” picture helps us understand `map`. In functional programming, the functor idea explains how a function on one value can act on every value in a sequence. The idea of binding explains how a value can lead to a further computation. We still have to choose what happens when two such computations overlap. To predict a shared calculation we also need to know when each reader connects and leaves. Even a perfect list of time–value pairs for the first reader cannot tell us that.

### A few distinctions that change the prediction

- **Time and order.** Give the 8 a 35 ms wait, give 11 and 10 a 2 ms wait each, and let the control sequence for 9 complete silently. [`delayWhen`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/delayWhen.ts#L90-L103) delivers 11 at 22 ms, 10 at 42 ms and 8 at 45 ms. Each value needs a release signal. A scheduler supplies the clock for the timed signals. With `debounceTime`, the timing rule also selects which readings survive a burst.
- **Data and endings.** Four readings and a normal end give [`materialize`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/materialize.ts#L54-L73) five output values, followed by completion. A source error also becomes a value followed by completion. Disconnecting early produces no terminal notification for that reader.
- **Batches and live sequences.** `bufferCount` delivers an array when a Batch closes. `windowCount` exposes a live sequence as a Chunk opens. `groupBy` routes readings by a key such as station ID.
- **Combination and trigger.** Suppose the group shrinks to nine while nine bikes are available. Once both inputs have emitted, `combineLatestWith` lets either input update the answer. With the bike count as the source, `withLatestFrom` waits for a new bike reading. [Try changing the trigger.](receipts.md)
- **Failure and a new attempt.** `catchError` can choose a replacement sequence. `retry` connects again after an error. A new attempt can fail or deliver values already seen. `defaultIfEmpty` responds to normal completion without a value.

### What makes a window live?

The first three bike counts are 8, 11 and 9. Can the dispatcher see 8 at 10 ms? That depends on **how the group is delivered**. A separate rule decides **when the group closes**.

| Boundary | Live Window, with a reader connected from opening | Completed Batch |
| --- | --- | --- |
| Three readings | `windowCount(3)` opens at 0 ms and forwards 8 at 10 ms. The third reading closes it at 30 ms. | `bufferCount(3)` delivers [8, 11, 9] at 30 ms. |
| 35 ms | `windowTime(35)` opens at 0 ms and forwards 8 at 10 ms. The clock closes it at 35 ms. | `bufferTime(35)` delivers [8, 11, 9] at 35 ms. |

Both windows have a lifetime. Only the second has a preset duration. We use *Chunk* for the live sequence a reader can follow while the window is open.

[Microsoft’s 2011 Rx.NET reference](https://learn.microsoft.com/en-us/previous-versions/dotnet/reactive-extensions/hh212117%28v%3Dvs.103%29) documents `Window` overloads for elapsed time, element count and [opening and closing signals](https://learn.microsoft.com/en-us/previous-versions/dotnet/reactive-extensions/hh211621%28v%3Dvs.103%29). [Bart De Smet explained in February 2011](https://stackoverflow.com/questions/4841635/how-to-use-the-new-bufferwithtimeorcount-in-rx-that-returns-iobservableiobserva) that Rx v1.0.2856.0 implemented the corresponding buffers by collecting each window with `ToList` inside `SelectMany`. That implementation makes the relationship easy to see. RxJS 7.8.2 implements [`bufferCount`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/bufferCount.ts) and [`windowCount`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/windowCount.ts) separately.

### What happens to work already in progress?

Suppose each station choice asks for a fresh count. A second choice arrives while the first lookup is active. The projection describes a lookup. The flattening policy decides when to call the projection and which Branches can still answer.

| Policy | Operator | Decision on the second choice |
| --- | --- | --- |
| Allow overlap | `mergeMap` | Start the second lookup too, provided the concurrency limit allows it. |
| Queue | `concatMap` | Save the choice. Start its lookup after the first completes normally. |
| Only latest | `switchMap` | Close the current Branch connection and start the new one. |
| Ignore while busy | `exhaustMap` | Discard the new choice without calling the projection. |

[Closing the Branch](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/switchMap.ts#L98-L115) prevents further replies through that connection. Whether the underlying work stops depends on its teardown and any other owners. [Compare the four lookups on one clock.](04-first-principles.md#a-three-level-teaching-model)

## Who remembers the 11?

Keep the first display connected from 0 ms. Connect the second at 25 ms. Both displays use the same result Observable. In each experiment there is just **one subscription to the station recording**.

| What we share | At 25 ms | Late display at 30 ms | Late display at 40 ms |
| --- | --- | --- | --- |
| The readings | Silence | Silence | [9, 10] |
| The pairs | Silence | [11, 9] | [9, 10] |

**Share the readings.** Each display keeps its own previous count. For the late display, 9 is the first reading. It needs another reading before it can show a change.

**Share the pairs.** One calculation has already remembered 11. When 9 arrives it creates a new pair for both displays. The second display can say “Down two”. It received nothing when it connected. The earlier reading reached it inside a newly computed result.

The first display sees exactly the same three pairs in both experiments. To distinguish the workflows, we needed a second reader.

Now close the first display at 27 ms. The second keeps the shared calculation alive. Try closing the first at 22 ms instead, leaving a gap before the second opens. With the default [`share` settings](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/share.ts#L142-L205), the last reader leaving disconnects an active source. On a live station feed, a new connection at 25 ms starts with no remembered 11. Its first pair is [9, 10].

**Sharing a calculation also shares the history that calculation uses.** Replaying a result to a new reader is a separate decision.

## Read the code, then verify

A configured [`OperatorFunction<A, B>`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/types.ts#L25-L30) takes an `Observable<A>` and returns an `Observable<B>`. This type tells us which descriptions compose. It leaves timing, sharing and effects open. Building the pipeline leaves the recording idle until a reader connects. During execution, [`tap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/tap.ts) can log every reading while forwarding it unchanged.

A creation function such as `merge(a$, b$)` takes multiple inputs directly. Its pipeable counterpart is `a$.pipe(mergeWith(b$))`.

```ts
import { pairwise, reduce, scan, share, type Observable } from 'rxjs'

const peak = (highest: number, reading: number) => Math.max(highest, reading)

const peakSoFar = (readings$: Observable<number>) =>
  readings$.pipe(scan(peak, 0))

const peakAtClose = (readings$: Observable<number>) =>
  readings$.pipe(reduce(peak, 0))

const shareReadings = (readings$: Observable<number>) =>
  readings$.pipe(share(), pairwise())

const sharePairs = (readings$: Observable<number>) =>
  readings$.pipe(pairwise(), share())
```

Build the chosen workflow once. Connect both displays to its result. Calling `sharePairs(readings$)` separately for each display would create two independent sharing arrangements.

From the repository root, run the [nine checks](../test/operator-transformations.test.mjs) against the [typed workflows](../src/operator-transformations.ts).

```bash
npm ci
npm run build
node --test test/operator-transformations.test.mjs
```

**Try one change.** Move the second display to 15 ms while the first stays connected. Which workflow shows [8, 11] at 20 ms? Check when each calculation first learned the 8.
