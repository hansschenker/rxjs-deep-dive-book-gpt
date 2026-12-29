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
- **Batches and Windows.** `bufferCount` delivers a Batch as an array when the group closes. `windowCount` delivers a live Window when the group opens. `groupBy` routes readings by a key such as station ID.
- **Combination and trigger.** Suppose the group shrinks to nine while nine bikes are available. Once both inputs have emitted, `combineLatestWith` lets either input update the answer. With the bike count as the source, `withLatestFrom` waits for a new bike reading. [Try changing the trigger.](receipts.md)
- **Failure and a new attempt.** `catchError` can choose a replacement sequence. `retry` connects again after an error. A new attempt can fail or deliver values already seen. `defaultIfEmpty` responds to normal completion without a value.

### A Window into Time

A train passes the station at 10:00. You look through an open window at 10:01. The train passed while the window was open, yet you missed it.

In RxJS, **a Window is a live Observable that forwards source values as they arrive while it is open**. The windowing operator emits the Window itself when it opens. A reader can then connect to that Window to follow the values.

**Buffering emphasizes which values belong to a group. Windowing lets us observe those values as they arrive over time.**

#### What makes a window live?

Take the same bike readings and change just one arrival time. At 22 ms, can the dispatcher already tell ten riders that there are enough bikes? Connect a display to the first Window when it opens at 0 ms. Close the group at 35 ms in both runs.

| Run | Readings seen through the Window | At 22 ms | Batch delivered at 35 ms |
| --- | --- | --- | --- |
| A | 8 at 10 ms, **11 at 20 ms**, 9 at 30 ms | Yes, the latest count is 11. | [8, 11, 9] |
| B | 8 at 10 ms, **11 at 25 ms**, 9 at 30 ms | No, the latest count is 8. | [8, 11, 9] |

The two Batches are identical, even down to their delivery time. The dispatcher can tell the runs apart because the Window forwards each reading when it arrives. If a later report needs those individual times, add `timestamp` before buffering. A Window makes timing observable as it happens. It does not automatically attach timestamps.

Now connect a second display to **the same open Window** at 15 ms. It sees 11 and 9 in both runs. The 8 belongs to the Window, but the display missed it. RxJS Windows do not replay earlier readings. If that display leaves at 25 ms in run A, the first display still receives 9 at 30 ms.

> The Window’s lifetime determines which readings belong to it. The reader’s connection determines which of those readings the reader sees.

#### What sets the boundaries?

Return to run A. Use the same boundary rule for the Window and the Batch. The Window delivers readings as they arrive. The Batch delivers an array when the group closes normally.

| Boundary rule | Window | Batch | First group closes |
| --- | --- | --- | --- |
| Fixed duration of 35 ms | `windowTime(35)` | `bufferTime(35)` | At 35 ms |
| Fixed count of three readings | `windowCount(3)` | `bufferCount(3)` | At the third reading, here 30 ms |
| Start and Stop signals | [`windowToggle`](https://rxjs.dev/api/operators/windowToggle) | [`bufferToggle`](https://rxjs.dev/api/operators/bufferToggle) | When Stop emits |

A fixed count can give a variable duration. If the third reading arrives later, the count stays at three and the closing time moves.

For the dynamic case, the dispatcher presses Start at 5 ms. Pressing Stop at 35 ms includes 8, 11 and 9. Move Stop to 25 ms and both groups include only 8 and 11. The signal changes **which readings belong**. The choice between buffering and windowing changes **when we can use them**.

[Microsoft’s 2011 Rx.NET reference](https://learn.microsoft.com/en-us/previous-versions/dotnet/reactive-extensions/hh212117%28v%3Dvs.103%29) documents `Window` overloads for elapsed time, element count and [opening and closing signals](https://learn.microsoft.com/en-us/previous-versions/dotnet/reactive-extensions/hh211621%28v%3Dvs.103%29). [Bart De Smet explained in February 2011](https://stackoverflow.com/questions/4841635/how-to-use-the-new-bufferwithtimeorcount-in-rx-that-returns-iobservableiobserva) that Rx v1.0.2856.0 implemented the corresponding buffers by collecting each window with `ToList` inside `SelectMany`. That implementation makes the relationship easy to see. RxJS 7.8.2 implements [`bufferCount`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/bufferCount.ts) and [`windowCount`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/windowCount.ts) separately.

### Fixed or dynamic values and timing

The dispatcher is choosing a message for a bike station display. Should it say **Updated** or show **how many bikes** are available? Should it check for fresh readings every 20 ms or whenever the dispatcher presses a button?

Those are two separate decisions. We can choose **what to show** and **when to check** independently.

For this experiment, connect all four displays at 0 ms. The station reports 8 at 10 ms and 11 at 30 ms. The dispatcher presses the button at 15 ms and 45 ms. The recording ends at 50 ms.

| What to show | Fixed period · Check every 20 ms | Dynamic trigger · Check on request |
| --- | --- | --- |
| Fixed value · The same message | Updated at 20 ms and 40 ms | Updated at 15 ms and 45 ms |
| Dynamic value · The latest count | 8 at 20 ms, 11 at 40 ms | 8 at 15 ms, 11 at 45 ms |

Read across a row to change the trigger. Read down a column to change the message. The [four displays](../src/operator-transformations.ts) share one station connection. Each pair using the same trigger also shares its sampling work.

**What exactly is fixed?** The period between checks. A check delivers the latest reading only if a new one has arrived since the previous check. Now let the station report 8 at 10 ms and 8 again at 50 ms. The periodic display shows 8 at 20 ms, stays silent at 40 ms and shows 8 at 60 ms. A fixed period can produce irregular output. A dynamic calculation can give the same answer twice.

**What exactly is dynamic?** The count depends on the reading. The time of a button press depends on the dispatcher. The rule “check when pressed” stays the same throughout the run. In a different run, several readings could arrive between presses. Changing the trigger could then change which count we see.

> Ask which decision is fixed in advance and which input can change it during execution.

We can ask the same question across several RxJS families.

| Decision | Fixed choice | Choice made from input or a signal |
| --- | --- | --- |
| Display text | `map(() => 'Updated')` | `map(n => String(n))` |
| Sampling | `sampleTime(20)` | `sample(requests$)` |
| Wait before delivery | `delay(20)` | `delayWhen(n => timer(n < 10 ? 5 : 20))` |
| Group boundary | `bufferTime(35)` or `windowTime(35)` | `buffer(stop$)` or `window(stop$)` |

A selector can also return a constant. In RxJS 7.8.2, [`delay`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/delay.ts#L62-L65) supplies the same timer description to `delayWhen` for each input. [`sampleTime`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/sampleTime.ts#L49-L51) supplies a periodic `interval` to [`sample`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/sample.ts). The operator name alone cannot tell us whether the timing varies. For example, `sample(interval(20))` uses a fixed period too.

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

From the repository root, run the [17 checks](../test/operator-transformations.test.mjs) for the [typed workflows](../src/operator-transformations.ts), including the five Window experiments and three checks on fixed and dynamic choices.

```bash
npm ci
npm run build
node --test test/operator-transformations.test.mjs
```

**Try one change.** Move the second display to 15 ms while the first stays connected. Which workflow shows [8, 11] at 20 ms? Check when each calculation first learned the 8.
