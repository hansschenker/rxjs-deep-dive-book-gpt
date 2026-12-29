# Composable Behaviors

[Book](../README.md) · [Chapter 4](04-first-principles.md#learning-and-combining-base-behaviors) · [Value-based names](#value-based-operators) · [Time-based names](#time-based-operators) · [Course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/composable-behaviors.md#worksheet)

*Companion to Chapter 4 · RxJS 7.8.2 · Hans Schenker, author and teaching direction · ChatGPT (OpenAI), AI co-author*

## Can you predict the missing name?

A traveller has just changed **Ber** to **Bern**. The old lookup is still running. The display must follow only the latest query. You know three names in our teaching vocabulary. What belongs in the fourth cell?

| Policy | Input already supplies lookup Branches | Input supplies text for a lookup |
| --- | --- | --- |
| Allow overlap | `mergeAll` | `mergeMapAll` |
| Only latest | `switchAll` | **?** |

Read across the first row. The source on the right supplies text, so we need a projection. The word `Map` tells us where it enters. Now read down the first column. We replace `merge` with `switch` because the previous Branch must lose its connection.

That gives us **`switchMapAll`**. The traveller supplies text. The projection describes a lookup. The reader receives its replies. The suffix `All` accounts for the step from a sequence of Branches to one sequence of replies.

We can also read the name backwards. If the input already supplies lookups, remove `Map`. If the first lookup must finish before the second begins, replace `switch` with `concat`. The result is `concatAll`. Two small changes tell us both what the reader supplies and what happens when a new Branch arrives.

## What makes a name predictable?

Hans proposed keeping `All` visible in each of the four higher-order mapping names. That proposal gives us a practical test. **Can a reader predict an unfamiliar combination from pieces learned elsewhere?** A name that helps us guess a spelling has done only half the work. We should be able to predict a connection, a value or a cancellation as well.

Take a separate, unshared run for each row. **Ber** arrives at 0 ms. **Bern** arrives at 100 ms. The input completes at 101 ms. Each lookup starts on connection and gives one reply before completing. The first takes 300 ms, the second 50 ms.

| Teaching name | When is the projection called for Bern? | Which replies reach the reader? |
| --- | --- | --- |
| `mergeMapAll` | 100 ms, alongside Ber | Bern at 150 ms, then Ber at 300 ms |
| `concatMapAll` | 300 ms, after Ber completes | Ber at 300 ms, then Bern at 350 ms |
| `switchMapAll` | 100 ms, just after disconnecting Ber | Bern at 150 ms |
| `exhaustMapAll` | Never, because Ber is active | Ber at 300 ms |

The reply from Bern at 150 ms alone cannot tell us whether we ran `mergeMap` or `switchMap`. Look at the first connection at 100 ms. Only one of those policies has closed it. For the four timelines, follow [the Chapter 4 experiment](04-first-principles.md#level-2--reactive-experiments) and its [connection tests](../test/flattening.test.mjs).

### A name is a prediction we can test

Suppose we want to count how often the projection runs. Put the counter inside `lookup`. Run each line separately with the same two queries.

```ts
const admitted$ = queries$.pipe(exhaustMap(lookup))
const projected$ = queries$.pipe(map(lookup), exhaustAll())
```

Each reader gets one reply, from Ber. The first run calls `lookup` once. The second calls it twice. By the time `exhaustAll` ignores the second Branch, `map` has already described it. That second lookup never gets a connection. The [RxJS implementation](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/exhaustMap.ts) checks whether a Branch is active before projecting.

This explains why the word order matters. The policy can decide **whether and when** the projection runs. A compound name describes the decisions a reader can expect. Splitting it into individual operators can move a decision to a different point in the workflow.

## Learn the pieces once

| Question | Base behaviors |
| --- | --- |
| What value should pass? | `map`, `filter`, `skip`, `take`, `distinct` |
| Which Branches can contribute? | `merge`, `concat`, `switch`, `exhaust`, `all` |
| How do inputs meet or separate? | `combine`, `race`, `partition` |
| How do we divide a sequence? | `buffer`, `window` |
| When should a value pass? | `sample`, `throttle`, `delay`, `debounce`, `audit` |
| What do we remember or expand? | `scan`, `reduce`, `expand` |
| When do we connect again? | `retry`, `repeat` |
| How do we observe or represent notifications? | `tap`, `materialize`, `dematerialize` |

These 28 base behaviors are a starting vocabulary. The tables also use `share`, `publish`, `connect` and `schedule` where a name must describe connection ownership or scheduling.

Try the same method on a second family. A ticket desk must deliver three readings together. `bufferCount(3)` describes a Batch whose boundary is a count. Give the desk 300 ms instead and we get `bufferTime(300)`. Now ask to see readings as they arrive during those 300 ms. Keep `Time` and change `buffer` to `window`. The reader receives a live Window and must connect in time to see its values.

### Which word was missing?

Our [earlier naming exercise](04-first-principles.md#practical-rxjs-operator-naming-scheme) proposed `takeLastCount(2)`. The word `Last` tells us which edits to retain. `Count` explains the 2. The traveller has paused. Can we deliver the edits yet? Only normal completion establishes which ones were last. Our expanded proposal `takeLastCountOnComplete(2)` makes that condition visible. Disconnect early and the retained values never arrive.

Changing a number can leave the name intact. Changing a policy may need a new word. With `throttleTime`, for example, allowing trailing delivery changes which edits may appear even when the duration stays fixed. See the [configuration examples](#selected-configurations).

### Learn from the New name column

**The combination can be new even when every part is familiar.** Hans suggests treating the right column as a learning exercise. Define a part before using it in a new combination, then keep its meaning consistent. The 28 starting behaviors give us verbs. We also need words for positions, boundaries and outcomes.

Try a small vocabulary before looking at the RxJS names. The question is “Which odd number arrives first?”

| Part | Prediction |
| --- | --- |
| `filter` | Only values that pass our test qualify. |
| `TakeFirst` | Deliver the first qualifying value and complete immediately. |
| `OrUndefined` | If the source completes without a match, emit `undefined` and complete. |
| `OrError` | If the source completes without a match, signal an error. |
| `OrDefault` | If the source completes without a match, emit the supplied fallback and complete. |

Run each search separately. With **2, 3, 6**, all three deliver **3** and complete as soon as 3 arrives. Now use **2, 4, 6**. Pause before completion. What has each reader received? What will change when the source completes?

<details>
<summary>Reveal the RxJS calls and check the predictions</summary>

Here `odd` tests whether a number is odd. Until the source completes, all three readers are still waiting.

| Original call | New name | On completion with no match |
| --- | --- | --- |
| [`find(odd)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/find.ts) | `filterTakeFirstOrUndefined` | Emit `undefined`, then complete. |
| [`first(odd)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/first.ts) | `filterTakeFirstOrError` | Signal `EmptyError`. |
| [`first(odd, -1)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/first.ts) | `filterTakeFirstOrDefault` | Emit `-1`, then complete. |

Disconnect before completion and none of the three endings runs. If the source fails before a match, all three forward that failure.

</details>

Now cover the **New name** column. Keep the first-match rule and ask for a fallback of zero. Which ending do you need? Changing the fallback from `-1` to `0` changes the argument. The policy still reads `OrDefault`.

## Reading the two tables

The left column links to the RxJS 7.8.2 source. **Use the original names in code.** The right column gives our teaching names for the default policies. Some names already carry the intended meaning. Four aliases are included, so the 114 spellings represent 110 exported functions. Older overloads can differ even when the proposed names agree.

We use the [Reactive Semantic Matrix](https://github.com/hansschenker/rxjs-rsm/blob/e45f3b8256e9f5c1db34e236e4a11fb1203a6410/matrix.json) to give each name one place. A required time dependency takes precedence, including cases that also use values. A policy that only becomes time-dependent with optional settings is grouped by its default. The two groups are a teaching choice.

In these tables, `Signal` takes a Control Source directly, `When` takes a selector or factory, and `Time` points to a clock. With `…AllOnSourceComplete`, the source that must complete is the one supplying Branches. For the seven pipeable names `combineLatest`, `concat`, `merge`, `onErrorResumeNext`, `partition`, `race` and `zip`, use the [rxjs/operators entry point](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/operators/index.ts). Their names have a different role at the package root.

Compare `zipWith` and `combineLatestWith`. The former pairs by position. The latter needs a first value from every input, then reacts to the latest arrival from any of them. That explains why the second belongs to the time group even without a clock. Similarly, `concatWith` follows a fixed list, while `concatMap` deals with new arrivals during an active Branch.

## Value-based operators

We group values, counts, positions, sequence order and lifecycle events here when the default policy has no separate timing requirement. For example, `bufferCount(3)` releases a Batch after three values, however far apart they arrive.

| Original name | New name |
| --- | --- |
| [`map`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/map.ts) | `map` |
| [`mapTo`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mapTo.ts) | `mapConstant` |
| [`pluck`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/pluck.ts) | `mapPath` |
| [`filter`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/filter.ts) | `filter` |
| [`partition`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/partition.ts) | `partitionByPredicate` |
| [`groupBy`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/groupBy.ts) | `partitionByKeyIntoLiveGroups` |
| [`pairwise`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/pairwise.ts) | `bufferAdjacentPairs` |
| [`ignoreElements`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/ignoreElements.ts) | `skipValuesKeepTermination` |
| [`take`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/take.ts) | `takeFirstCount` |
| [`skip`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/skip.ts) | `skipFirstCount` |
| [`takeLast`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/takeLast.ts) | `takeLastCountOnComplete` |
| [`skipLast`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/skipLast.ts) | `skipLastCount` |
| [`takeWhile`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/takeWhile.ts) | `takeWhileExclusive` |
| [`skipWhile`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/skipWhile.ts) | `skipWhile` |
| [`elementAt`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/elementAt.ts) | `takeAtIndexOrError` |
| [`first`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/first.ts) | `takeFirstOrError` |
| [`last`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/last.ts) | `takeLastOrErrorOnComplete` |
| [`single`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/single.ts) | `requireExactlyOneOrError` |
| [`find`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/find.ts) | `filterTakeFirstOrUndefined` |
| [`findIndex`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/findIndex.ts) | `filterTakeFirstIndexOrMinusOne` |
| [`distinct`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/distinct.ts) | `distinctHistory` |
| [`distinctUntilChanged`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/distinctUntilChanged.ts) | `distinctConsecutive` |
| [`distinctUntilKeyChanged`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/distinctUntilKeyChanged.ts) | `distinctConsecutiveKey` |
| [`every`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/every.ts) | `testEveryUntilFalse` |
| [`isEmpty`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/isEmpty.ts) | `testEmptyUntilFirstValue` |
| [`sequenceEqual`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/sequenceEqual.ts) | `compareInOrderWith` |
| [`scan`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/scan.ts) | `scanEach` |
| [`reduce`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/reduce.ts) | `reduceOnComplete` |
| [`count`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/count.ts) | `reduceCountOnComplete` |
| [`max`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/max.ts) | `reduceMaxOnComplete` |
| [`min`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/min.ts) | `reduceMinOnComplete` |
| [`toArray`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/toArray.ts) | `bufferOnComplete` |
| [`concat`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/concat.ts) | `concatWith` |
| [`concatWith`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/concatWith.ts) | `concatWith` |
| [`startWith`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/startWith.ts) | `concatValuesBefore` |
| [`endWith`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/endWith.ts) | `concatValuesOnComplete` |
| [`zip`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/zip.ts) | `combineByIndexWith` |
| [`zipWith`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/zipWith.ts) | `combineByIndexWith` |
| [`zipAll`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/zipAll.ts) | `combineByIndexAllOnSourceComplete` |
| [`bufferCount`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/bufferCount.ts) | `bufferCount` |
| [`windowCount`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/windowCount.ts) | `windowCount` |
| [`catchError`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/catchError.ts) | `switchOnError` |
| [`onErrorResumeNext`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/onErrorResumeNextWith.ts) | `concatWithSkipErrors` |
| [`onErrorResumeNextWith`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/onErrorResumeNextWith.ts) | `concatWithSkipErrors` |
| [`retry`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/retry.ts) | `retryOnError` |
| [`repeat`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/repeat.ts) | `repeatOnComplete` |
| [`defaultIfEmpty`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/defaultIfEmpty.ts) | `emitDefaultIfEmpty` |
| [`throwIfEmpty`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/throwIfEmpty.ts) | `errorIfEmpty` |
| [`tap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/tap.ts) | `tap` |
| [`finalize`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/finalize.ts) | `tapOnTeardown` |
| [`materialize`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/materialize.ts) | `materialize` |
| [`dematerialize`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/dematerialize.ts) | `dematerialize` |
| [`connect`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/connect.ts) | `shareWithinSelector` |
| [`multicast`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/multicast.ts) | `shareViaSubjectOnConnect` |
| [`publish`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/publish.ts) | `publishLiveOnConnect` |
| [`publishBehavior`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/publishBehavior.ts) | `publishCurrentFromInitial` |
| [`publishLast`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/publishLast.ts) | `publishLastOnComplete` |
| [`publishReplay`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/publishReplay.ts) | `publishReplayOnConnect` |
| [`refCount`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/refCount.ts) | `connectByRefCount` |
| [`share`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/share.ts) | `shareLiveRefCount` |
| [`shareReplay`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/shareReplay.ts) | `shareReplayKeepConnected` |

## Time-based operators

A clock, a scheduler, a control signal or the relative progress of active Branches affects the result. This group includes operators that also inspect values. For example, `bufferTime(300)` releases a Batch after 300 ms, however many values arrived.

| Original name | New name |
| --- | --- |
| [`takeUntil`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/takeUntil.ts) | `takeUntilSignal` |
| [`skipUntil`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/skipUntil.ts) | `skipUntilSignal` |
| [`mergeAll`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeAll.ts) | `mergeAll` |
| [`mergeMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeMap.ts) | `mergeMapAll` |
| [`mergeMapTo`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeMapTo.ts) | `mergeMapConstantAll` |
| [`flatMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/flatMap.ts) | `mergeMapAll` |
| [`concatAll`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/concatAll.ts) | `concatAll` |
| [`concatMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/concatMap.ts) | `concatMapAll` |
| [`concatMapTo`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/concatMapTo.ts) | `concatMapConstantAll` |
| [`switchAll`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/switchAll.ts) | `switchAll` |
| [`switchMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/switchMap.ts) | `switchMapAll` |
| [`switchMapTo`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/switchMapTo.ts) | `switchMapConstantAll` |
| [`exhaustAll`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/exhaustAll.ts) | `exhaustAll` |
| [`exhaust`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/exhaust.ts) | `exhaustAll` |
| [`exhaustMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/exhaustMap.ts) | `exhaustMapAll` |
| [`expand`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/expand.ts) | `expandMergeMapAll` |
| [`mergeScan`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeScan.ts) | `mergeScanAll` |
| [`switchScan`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/switchScan.ts) | `switchScanAll` |
| [`merge`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/merge.ts) | `mergeWith` |
| [`mergeWith`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeWith.ts) | `mergeWith` |
| [`race`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/race.ts) | `raceFirstNotificationWith` |
| [`raceWith`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/raceWith.ts) | `raceFirstNotificationWith` |
| [`combineLatest`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/combineLatest.ts) | `combineLatestOnAnyWith` |
| [`combineLatestWith`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/combineLatestWith.ts) | `combineLatestOnAnyWith` |
| [`withLatestFrom`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/withLatestFrom.ts) | `combineLatestOnSourceWith` |
| [`combineLatestAll`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/combineLatestAll.ts) | `combineLatestAllOnSourceComplete` |
| [`combineAll`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/combineAll.ts) | `combineLatestAllOnSourceComplete` |
| [`buffer`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/buffer.ts) | `bufferSignal` |
| [`window`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/window.ts) | `windowSignal` |
| [`bufferTime`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/bufferTime.ts) | `bufferTime` |
| [`windowTime`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/windowTime.ts) | `windowTime` |
| [`bufferToggle`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/bufferToggle.ts) | `bufferOpenSignalCloseWhen` |
| [`windowToggle`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/windowToggle.ts) | `windowOpenSignalCloseWhen` |
| [`bufferWhen`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/bufferWhen.ts) | `bufferCloseWhen` |
| [`windowWhen`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/windowWhen.ts) | `windowCloseWhen` |
| [`sample`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/sample.ts) | `sampleFreshLatestSignal` |
| [`sampleTime`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/sampleTime.ts) | `sampleFreshLatestPeriodicTime` |
| [`throttle`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/throttle.ts) | `throttleLeadingOnlyWhen` |
| [`throttleTime`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/throttleTime.ts) | `throttleLeadingOnlyTime` |
| [`audit`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/audit.ts) | `auditLatestWhen` |
| [`auditTime`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/auditTime.ts) | `auditLatestTime` |
| [`debounce`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/debounce.ts) | `debounceLatestWhen` |
| [`debounceTime`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/debounceTime.ts) | `debounceLatestTime` |
| [`delay`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/delay.ts) | `delayEachTime` |
| [`delayWhen`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/delayWhen.ts) | `delayEachWhen` |
| [`timeout`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/timeout.ts) | `errorOnTimeout` |
| [`timeoutWith`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/timeoutWith.ts) | `switchOnTimeoutWith` |
| [`timestamp`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/timestamp.ts) | `mapWithTimestamp` |
| [`timeInterval`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/timeInterval.ts) | `mapWithElapsedTime` |
| [`retryWhen`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/retryWhen.ts) | `retryOnErrorWhen` |
| [`repeatWhen`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/repeatWhen.ts) | `repeatOnCompleteWhen` |
| [`observeOn`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/observeOn.ts) | `scheduleDeliveryOn` |
| [`subscribeOn`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/subscribeOn.ts) | `scheduleConnectionOn` |

## Selected configurations

Keep the numbers and functions in the arguments. Give distinct policies distinct names. For example, a finite `mergeMap` concurrency limit can make inputs wait. A trailing throttle can deliver a pending value at the end of the interval.

| Original call | New name |
| --- | --- |
| `first(predicate)` | `filterTakeFirstOrError` |
| `first(predicate, fallback)` | `filterTakeFirstOrDefault` |
| `last(predicate)` | `filterTakeLastOrErrorOnComplete` |
| `takeWhile(test, true)` | `takeWhileInclusive` |
| `shareReplay({ bufferSize: 1, refCount: true })` | `shareReplayRefCount` |
| `mergeMap(project, 2)` | `mergeMapAllWithLimit` |
| `throttleTime(d, clock, { leading: false, trailing: true })` | `throttleTrailingOnlyTime` |
| `throttleTime(d, clock, { leading: true, trailing: true })` | `throttleLeadingAndTrailingTime` |
| `retry({ count: 2, delay: 500 })` | `retryOnErrorAfterTime` |
| `repeat({ count: 3, delay: 500 })` | `repeatOnCompleteAfterTime` |

## Verification and sources

From the book root run `npm ci`, `npm run demo:flattening` and `npm test`. Check when Ber loses its connection and when the queued lookup starts. The [course experiment](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/composable-behaviors.md#verification) also records projection calls.

The [original analysis](https://github.com/hansschenker/rxjs-composable-behaviors/blob/fe91b513f2f8a19c99d6d076c9dcc4b4c8c96791/README.md) and [two naming tables](https://github.com/hansschenker/rxjs-composable-behaviors/blob/fe91b513f2f8a19c99d6d076c9dcc4b4c8c96791/operator-names.md) come from *RxJS Composable Behaviors*. Its [tests](https://github.com/hansschenker/rxjs-composable-behaviors/blob/fe91b513f2f8a19c99d6d076c9dcc4b4c8c96791/test/operator-names.test.mjs) check the export inventory, alias pairs and selected traces. The names are our proposals. Readers can test them by covering the right column and predicting the behavior before looking up the answer.

## Essential Statements

> **Every operator name should make its constituent behaviors and policies explicit.**

> **Learn the base behaviors once. Understand their combinations everywhere.**

> **The vocabulary of operator names should reflect the compositional nature of RxJS itself.**

[Essential Statements 253–255 in the glossary](https://github.com/hansschenker/rxjs-cse-glossary/blob/main/ESSENTIAL-STATEMENTS.md#composable-behaviors)
