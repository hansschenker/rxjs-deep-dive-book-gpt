# Composable Behaviors

[Book](../README.md) · [Two directions](#one-table-two-directions) · [Chapter 4](04-first-principles.md#learning-and-combining-base-behaviors) · [Value-based names](#value-based-operators) · [Time-based names](#time-based-operators) · [Course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/composable-behaviors.md#worksheet)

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

### One table, two directions

The [operator tables](#reading-the-two-tables) serve two readers. One has inherited a line of RxJS code. The other has a requirement and needs to write that line. Both use **New name** to connect the RxJS spelling with a prediction.

| Direction | Start with | Work through **New name** | Check the result |
| --- | --- | --- | --- |
| Learning | **Original name** in existing code | Separate the parts and predict what each one does. | Reveal **Behavior** and test the prediction. |
| Construction | The behavior you want | Choose the parts, compose a name and find its row. | Read **Original name** and test that call against the requirement. |

**Learning.** You inherit `station$.pipe(withLatestFrom(language$))`. Find `withLatestFrom` in the [time-based table](#time-based-operators). Cover **Behavior** and read `combineLatestOnSourceWith` in parts. `combineLatest` uses the most recent value from each input. `OnSource` gives the station sequence the right to trigger output. `With` asks for the other input, here the language sequence.

Suppose the traveller has selected Bern and German. They change only the language to French. Will the display receive a new pair? **No.** The operator remembers French for the next station selection. Now uncover the hint, “Combine latest when the source emits”.

**Construction.** The traveller wants the display to update immediately when the language changes, too. Keep `combineLatest` and `With`. Replace `OnSource` with `OnAny`. Looking up `combineLatestOnAnyWith` leads to `combineLatestWith` and the older pipeable spelling `combineLatest`. Choose `station$.pipe(combineLatestWith(language$))`.

**Verify.** Use a separate, unshared run for each call. The times below come from the [virtual-clock experiment](https://github.com/hansschenker/rxjs-composable-behaviors/blob/41277d29f8fbce9fa694a7cdeb35388f67b502a6/test/trigger-control.test.mjs#L57-L65). Each cell shows a newly emitted pair.

| Time | Input | `OnSource` | `OnAny` |
| --- | --- | --- | --- |
| 0 ms | Select Bern | — | — |
| 3 ms | Select German | — | Bern, German |
| 5 ms | Switch to French | — | Bern, French |
| 6 ms | Select Basel | Basel, French | Basel, French |

Both runs finish with the same pair. **The language change at 5 ms tells us whether we chose the right operator.** If the reader leaves at 4 ms, neither later input reaches that reader.

The **Behavior** hint gives a quick check. The trace also reveals a prerequisite the hint leaves implicit. Both inputs must have supplied a value. A pipeline builder can use the composed name to find candidates, then check which input is the source, whether both are ready and which event must cause the next output.

### Learn from the New name column

**The combination can be new even when every part is familiar.** Hans suggests using the **New name** column as a learning exercise. Define a part before using it in a new combination, then keep its meaning consistent. The 28 starting behaviors give us verbs. We also need words for positions, boundaries and outcomes.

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

Here `odd` tests whether a number is odd. Until the source completes, all three readers are still waiting. The **Behavior** column shows what happens on completion without a match.

| Original call | New name | Behavior |
| --- | --- | --- |
| [`find(odd)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/find.ts) | `filterTakeFirstOrUndefined` | Emit `undefined`, then complete. |
| [`first(odd)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/first.ts) | `filterTakeFirstOrError` | Signal `EmptyError`. |
| [`first(odd, -1)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/first.ts) | `filterTakeFirstOrDefault` | Emit `-1`, then complete. |

Disconnect before completion and none of the three endings runs. If the source fails before a match, all three forward that failure.

</details>

Now cover the **New name** column. Keep the first-match rule and ask for a fallback of zero. Which ending do you need? Changing the fallback from `-1` to `0` changes the argument. The policy still reads `OrDefault`.

### Find an operator by composing the behavior

Hans suggested using the **New name** column in reverse. Start with the result you want. Build as much of the name as you can, find the matching rows and read back to the **Original name** column.

Try “Find the first odd number.” Compose `filter` + `Take` + `First`. Search the [value-based table](#value-based-operators) and the [configured calls](#selected-configurations) for names beginning with `filterTakeFirst`. Four rows match. **The different endings tell us which question to ask next.**

1. Do you need the value or its position in the original sequence? For the position, choose `IndexOrMinusOne`.
2. For the value, what should happen if the source completes without a match? Choose `OrUndefined`, `OrError` or `OrDefault`.

| Wanted outcome | Completed teaching name | RxJS 7.8.2 call |
| --- | --- | --- |
| Position, or −1 | `filterTakeFirstIndexOrMinusOne` | `findIndex(odd)` |
| Value, or undefined | `filterTakeFirstOrUndefined` | `find(odd)` |
| Value, or an error | `filterTakeFirstOrError` | `first(odd)` |
| Value, or zero | `filterTakeFirstOrDefault` | `first(odd, 0)` |

Check the first two rows with **2, 3, 6**. The position is **1** and the value is **3**. With **2, 4, 6** followed by completion, the four rows give **−1**, **undefined**, **EmptyError** and **0**, respectively. The last choice puts `OrDefault` in the name and the actual fallback in the argument list.

**How often does a completed name identify one row?** The [reference snapshot](https://github.com/hansschenker/rxjs-composable-behaviors/blob/41277d29f8fbce9fa694a7cdeb35388f67b502a6/operator-names.md) has 114 operator rows and 10 configuration examples. Grouping by the exact proposed name gives 115 names. Of these, 106 lead to one row and nine lead to two. For instance, `mergeMapAll` finds both `mergeMap` and its alias [`flatMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/flatMap.ts). Check the accepted arguments when two spellings remain. If no row matches, the tables may need another configuration example, or the intention may call for a pipeline.

### Test the name in both directions

Hans proposes using the operator search to test the naming scheme itself. Give two readers the same vocabulary. Give one reader an intention and ask for a name. Give the other the name and ask for a prediction. Keep the **Behavior** column covered until both have answered.

Try this intention. “Keep the latest edit. Restart the wait on every edit. If the input completes during the wait, deliver the pending edit immediately.” Does `debounceLatestTime` tell the second reader what to do at completion? Ask which part of the name, or which previously learned definition, supplies that answer.

Use a separate connection for each run. A arrives at 0 ms and B at 3 ms. Both waits last 5 ms. Change only the source completion time.

| Current teaching name | Source completes at 10 ms | Source completes at 4 ms |
| --- | --- | --- |
| [`debounceLatestTime`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/debounceTime.ts) | B at 8 ms, complete at 10 ms | B and completion at 4 ms |
| [`auditLatestTime`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/audit.ts) | B at 5 ms, complete at 10 ms | B and completion at 5 ms |

The first run reveals who starts the timer. The second reveals who can end the wait early. The same B reaches both readers, so a test that records only values misses both decisions.

**Try two candidate endings.** Define `FlushOnComplete` as releasing a pending value immediately on normal source completion. Define `WaitOnComplete` as keeping an active deadline, then releasing the pending value and completing. Test `debounceLatestTimeFlushOnComplete` and `auditLatestTimeWaitOnComplete` with another reader. Now cancel the reader at 2 ms. Neither ending applies. The reader receives no value and no completion.

Keep a shorter name if the shared definition of its parts already predicts both runs. If readers must guess the same decision, make that decision explicit and repeat the test. The candidates above are for comparison. The reference tables retain their current names.

### One name for the reader and the pipeline builder

Hans proposes a priority for the **New name** column. Follow the formal rules of the vocabulary even when the result sounds awkward in English. The **Behavior** column can express the same decision in ordinary language.

Consider the intention “Look up every edit, but let only the latest lookup answer.” The user needs to know whether an earlier reply can still reach the display. The [RxJS Construction Engine](https://github.com/hansschenker/rxjs-cse) needs enough information to select the right operator and request the right arguments.

| Part of `switchMapAll` | What the reader predicts | What the builder needs |
| --- | --- | --- |
| `switch` | A new edit closes the previous Branch. | Select the latest-only policy. |
| `Map` | Each admitted edit describes a lookup. | Require a projection from query to Branch. |
| `All` | Replies reach one output sequence. | Flatten one level under that policy. |

#### A rule we can check

Restrict the first experiment to the default forms of four policies. Each input either supplies Branches directly or needs a projection. This gives four times two, **eight possible plans**.

```text
Policy ::= merge | concat | switch | exhaust
Name   ::= Policy All | Policy Map All
```

Join the parts without spaces. For each plan, there must be exactly one canonical name. Reading that name back must recover the same policy and input form.

$$
\operatorname{decode}(\operatorname{encode}(p)) = p
$$

Here $p$ is a plan within the eight supported forms. Two different plans cannot share a name under this rule. Otherwise decoding that one name would have to return two answers. RxJS aliases can still refer to the same plan. The name records the slot for a projection. The application supplies the function that fills it.

#### Build a step and check its behavior

The [TypeScript example](../src/behavior-name.ts) uses a finite set of known names and the existing RxJS 7.8.2 operators. Given a sequence of query strings `queries$` and a function `lookup` that returns an Observable of replies, the example works in both directions.

```ts
const name = nameOf({ policy: 'switch', input: 'project' })
// 'switchMapAll'

const plan = planFor(name)
// { policy: 'switch', input: 'project' }

const replies$ = queries$.pipe(buildStep(name, lookup))
// Same selected operator as queries$.pipe(switchMap(lookup))
```

The builder selects `switchMap` directly. It leaves the source, the lookup function and any sharing decision to the application. Connecting a reader activates this example. When Bern arrives at 100 ms, the old Branch closes before the new projection runs. A recorded reply alone cannot establish that the old Branch closed.

From the book root, run `npm ci`, `npm run build` and `node --test test/behavior-name.test.mjs`. The [checks](../test/behavior-name.test.mjs) separate two questions. Do all eight plans survive the round trip through their names? Do the constructed steps deliver the predicted replies and close the predicted connections? The second question needs independent traces. A builder can spell a name correctly and still select the wrong operator.

#### Which index?

Apply the same standard to `filterTakeFirstIndexOrMinusOne`. For the sequence **2, 3, 6**, the first odd value has position **1** in the source and position **0** after filtering. RxJS `findIndex(odd)` returns **1**. Reading `filter` as an instruction to discard values before counting positions would give the wrong answer.

One candidate spelling is `filterTakeFirstSourceIndexOrMinusOne`. Alternatively, define `Index` to mean the original source position throughout this family. Either rule must let a reader and a builder agree on **1**. The tables below retain the current names. The eight-form example does not yet construct this selection family.

## Reading the two tables

The left column links to the RxJS 7.8.2 source. **Use the original names in code.** The middle column gives our teaching names for the default policies. Cover **Behavior**, predict the result and reveal the hint to check your answer. Some names already carry the intended meaning. Four aliases are included, so the 114 spellings represent 110 exported functions. Older overloads can differ even when the proposed names agree.

We use the [Reactive Semantic Matrix](https://github.com/hansschenker/rxjs-rsm/blob/e45f3b8256e9f5c1db34e236e4a11fb1203a6410/matrix.json) to give each name one place. A required time dependency takes precedence, including cases that also use values. A policy that only becomes time-dependent with optional settings is grouped by its default. The two groups are a teaching choice.

In these tables, `Signal` takes a Control Source directly, `When` takes a function that selects or creates a Control Source, and `Time` points to a clock. With `…AllOnSourceComplete`, the source that must complete is the one supplying Branches. For the seven pipeable names `combineLatest`, `concat`, `merge`, `onErrorResumeNext`, `partition`, `race` and `zip`, use the [rxjs/operators entry point](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/operators/index.ts). Their names have a different role at the package root.

Compare `zipWith` and `combineLatestWith`. The former pairs by position. The latter needs a first value from every input, then reacts to the latest arrival from any of them. That explains why the second belongs to the time group even without a clock. Similarly, `concatWith` follows a fixed list, while `concatMap` deals with new arrivals during an active Branch.

### What do On and When mean?

Read `retryOnErrorWhen` as three parts. **Retry** says what to do. **OnError** identifies the source event that brings the retry policy into play. **When** asks the application for a function that returns a Control Source. A value from that Control Source starts another attempt.

| Part | Question for the reader | What the builder needs |
| --- | --- | --- |
| `On` + event | Which event or input activates the rule? | A named trigger such as `OnComplete`, `OnError` or `OnSource`. |
| `When` | Who supplies the control rule? | A function that creates or selects a Control Source. |
| `Signal` | Do we already have the Control Source? | The Control Source itself. |
| `By` + criterion | What determines membership, pairing or connection lifetime? | A predicate, a key, a position or the active reader count. |

Try a lookup that fails at 100 ms. Give each run a private connection and a virtual clock. With `retry(1)`, the next attempt starts at 100 ms. With [`retryWhen`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/retryWhen.ts) and a rule that delays each error by 200 ms, the Control Source emits at 300 ms. Disconnect at 200 ms and the next attempt never starts. The event and the permission to act can occur at different times.

In [`bufferWhen`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/bufferWhen.ts), the function supplies a closing signal for each Batch. The operator determines how to use that signal. A Boolean test belongs to a different form, as in `takeWhile`.

**Schedulers have their own spelling.** The [earlier vocabulary](https://github.com/hansschenker/rxjs-operator-renaming/blob/1b3e90f9427d1eeeb25717a63cb9f26b285816a5/naming-lessons.md#input-forms) used a final `On` for the scheduler argument. We now write `scheduleDeliveryOnScheduler` and `scheduleConnectionOnScheduler`. Read `OnScheduler` as one binding to the scheduler that handles delivery or connection. It leaves the event question open.

### What does By decide?

“Split the readings” gives us an action. We still need the output structure. Two paths for matching and nonmatching readings give `partitionByPredicate` (`partition`). A live group for each station gives `partitionByKeyIntoLiveGroups` (`groupBy`). Even a Boolean key can distinguish these cases. A partition offers two paths immediately. A group appears when its first value arrives.

“Pair first with first, second with second” gives `ByIndex` without using the word “by”. If the inputs are already available, look up `combineByIndexWith` (`zipWith`). If a source supplies Branches and must complete before pairing starts, look up `combineByIndexAllOnSourceComplete` (`zipAll`). **Position decides which values belong together. Completion decides when to connect to the Branches.** Output still needs a value from each Branch.

The fourth criterion governs a connection. In `connectByRefCount` (`refCount`), the first reader connects the shared source and the last reader leaving closes an active connection.

The [executable naming rules](https://github.com/hansschenker/rxjs-composable-behaviors/blob/41277d29f8fbce9fa694a7cdeb35388f67b502a6/naming-rules.md) treat criterion, event and control as independent decisions. The [lookup examples](https://github.com/hansschenker/rxjs-composable-behaviors/blob/41277d29f8fbce9fa694a7cdeb35388f67b502a6/test/rules.test.mjs) include a useful check. “Retry when the source fails” gives the default `retryOnError`. “Delay each value by 200 ms” gives `delayEachTime`. The use case determines the decision even when its connecting words suggest another spelling.

## Value-based operators

We group values, counts, positions, sequence order and lifecycle events here when the default policy has no separate timing requirement. For example, `bufferCount(3)` releases a Batch after three values, however far apart they arrive.

| Original name | New name | Behavior |
| --- | --- | --- |
| [`map`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/map.ts) | `map` | Transform each value |
| [`mapTo`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mapTo.ts) | `mapConstant` | Emit one fixed value per input |
| [`pluck`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/pluck.ts) | `mapPath` | Read a nested property from each value |
| [`filter`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/filter.ts) | `filter` | Keep values that pass the test |
| [`partition`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/partition.ts) | `partitionByPredicate` | Split matches from nonmatches |
| [`groupBy`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/groupBy.ts) | `partitionByKeyIntoLiveGroups` | Open one live group per key |
| [`pairwise`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/pairwise.ts) | `bufferAdjacentPairs` | Pair each value with the previous one |
| [`ignoreElements`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/ignoreElements.ts) | `skipValuesKeepTermination` | Pass only completion or error |
| [`take`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/take.ts) | `takeFirstCount` | Take up to N values, then complete |
| [`skip`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/skip.ts) | `skipFirstCount` | Ignore the first N values |
| [`takeLast`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/takeLast.ts) | `takeLastCountOnComplete` | Emit the last N values on completion |
| [`skipLast`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/skipLast.ts) | `skipLastCount` | Hold back the last N values |
| [`takeWhile`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/takeWhile.ts) | `takeWhileExclusive` | Stop before the first nonmatch |
| [`skipWhile`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/skipWhile.ts) | `skipWhile` | Skip until the first nonmatch |
| [`elementAt`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/elementAt.ts) | `takeAtIndexOrError` | Emit the value at the index or error |
| [`first`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/first.ts) | `takeFirstOrError` | Emit the first value or error if empty |
| [`last`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/last.ts) | `takeLastOrErrorOnComplete` | Emit last on completion, error if empty |
| [`single`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/single.ts) | `requireExactlyOneOrError` | Error unless exactly one value matches |
| [`find`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/find.ts) | `filterTakeFirstOrUndefined` | Emit the first match or undefined |
| [`findIndex`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/findIndex.ts) | `filterTakeFirstIndexOrMinusOne` | Emit the first matching index or -1 |
| [`distinct`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/distinct.ts) | `distinctHistory` | Skip previously seen keys |
| [`distinctUntilChanged`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/distinctUntilChanged.ts) | `distinctConsecutive` | Skip repeats of the last emitted value |
| [`distinctUntilKeyChanged`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/distinctUntilKeyChanged.ts) | `distinctConsecutiveKey` | Skip consecutive equal key values |
| [`every`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/every.ts) | `testEveryUntilFalse` | Emit false at the first failed test |
| [`isEmpty`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/isEmpty.ts) | `testEmptyUntilFirstValue` | Emit true only on empty completion |
| [`sequenceEqual`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/sequenceEqual.ts) | `compareInOrderWith` | Check equal values in the same order |
| [`scan`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/scan.ts) | `scanEach` | Emit each updated state |
| [`reduce`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/reduce.ts) | `reduceOnComplete` | Emit the final state on completion |
| [`count`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/count.ts) | `reduceCountOnComplete` | Emit the count on completion |
| [`max`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/max.ts) | `reduceMaxOnComplete` | Emit the largest value on completion |
| [`min`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/min.ts) | `reduceMinOnComplete` | Emit the smallest value on completion |
| [`toArray`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/toArray.ts) | `bufferOnComplete` | Emit one array on completion |
| [`concat`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/concat.ts) | `concatWith` | Connect to each source in turn |
| [`concatWith`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/concatWith.ts) | `concatWith` | Connect to each source in turn |
| [`startWith`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/startWith.ts) | `concatValuesBefore` | Emit given values before connecting |
| [`endWith`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/endWith.ts) | `concatValuesOnComplete` | Append values after normal completion |
| [`zip`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/zip.ts) | `combineByIndexWith` | Pair values by position |
| [`zipWith`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/zipWith.ts) | `combineByIndexWith` | Pair values by position |
| [`zipAll`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/zipAll.ts) | `combineByIndexAllOnSourceComplete` | On source completion, pair by index |
| [`bufferCount`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/bufferCount.ts) | `bufferCount` | Collect N values per Batch |
| [`windowCount`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/windowCount.ts) | `windowCount` | Open a live Window every N values |
| [`catchError`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/catchError.ts) | `switchOnError` | Switch to a replacement on error |
| [`onErrorResumeNext`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/onErrorResumeNextWith.ts) | `concatWithSkipErrors` | Move to the next source even on error |
| [`onErrorResumeNextWith`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/onErrorResumeNextWith.ts) | `concatWithSkipErrors` | Move to the next source even on error |
| [`retry`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/retry.ts) | `retryOnError` | Reconnect after an error |
| [`repeat`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/repeat.ts) | `repeatOnComplete` | Reconnect after normal completion |
| [`defaultIfEmpty`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/defaultIfEmpty.ts) | `emitDefaultIfEmpty` | Emit a fallback on empty completion |
| [`throwIfEmpty`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/throwIfEmpty.ts) | `errorIfEmpty` | Signal an error on empty completion |
| [`tap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/tap.ts) | `tap` | Observe events as they pass |
| [`finalize`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/finalize.ts) | `tapOnTeardown` | Run on completion, error or cancellation |
| [`materialize`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/materialize.ts) | `materialize` | Turn notifications into values |
| [`dematerialize`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/dematerialize.ts) | `dematerialize` | Turn values back into notifications |
| [`connect`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/connect.ts) | `shareWithinSelector` | Share one source within the selector |
| [`multicast`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/multicast.ts) | `shareViaSubjectOnConnect` | Share via a Subject when connected |
| [`publish`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/publish.ts) | `publishLiveOnConnect` | Broadcast live on explicit connection |
| [`publishBehavior`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/publishBehavior.ts) | `publishCurrentFromInitial` | Start with a seed and share the latest |
| [`publishLast`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/publishLast.ts) | `publishLastOnComplete` | Share the last value on completion |
| [`publishReplay`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/publishReplay.ts) | `publishReplayOnConnect` | Replay saved values to late readers |
| [`refCount`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/refCount.ts) | `connectByRefCount` | Connect while readers are present |
| [`share`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/share.ts) | `shareLiveRefCount` | Share until the last reader leaves |
| [`shareReplay`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/shareReplay.ts) | `shareReplayKeepConnected` | Stay connected even with no readers |

## Time-based operators

A clock, a scheduler, a control signal or the relative progress of active Branches affects the result. This group includes operators that also inspect values. For example, `bufferTime(300)` releases a Batch after 300 ms, however many values arrived.

| Original name | New name | Behavior |
| --- | --- | --- |
| [`takeUntil`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/takeUntil.ts) | `takeUntilSignal` | Stop when the signal emits |
| [`skipUntil`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/skipUntil.ts) | `skipUntilSignal` | Pass values once the signal emits |
| [`mergeAll`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeAll.ts) | `mergeAll` | Let Branches overlap |
| [`mergeMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeMap.ts) | `mergeMapAll` | Project inputs and let Branches overlap |
| [`mergeMapTo`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeMapTo.ts) | `mergeMapConstantAll` | Run the same Branch with overlap |
| [`flatMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/flatMap.ts) | `mergeMapAll` | Project inputs and let Branches overlap |
| [`concatAll`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/concatAll.ts) | `concatAll` | Run one Branch at a time in order |
| [`concatMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/concatMap.ts) | `concatMapAll` | Queue inputs before projection |
| [`concatMapTo`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/concatMapTo.ts) | `concatMapConstantAll` | Queue runs of the same Branch |
| [`switchAll`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/switchAll.ts) | `switchAll` | Keep only the latest Branch connected |
| [`switchMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/switchMap.ts) | `switchMapAll` | Close the old Branch before projecting |
| [`switchMapTo`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/switchMapTo.ts) | `switchMapConstantAll` | Restart the same Branch on each input |
| [`exhaustAll`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/exhaustAll.ts) | `exhaustAll` | Ignore new Branches while busy |
| [`exhaust`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/exhaust.ts) | `exhaustAll` | Ignore new Branches while busy |
| [`exhaustMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/exhaustMap.ts) | `exhaustMapAll` | Skip new inputs while a Branch is active |
| [`expand`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/expand.ts) | `expandMergeMapAll` | Feed each result back into projection |
| [`mergeScan`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeScan.ts) | `mergeScanAll` | Update state from overlapping Branches |
| [`switchScan`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/switchScan.ts) | `switchScanAll` | Update state from the latest Branch |
| [`merge`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/merge.ts) | `mergeWith` | Interleave values as they arrive |
| [`mergeWith`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeWith.ts) | `mergeWith` | Interleave values as they arrive |
| [`race`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/race.ts) | `raceFirstNotificationWith` | First notification wins the race |
| [`raceWith`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/raceWith.ts) | `raceFirstNotificationWith` | First notification wins the race |
| [`combineLatest`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/combineLatest.ts) | `combineLatestOnAnyWith` | Combine latest when any input emits |
| [`combineLatestWith`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/combineLatestWith.ts) | `combineLatestOnAnyWith` | Combine latest when any input emits |
| [`withLatestFrom`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/withLatestFrom.ts) | `combineLatestOnSourceWith` | Combine latest when the source emits |
| [`combineLatestAll`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/combineLatestAll.ts) | `combineLatestAllOnSourceComplete` | On source completion, combine latest |
| [`combineAll`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/combineAll.ts) | `combineLatestAllOnSourceComplete` | On source completion, combine latest |
| [`buffer`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/buffer.ts) | `bufferSignal` | Release the Batch on each signal |
| [`window`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/window.ts) | `windowSignal` | Open a new live Window on each signal |
| [`bufferTime`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/bufferTime.ts) | `bufferTime` | Release a Batch at each time boundary |
| [`windowTime`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/windowTime.ts) | `windowTime` | Open a live Window per time interval |
| [`bufferToggle`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/bufferToggle.ts) | `bufferOpenSignalCloseWhen` | Open on signal, close each Batch by rule |
| [`windowToggle`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/windowToggle.ts) | `windowOpenSignalCloseWhen` | Open on signal, close by Window rule |
| [`bufferWhen`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/bufferWhen.ts) | `bufferCloseWhen` | Renew the close signal for each Batch |
| [`windowWhen`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/windowWhen.ts) | `windowCloseWhen` | Renew the close signal for each Window |
| [`sample`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/sample.ts) | `sampleFreshLatestSignal` | On signal, emit the latest if fresh |
| [`sampleTime`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/sampleTime.ts) | `sampleFreshLatestPeriodicTime` | On each tick, emit the latest if fresh |
| [`throttle`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/throttle.ts) | `throttleLeadingOnlyWhen` | Emit first, then wait for a signal |
| [`throttleTime`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/throttleTime.ts) | `throttleLeadingOnlyTime` | Emit first, then wait a fixed time |
| [`audit`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/audit.ts) | `auditLatestWhen` | Emit the latest on the closing signal |
| [`auditTime`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/auditTime.ts) | `auditLatestTime` | Emit latest when the first timer ends |
| [`debounce`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/debounce.ts) | `debounceLatestWhen` | Restart the wait for the latest value |
| [`debounceTime`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/debounceTime.ts) | `debounceLatestTime` | Emit the latest after a quiet interval |
| [`delay`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/delay.ts) | `delayEachTime` | Delay each value by the given time |
| [`delayWhen`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/delayWhen.ts) | `delayEachWhen` | Each value waits for its own signal |
| [`timeout`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/timeout.ts) | `errorOnTimeout` | Signal an error if a deadline is missed |
| [`timeoutWith`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/timeoutWith.ts) | `switchOnTimeoutWith` | Switch to a fallback on timeout |
| [`timestamp`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/timestamp.ts) | `mapWithTimestamp` | Attach the current time to each value |
| [`timeInterval`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/timeInterval.ts) | `mapWithElapsedTime` | Attach time since last value or start |
| [`retryWhen`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/retryWhen.ts) | `retryOnErrorWhen` | After error, retry on a signal |
| [`repeatWhen`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/repeatWhen.ts) | `repeatOnCompleteWhen` | After completion, repeat on a signal |
| [`observeOn`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/observeOn.ts) | `scheduleDeliveryOnScheduler` | Schedule delivery to the reader |
| [`subscribeOn`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/subscribeOn.ts) | `scheduleConnectionOnScheduler` | Schedule connection to the source |

## Selected configurations

Keep the numbers and functions in the arguments. Give distinct policies distinct names. For example, a finite `mergeMap` concurrency limit can make inputs wait. A trailing throttle can deliver a pending value at the end of the interval.

| Original call | New name | Behavior |
| --- | --- | --- |
| `first(predicate)` | `filterTakeFirstOrError` | Emit the first match or signal an error |
| `first(predicate, fallback)` | `filterTakeFirstOrDefault` | Emit the first match or a fallback |
| `last(predicate)` | `filterTakeLastOrErrorOnComplete` | On completion, emit last match or error |
| `takeWhile(test, true)` | `takeWhileInclusive` | Include the first value that fails |
| `shareReplay({ bufferSize: 1, refCount: true })` | `shareReplayRefCount` | Replay one, disconnect at zero readers |
| `mergeMap(project, 2)` | `mergeMapAllWithLimit` | Run at most two Branches at once |
| `throttleTime(d, clock, { leading: false, trailing: true })` | `throttleTrailingOnlyTime` | Emit the latest only at interval end |
| `throttleTime(d, clock, { leading: true, trailing: true })` | `throttleLeadingAndTrailingTime` | Emit first, then latest if pending |
| `retry({ count: 2, delay: 500 })` | `retryOnErrorAfterTime` | Retry up to twice, waiting 500 ms each |
| `repeat({ count: 3, delay: 500 })` | `repeatOnCompleteAfterTime` | Run three times with 500 ms gaps |

## Verification and sources

From the book root run `npm ci`, `npm run demo:flattening` and `npm test`. Check when Ber loses its connection and when the queued lookup starts. The [course experiment](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/composable-behaviors.md#verification) also records projection calls.

The [original analysis](https://github.com/hansschenker/rxjs-composable-behaviors/blob/41277d29f8fbce9fa694a7cdeb35388f67b502a6/README.md) and [two naming tables](https://github.com/hansschenker/rxjs-composable-behaviors/blob/41277d29f8fbce9fa694a7cdeb35388f67b502a6/operator-names.md) come from *RxJS Composable Behaviors*. Its [tests](https://github.com/hansschenker/rxjs-composable-behaviors/blob/41277d29f8fbce9fa694a7cdeb35388f67b502a6/test/operator-names.test.mjs) check the export inventory, alias pairs and selected traces. The names are our proposals. Readers can test them by covering **Behavior** and predicting the result from the proposed name.

## Essential Statements

> **Every operator name should make its constituent behaviors and policies explicit.**

> **Learn the base behaviors once. Understand their combinations everywhere.**

> **The vocabulary of operator names should reflect the compositional nature of RxJS itself.**

### Learning and construction

> **An operator name can become a compositional specification of its behavior.**

> **Learn the basic behaviors once. Derive the operators from their composition.**

[Essential Statements 253–257 in the glossary](https://github.com/hansschenker/rxjs-cse-glossary/blob/main/ESSENTIAL-STATEMENTS.md#composable-behaviors)
