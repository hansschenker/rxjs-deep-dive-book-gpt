# What is the main theme of an RxJS operator?

[Book](../README.md) · [Chapter 9](../journey.md#9--find-an-operator-by-intention) · [Operator index](https://github.com/hansschenker/rxjs-cse-glossary/blob/f163e0400f35a29605fe84812857fc3afd981036/OPERATORS.md)

*Companion to Chapter 9 · RxJS 7.8.2 · Hans Schenker and ChatGPT (OpenAI), AI co-author*

A traveller types **Be**, **Ber**, **Bern**. A single search box raises three different questions.

- **Projection.** What text should we send to the search engine? Trim the input with `map`.
- **State.** How many edits have we seen since the reader connected? Keep a running count with `scan`.
- **Concurrency.** If the lookup for **Ber** is still active when **Bern** arrives, can its reply still update the screen? Use `switchMap` when only the newest lookup may answer.

The **theme** is the question a family of operators helps us answer. The **policy** is the decision we make about that question. The **operator** expresses the decision in RxJS.

Once you have a candidate, [ask what it transforms](operator-transformations.md). Does a second display need to remember its own previous reading, or can it share the first display’s calculation?

## Teach the question before the names

| Theme | What stays the same? | What changes within the family? |
| --- | --- | --- |
| State | Each arrival updates remembered information. | `scan` shows successive states. `reduce` gives a final state on normal completion when one exists. |
| Concurrency | An input can start a Branch. | `mergeMap` allows overlap, `concatMap` queues, `switchMap` replaces the active Branch, and `exhaustMap` ignores new inputs while busy. |
| Projection | Each input supplies one output when the projection succeeds. | `map` applies a function, `mapTo` chooses a constant, and `pluck` follows a property path. |

For the last row, teach `map` first. A constant function explains `mapTo`. A property access with appropriate checks explains `pluck`. RxJS 7.8.2 marks both [`mapTo`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mapTo.ts#L3) and [`pluck`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/pluck.ts#L5) as deprecated. They remain useful when reading existing programs.

## A teaching map of 21 themes

Start each row with the learner’s question. The first name in the right column is a suggested example to try. The map gives each of the [114 names in our pipeable operator catalog](https://github.com/hansschenker/rxjs-cse-glossary/blob/f163e0400f35a29605fe84812857fc3afd981036/data/operators.tsv) one primary home. Four aliases appear in parentheses alongside the corresponding names. These groupings are a teaching proposal for our book.

### What happens to the values?

| Theme | Learner’s question | Operators |
| --- | --- | --- |
| Projection | What should each value become? | `map`, `mapTo`, `pluck` |
| Selection | Which values or positions do I want? | `filter`, `first`, `last`, `find`, `findIndex`, `elementAt`, `ignoreElements` |
| State | What must I remember for the next arrival? | `scan`, `reduce`, `pairwise`, `mergeScan`, `switchScan` |
| Aggregation | What single result should I deliver at closing? | `count`, `min`, `max`, `toArray` |
| Deduplication | Does an earlier occurrence make this one redundant? | `distinctUntilChanged`, `distinct`, `distinctUntilKeyChanged` |
| Evaluation | What yes-or-no question can the sequence answer? | `every`, `isEmpty`, `sequenceEqual` |
| Cardinality | What happens if there are no values or if I require exactly one match? | `defaultIfEmpty`, `throwIfEmpty`, `single` |

### Which part goes where?

| Theme | Learner’s question | Operators |
| --- | --- | --- |
| Boundaries | Where should I start or stop passing values? | `take`, `skip`, `takeLast`, `skipLast`, `takeWhile`, `skipWhile`, `takeUntil`, `skipUntil` |
| Sequencing | What should come before or after this sequence? | `startWith`, `endWith`, `concatWith`, `concat` |
| Segmentation | Which values belong together, and do I need a Batch or a live Window? | `buffer`, `bufferCount`, `bufferTime`, `bufferToggle`, `bufferWhen`, `window`, `windowCount`, `windowTime`, `windowToggle`, `windowWhen` |
| Routing | Which group or path should receive this value? | `groupBy`, `partition` |
| Coordination | How do several inputs contribute to the output, and which input triggers it? | `combineLatestWith`, `withLatestFrom`, `zipWith`, `mergeWith`, `raceWith`, `combineLatest`, `zip`, `merge`, `race`, `combineLatestAll` (`combineAll`), `zipAll` |

### When can work proceed?

| Theme | Learner’s question | Operators |
| --- | --- | --- |
| Concurrency | What happens to new work while a Branch is active? | `mergeMap` (`flatMap`), `concatMap`, `switchMap`, `exhaustMap`, `mergeAll`, `concatAll`, `switchAll`, `exhaustAll` (`exhaust`), `mergeMapTo`, `concatMapTo`, `switchMapTo` |
| Recursion | Can one result describe what to request next? | `expand` |
| Timing | When may a value pass, how much time has elapsed, or has a deadline expired? | `debounceTime`, `debounce`, `throttleTime`, `throttle`, `auditTime`, `audit`, `sampleTime`, `sample`, `delay`, `delayWhen`, `timestamp`, `timeInterval`, `timeout`, `timeoutWith` |
| Scheduling | Should a scheduler arrange the connection or the delivery of notifications? | `subscribeOn`, `observeOn` |
| Sharing | Who shares an execution and what can a late reader see? | `share`, `shareReplay`, `connect`, `refCount`, `multicast`, `publish`, `publishBehavior`, `publishLast`, `publishReplay` |

### What can we observe and how does a run end?

| Theme | Learner’s question | Operators |
| --- | --- | --- |
| Recovery | What should continue after failure? | `catchError`, `onErrorResumeNextWith` (`onErrorResumeNext`) |
| Resubscription | Should we connect to the same source again after error or completion? | `retry`, `retryWhen`, `repeat`, `repeatWhen` |
| Observation | What can I inspect during delivery or when the connection closes? | `tap`, `finalize` |
| Notification protocol | Can values represent next, error and completion notifications and turn back into them? | `materialize`, `dematerialize` |

## Test the distinction

**State or aggregation?** Give a reader the numbers 4, 2 and 7. After the third reading, leave the source open. A running count from a seeded `scan` has shown 1, 2 and 3. A `count` reader is still waiting. [Teach `reduce` first](bird-lists.md#four-closing-reports-from-one-rule), then let learners derive all four closing reports. State explains the mechanism. Aggregation explains why the reader chose it.

**Selection or a boundary?** Try 2, 5, 3 with “less than four”. `filter` delivers 2 and 3. `takeWhile` delivers 2 and closes at 5. The same predicate answers a different question. The boundary changes the [lifetime of the connection](algebra.md#1-completion-can-become-a-value).

**Segmentation or routing?** Each bus departure closes a Batch of ticket sales. `buffer` delivers the finished Batch as an array. `window` opens [a Window into Time](operator-transformations.md#a-window-into-time) so the reader can follow each sale as it happens. If the question is which route each sale belongs to, use `groupBy` with a route key.

**Coordination or concurrency?** If we already have temperature and humidity readings, decide [which values belong together](receipts.md). If each station selection creates a new lookup, decide [which work may remain active](04-first-principles.md#a-three-level-teaching-model). An operator such as `mergeScan` raises two questions at once. It remembers state and admits overlapping Branches.

**Does `All` mean every Branch gets a turn?** Reuse [the two lookups from Chapter 4](04-first-principles.md#where-did-all-go-in-mergemap). The source supplies A at 0 ms and B at 100 ms. Each lookup gives one reply, A after 300 ms and B after 50 ms, measured from connection. Run each operator separately. Leave the source open. Which lookups start?

- [`mergeAll()`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeAll.ts) starts both as they arrive. [`switchAll()`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/switchAll.ts) closes A to start B. [`concatAll()`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/concatAll.ts) starts B at 300 ms. [`exhaustAll()`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/exhaustAll.ts) never starts B.
- [`combineLatestAll()`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/combineLatestAll.ts) and [`zipAll()`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/zipAll.ts) start neither lookup. Both [collect the Branches until the source completes](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/joinAllInternals.ts). Now complete the source at 101 ms. Both lookups start then. B replies first at 151 ms. At 401 ms each operator delivers `[A, B]` in source order.

Read **`…All`** as *flatten one level*. The source supplies Branches. The rest of the name tells us when to connect and how their values contribute to one output sequence.

**Timing or scheduling?** A 300 ms quiet period is a condition for releasing a search. A scheduler supplies the clock for that interval. Moving the delivery of every notification onto a scheduler with `observeOn` does not suppress a burst of edits.

**Recovery or resubscription?** A failed lookup can switch to a cached result with `catchError` or try the same source again with `retry`. A successful completion can start another run with `repeat`. Explicit cancellation alone triggers neither `retry` nor `repeat`.

**Observation or protocol?** Use `tap` to inspect a value and `finalize` to observe teardown, even if the reader leaves early. With `materialize`, a source error becomes a notification value that the reader can inspect. It takes `dematerialize` to turn it back into an error signal.

The map covers the pipeable names in the project catalog, including older names and aliases. Some names such as `concat` and `merge` also have creation forms. Those forms are outside this count. The underlying 110 behavior cards and their strategy labels remain available in the [glossary](https://github.com/hansschenker/rxjs-cse-glossary/blob/f163e0400f35a29605fe84812857fc3afd981036/OPERATORS.md).
