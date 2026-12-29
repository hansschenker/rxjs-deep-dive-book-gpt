# Principles of Functional Reactive Programming in RxJS

[Book](../README.md) · [Chapter 8](../journey.md#8--state-remembers-a-history) · [TypeScript](../src/frp.ts) · [Demo](../src/frp-demo.ts) · [Tests](../test/frp.test.mjs)

*Companion to Chapter 8 · RxJS 7.8.2 · Hans Schenker, author and teaching direction · ChatGPT (OpenAI), AI co-author*

Two bikes are waiting at the station. Three friends want to ride together. The board says **No**. One friend decides to walk. No bike has moved. Should the board change?

If the board listens only for bikes being borrowed or returned, it will stay wrong until the next bike moves. To answer the question, the board needs to know **what is true now** about both the bikes and the riders.

## Intuition · From the Scala course to RxJS

Watch the [Scala lectures](https://www.youtube.com/playlist?list=PLMhMDErmC1TdBMxd3KnRfYiBV2ELvLyxN) alongside the [companion repository](https://github.com/vasnake/Principles-of-Reactive-Programming). The most revealing comparison is between two versions of the same bank account example.

- In [worksheet 2.7](https://github.com/vasnake/Principles-of-Reactive-Programming/blob/66b432473a81342569394c331fc092b8f39505de/worksheets/src/main/scala/ws2.7ClassicObserver.sc#L52-L94), each account announces a change. A subscriber reads the balances and updates a stored total.
- In [worksheet 2.8](https://github.com/vasnake/Principles-of-Reactive-Programming/blob/66b432473a81342569394c331fc092b8f39505de/worksheets/src/main/scala/ws2.8FRP.sc#L104-L145), the total is defined as a signal that depends on the account balances. A further signal can use that total.
- [Worksheet 2.9](https://github.com/vasnake/Principles-of-Reactive-Programming/blob/66b432473a81342569394c331fc092b8f39505de/worksheets/src/main/scala/ws2.9FRPImplementation.sc) and the [calculator’s Signal implementation](https://github.com/vasnake/Principles-of-Reactive-Programming/blob/66b432473a81342569394c331fc092b8f39505de/w2/calculator/src/main/scala/calculator/Signal.scala#L5-L44) show how reading a signal while evaluating an expression records a dependency. When an input changes, the implementation can reevaluate the affected expression.

A **deposit** happens at a particular time. A **balance** still has a value between deposits. The **total** is a value we derive from the balances. If a reader arrives between deposits, what should that reader see?

The [original FRP work of Elliott and Hudak](https://conal.net/papers/icfp97/) distinguishes events from time-varying values called behaviors. Here we use the Scala course’s discrete signals. An RxJS Observable describes a sequence of notifications. To model a current value, we decide how it starts, what updates it and what a new reader sees.

### Experiment 1 · Who updates the total?

Start both accounts at zero. Put 20 in A, put 30 in B, then take 10 out of B. Write down the two balances before predicting the total.

| What happened | A | B | Total |
| --- | ---: | ---: | ---: |
| Open both accounts | 0 | 0 | 0 |
| Deposit into A | 20 | 0 | 20 |
| Deposit into B | 20 | 30 | 50 |
| Withdraw from B | 20 | 20 | 40 |

Here is our two-account adaptation using the worksheet’s signal API. The parentheses read the current balances.

```scala
val total = Signal { a.balance() + b.balance() }
```

In RxJS, we name the two dependencies explicitly. Each input supplies **balances**, so B supplies its new balance of 20 after the withdrawal.

```ts
const total$ = combineLatest([a$, b$]).pipe(
  map(([a, b]) => a + b)
)
```

The [demo](../src/frp-demo.ts) uses two `BehaviorSubject` inputs initialized to zero. Once each source has supplied a balance, either can trigger the calculation. A reader subscribes to the result to receive new totals. If the inputs were individual transactions, we would first need a rule for accumulating a balance.

## Specification · Can we ride together?

Return to the bike station. It has three docks and opens with two bikes. The group starts with three riders. The two live inputs are borrow or return requests and changes to the group size. The simulation ignores attempts to borrow at zero or return at three. The board shows whether everyone can ride.

| Principle | Decision in our program |
| --- | --- |
| Describe events as values | Each request carries `'borrow'` or `'return'`. A group change carries the new size. |
| Keep the rules pure | `updateBikes` computes a new count. `canRide` compares two numbers. Both can be tested without RxJS. |
| Remember the necessary history | `scan` carries the count forward. `startWith` makes the opening count visible immediately. |
| Derive a value from its dependencies | `combineLatest` reacts to either input. `map` applies the same rule after every change. |
| Distinguish state changes from visible changes | `distinctUntilChanged` suppresses a repeated Yes or No after the calculation. |
| Separate the calculation from effects | A board and a phone each decide how to display an answer. Neither changes the count. |
| Make ownership explicit | Both displays subscribe to the same shared result. When the last display disconnects, RxJS releases both live input connections. |

### Experiment 2 · Which changes matter?

Use the same comparison function you would use to answer the question just once. The two inputs are named `actions$` and `groupChanges$` in the [TypeScript implementation](../src/frp.ts).

```ts
const canRide = (bikes: number, riders: number) => bikes >= riders

const bikes$ = actions$.pipe(scan(updateBikes, 2), startWith(2))
const riders$ = groupChanges$.pipe(startWith(3))

const answer$ = combineLatest([bikes$, riders$]).pipe(
  map(([bikes, riders]) => canRide(bikes, riders)),
  distinctUntilChanged(),
  shareReplay({ bufferSize: 1, refCount: true })
)
```

Why write 2 twice? The seed in `scan` tells the first borrow how many bikes are available. `startWith(2)` tells the first reader the opening count even if nobody borrows a bike.

### Where does monadic composition enter?

`updateBikes` is a first-class function. We pass it to the higher-order function `scan`. The board then combines **two existing inputs**. There is no need to start a new computation for each value.

Now let travellers choose a station. A function `feedFor(station)` returns an Observable. Each selection determines **which computation comes next**, as in [Chapter 2’s dependent queries](02-linq.md#from-a-query-to-departures). In RxJS we also choose a policy. Use `switchMap(feedFor)` when the board should leave the previous station’s feed as soon as a new one is selected.

## Verification · Follow both displays

Run `npm ci` once in the book directory, then `npm run demo:frp`. Time in the station example comes from a virtual clock. A dash means no new delivery.

| Time | What happened | Bikes | Riders | Board receives | Phone receives |
| --- | --- | ---: | ---: | --- | --- |
| 0 ms | Board opens | 2 | 3 | No | — |
| 10 ms | One friend walks | 2 | 2 | Yes | — |
| 15 ms | Phone joins | 2 | 2 | — | Yes |
| 20 ms | A bike is borrowed | 1 | 2 | No | No |
| 25 ms | Board closes | 1 | 2 | — | — |
| 30 ms | A bike returns | 2 | 2 | — | Yes |
| 40 ms | Another bike returns | 3 | 2 | — | — |
| 50 ms | Phone closes | 3 | 2 | — | — |

**Why is 40 ms interesting?** The count changes to three while the answer stays Yes. Borrow one bike now and two remain. Only a second borrow changes the answer to No. A quiet display can hide a change the calculation must remember.

The first subscriber starts this session. A late subscriber gets the latest answer. When the last subscriber leaves while the sources are still live, the shared session ends. A later connection starts a fresh simulation with the opening values. A real station would need a fresh inventory snapshot or an owner that remains connected.

### Try the wrong trigger

Change `combineLatest([bikes$, riders$])` to `bikes$.pipe(withLatestFrom(riders$))`. The board misses the change at 10 ms. That version answers a different question. *When a bike count arrives, can the current group ride?* The [chapter tests](../test/frp.test.mjs) include both versions. Run them with `npm run build` and `node --test test/frp.test.mjs`.

> An event tells us what happened. State tells us what still holds. A pure function describes how the answer depends on that state.

## Experiment 3 · Where do failure and latency go?

The board now needs to look up a station’s bike count. Can the first lookup fail? Can a different station be selected while we wait? Erik Meijer’s lessons give us a vocabulary for both questions.

The [playlist](https://www.youtube.com/playlist?list=PLMhMDErmC1TdBMxd3KnRfYiBV2ELvLyxN) labels below correspond to the [companion repository’s Week 3 worksheets](https://github.com/vasnake/Principles-of-Reactive-Programming#video-lectures). The bike examples are our adaptations.

| Playlist label and worksheet | Question to ask while watching |
| --- | --- |
| 5 7 · [Monads and Effects 1](https://github.com/vasnake/Principles-of-Reactive-Programming/blob/66b432473a81342569394c331fc092b8f39505de/worksheets/src/main/scala/ws3.1Monads1.sc) | A lookup promises a count. How does its result type tell us it might fail? |
| 5 8 · [Monads and Effects 2](https://github.com/vasnake/Principles-of-Reactive-Programming/blob/66b432473a81342569394c331fc092b8f39505de/worksheets/src/main/scala/ws3.2Monads2.sc) | With `Try`, what happens to the next step if the previous one failed? |
| 5 9 · [Latency as an Effect 1](https://github.com/vasnake/Principles-of-Reactive-Programming/blob/66b432473a81342569394c331fc092b8f39505de/worksheets/src/main/scala/ws3.3Latency1.sc) | What changes when the count must travel over a network? |
| 5 10 · [Latency as an Effect 2](https://github.com/vasnake/Principles-of-Reactive-Programming/blob/66b432473a81342569394c331fc092b8f39505de/worksheets/src/main/scala/ws3.4Latency2.sc) | How can we continue when one eventual result succeeds or fails? |
| 5 11 · [Combinators on Futures 1](https://github.com/vasnake/Principles-of-Reactive-Programming/blob/66b432473a81342569394c331fc092b8f39505de/worksheets/src/main/scala/ws3.5FutureCombinators1.sc) | Should we return a replacement value or start a backup lookup? |

### Latency, Failure and Multiplicity

**Can a bike count be correct at 10 ms and the lookup still fail at 30 ms?** Bern’s board can show a cached count while the station checks the racks. Two friends might want the first count they can get. A dispatcher might need the final count after the check. The board should show every change.

Three questions separate these requirements.

- **Latency** · Can we describe what to do with a count before we have it?
- **Failure** · How will we learn that the lookup failed, and what should happen next?
- **Multiplicity** · Can the same connection deliver another count after the first?

| What we hold | Can we still be waiting? | Successful values | How failure appears |
| --- | --- | --- | --- |
| A plain count, `A` | The count is already here | One | The value alone says nothing about a failed lookup |
| Scala `Try[A]` | The attempt has finished | Zero or one | `Failure(exception)` instead of `Success(value)` |
| Scala `Future[A]` | Yes, until it completes | At most one | The Future can complete with an exception |
| JavaScript Promise, written `Promise<A>` in TypeScript | Yes, while pending | At most one | The Promise can reject with a reason |
| One RxJS `Observable<A>` subscription | Yes, even between counts | Zero to many | An `error` ends delivery, possibly after earlier values |

A Scala **Future** and a JavaScript **Promise** both let us observe a single outcome. Scala also has a `Promise[A]` that a producer can use to complete its associated Future. A Future or JavaScript Promise may stay pending. Once it has succeeded, a later failure cannot change that outcome. A second reader of the same Promise sees the same outcome.

An Observable can deliver values synchronously or over time. It may complete without a count, fail, or stay open. A count is a `next` notification. The connection can still deliver a later count or an error. Even a Promise fulfilled with a whole list delivers that list as **one** value. To measure multiplicity, count how many times the reader receives a value.

**Representing failure and recovering from it are separate decisions.** Scala’s `recoverWith`, JavaScript’s `.catch` and RxJS’s `catchError` let us choose a backup lookup. We can also let the failure reach the reader.

A useful shorthand for this comparison is **one possible result + latency + failure** for a Future or Promise. For an Observable, add **multiplicity**. This describes what a reader can receive. [When work starts](03-rx-net.md#when-does-the-work-start) is a separate question.

**Check the contracts** · [Scala Try](https://www.scala-lang.org/api/2.13.16/scala/util/Try.html) · [Scala Futures and Promises](https://docs.scala-lang.org/overviews/core/futures.html) · [JavaScript Promise](https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Global_Objects/Promise) · [RxJS 7.8.2 notifications and teardown](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Subscriber.ts#L67-L130)

#### Which count did we ask for?

Run the same Bern recording three times, once per reader. Each connection starts at 0 ms, owns its work and receives the cached count of two at 10 ms. Change only the station’s response at 30 ms. Predict each outcome before reading across.

| At 30 ms | Friends · first count | Dispatcher · final count | Board · full sequence |
| --- | --- | --- | --- |
| Bern reports one bike and completes | Fulfilled with 2 | Fulfilled with 1 | 2, then 1, then completion |
| Bern fails during the check | Fulfilled with 2 | Rejected with the refresh error | 2, then the error |

The friends’ connection closes at 10 ms. The dispatcher waits for normal completion because any count could be followed by another. If the source stays open after the cached count, the dispatcher keeps waiting. If it completes without any count, both conversions reject with `EmptyError` unless we supply a default.

```ts
const firstCount = firstValueFrom(counts$)
const finalCount = lastValueFrom(counts$)
```

Both calls subscribe immediately. Here they start independent runs of an on-demand source. If we need one physical lookup for several readers, we must also decide [who shares the connection and when it closes](03-rx-net.md#is-the-channel-still-there-when-everyone-leaves).

Run `npm run demo:frp` and compare the last two runs. The [demo](../src/frp-demo.ts) uses a virtual clock for the station. The [tests](../test/frp.test.mjs) check connection times on that clock and await the native Promises separately.

**Inspect the conversions** · [Where firstValueFrom disconnects](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/firstValueFrom.ts#L56-L75) · [Why lastValueFrom waits](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/lastValueFrom.ts#L54-L76)

### The symmetry of success and failure

Bern’s board shows **two bikes at 10 ms**. Did the lookup succeed? Suppose the station reported three bikes and we subtracted one reservation. Now suppose it timed out and we used yesterday’s cached count of two. Neither the number nor the time tells us which happened.

Hans noticed that two questions organise four operations on a Scala `Future[A]`.

1. **Which outcome calls our function?** A success or a matching failure?
2. **What does the function return?** A value or another computation?

| What our function returns | Success | Matching failure |
| --- | --- | --- |
| A value | `map` takes `A => B` | `recover` takes `PartialFunction[Throwable, B]` |
| Another computation | `flatMap` takes `A => Future[B]` | `recoverWith` takes `PartialFunction[Throwable, Future[B]]` |

Read across to see the symmetry. Read down to see why we need the second operation in each column. All four methods return a Future. The table describes **our function’s return type**. Recovery can pass an existing success straight through, so its result type must also accommodate `A` (Scala writes `B >: A`).

A partial function lets us choose which exceptions we can handle. If we match only a timeout, an invalid count still fails with its original exception. A successful `recover` turns a matched failure into a value. A `recoverWith` takes the outcome of the selected Future, which can itself fail. The success operations pass a failed Future through unchanged.

#### Four ways to get two

Give each run one reader and a separate on-demand lookup at 0 ms. At 10 ms the primary either reports three bikes or times out. Any further lookup takes 20 ms. The clock belongs to our RxJS experiment.

| Scala operation | What happened at 10 ms? | RxJS 7.8.2 choice | Reader receives |
| --- | --- | --- | --- |
| `map` | Subtract one known reservation from three | `map(availableNow)` | 2 at 10 ms |
| `flatMap` | Ask how many of the three are reserved. One is reserved. | `mergeMap(checkReservations)` | 2 at 30 ms |
| `recover` | On timeout, use the cached count | `catchError(onTimeout(() => of(2)))` | 2 at 10 ms |
| `recoverWith` | On timeout, ask the backup station | `catchError(onTimeout(readBackup))` | 2 at 30 ms |

Here the clock reveals whether we waited for another lookup. To learn whether the primary succeeded, inspect the connections. Which source answered the second question, the reservations desk or the backup station?

**Why does RxJS use one operator for both recovery rows?** `catchError` connects to a replacement sequence. `of(2)` describes one value followed by completion. The backup describes a separate lookup. Our [selector](../src/frp.ts) expresses the same restriction as Scala’s `case _: TimeoutException`.

```ts
const onTimeout = (replace: () => Observable<number>) => (error: unknown) => {
  if (error instanceof TimeoutError) return replace()
  throw error
}
```

**Where does the analogy stop?** A Future settles once. An Observable can send a count at 5 ms and time out at 10 ms. The reader keeps that first count and can receive another from the replacement. A normal empty completion never triggers `catchError`. On the success side, `map` acts on every value. We used `mergeMap` for a single report. With repeated reports, [the choice of overlap policy](04-first-principles.md#level-2--reactive-experiments) becomes visible.

Run `npm run demo:frp` and find **Bern · four ways to see two bikes**. The [tests](../test/frp.test.mjs) also change the timeout to a `TypeError`, let the backup time out and disconnect during recovery.

[Course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/future-promise-observable.md#the-symmetry-of-success-and-failure) · [Essential Statements 247–249](https://github.com/hansschenker/rxjs-cse-glossary/blob/main/ESSENTIAL-STATEMENTS.md#the-symmetry-of-success-and-failure) · [Scala Future signatures](https://www.scala-lang.org/api/2.13.16/scala/concurrent/Future.html) · [RxJS map](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/map.ts#L47-L61) · [mergeMap](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeMap.ts#L81-L94) · [catchError](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/catchError.ts#L105-L139)

### Which error should the reader see?

At 10 ms Bern reports **Station offline**. At 30 ms the backup reports **Backup unavailable**. Both recovery plans tried the same two lookups. Which explanation should reach the traveller?

| Primary | Backup | `recoverWith` choosing the backup | `fallbackTo` |
| --- | --- | --- | --- |
| Succeeds | Either outcome | Primary value | Primary value |
| Fails | Succeeds | Backup value | Backup value |
| Fails | Fails | Backup error | **Primary error** |

The last row explains the extra recovery step in Hans’s derivation. Read this as a teaching definition inside a Future with an execution context in scope.

```scala
def fallbackTo(that: => Future[T]): Future[T] =
  this.recoverWith {
    case _ => that.recoverWith {
      case _ => this
    }
  }
```

The outer handler selects the backup. The inner handler selects the **original Future** if the backup fails. That Future has already failed, so returning `this` gives us the same exception without repeating the primary operation. The definition assumes evaluating `that` produces a Future.

**When does the backup start?** In the sketch, `=> Future[T]` is [by name](https://docs.scala-lang.org/tour/by-name-parameters.html). Passing `readBackup()` delays the call until the outer handler needs it. Passing an already started Future cannot delay its work. [Scala 2.13.16](https://www.scala-lang.org/api/2.13.16/scala/concurrent/Future.html) declares `fallbackTo[U >: T](that: Future[U])` by value. A backup may already have answered at 5 ms. The primary still gets priority, even if it takes longer.

#### Carry the original error through RxJS

For lookups that deliver one value and complete or fail before delivering any value, the following [local helper](../src/frp.ts) implements the on-demand version. Each subscription owns its lookups.

```ts
export const fallbackTo = <T>(primary$: Observable<T>, readBackup: () => Observable<T>) =>
  primary$.pipe(
    catchError(first => defer(readBackup).pipe(
      catchError(() => throwError(() => first))
    ))
  )
```

**Why save the error?** Returning the `caught` Observable from a recovery handler reconnects to its source. With an on-demand lookup that can repeat the request. Here the closure remembers the primary error while the backup runs. If the backup fails, `throwError` delivers the saved error object. The [double-failure test](../test/frp.test.mjs) checks its identity, the 30 ms delivery time and exactly one connection to each source.

The helper has a wider input type than the one-answer scenario. Earlier values remain delivered, and a backup that completes empty supplies neither an error nor a value. In the [course exercise](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/future-promise-observable.md#which-error-should-the-reader-see), change which lookup fails and check both the answer and the connections.

**Sources** · [Scala Futures and Promises](https://docs.scala-lang.org/overviews/core/futures.html) · [RxJS 7.8.2 defer](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/defer.ts) · [throwError](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/throwError.ts)

### What exactly do we retry?

A station lookup fails. If we ask the same completed Future for its result three times, how many requests did we send? **One.** To try again, we need a way to start the work again.

The [recursive worksheet](https://github.com/vasnake/Principles-of-Reactive-Programming/blob/master/worksheets/src/main/scala/ws3.7FutureCompose1.sc) counts the first attempt towards the budget. The [next worksheet](https://github.com/vasnake/Principles-of-Reactive-Programming/blob/master/worksheets/src/main/scala/ws3.8FutureCompose2.sc) replaces explicit recursion with folds. Think of a fold here as building a chain of opportunities to recover. After a success the remaining handlers have nothing to do.

Two choices matter independently. **When may the next attempt start? Which error survives if they all fail?** Try three lookups that fail with distinct errors E1, E2 and E3.

| Approach | When another lookup starts | Error delivered |
| --- | --- | --- |
| Recursive or right fold with the worksheet’s by-name fallback | After the preceding failure | E1 |
| Left fold with `recoverWith` alone | After the preceding failure | E3 |
| Left fold below | After the preceding failure | E1 |
| RxJS `defer(readStation).pipe(retry(2))` | After the preceding error | E3 |

Here is an adaptation for Scala 2.13.16. Put the method in an object with these imports in scope.

```scala
import scala.concurrent.{ExecutionContext, Future}
import scala.util.Try

def retry[T](noTimes: Int)(block: => Future[T])
            (implicit ec: ExecutionContext): Future[T] = {
  if (noTimes <= 0) Future.failed(new Exception("Sorry"))
  else {
    val first = Future.fromTry(Try(block)).flatten
    val result = (1 until noTimes).foldLeft(first) { (previous, _) =>
      previous.recoverWith { case _ => block }
    }
    result.recoverWith { case _ => first }
  }
}
```

`Try(block)` also handles a nonfatal exception thrown before the first Future is returned. The fold starts with the first attempt, so `1 until noTimes` adds only the remaining opportunities. The last line returns the first failed Future if every attempt failed. It starts no extra work. A nonpositive budget starts nothing.

Call `retry(3) { readStation() }` with a method that starts a new lookup. A [by-name parameter](https://docs.scala-lang.org/tour/by-name-parameters.html) reevaluates the expression each time. If the expression names an existing Future, each evaluation still gives you that same Future. Also remember that Scala’s built-in `fallbackTo` takes its argument by value. Passing a recursive call directly to it can start all three requests before any recovery decision.

For a single-answer lookup, RxJS [`retry(2)`](https://rxjs.dev/api/index/function/retry) allows two **additional** subscriptions. [`defer`](https://rxjs.dev/api/index/function/defer) calls the factory for each one. Neither solution adds a delay or a timeout. An attempt that stays pending consumes no further attempts.

### What if the first lookup fails?

Now change stations during recovery. Use a single answer per lookup and let **any** primary error select a backup. If the backup fails, pass its error to the reader.

**Predict the winner.** Select Bern at 0 ms. Its primary lookup fails at 10 ms. The backup takes 20 ms. If we stay with Bern, the result arrives at 30 ms. Now select Basel at 15 ms. Its primary takes 5 ms. Which results should appear?

```ts
const count$ = stations$.pipe(
  switchMap(station => defer(() => primary(station)).pipe(
    catchError(() => backup(station)),
    map(bikes => ({ station, bikes }))
  ))
)
```

The chosen policy is **only the latest station**. The backup belongs to Bern’s Branch. Switching to Basel at 15 ms closes that whole Branch. In the [virtual-time test](../test/frp.test.mjs) only Basel appears, with three bikes at 20 ms. Both lookups are on demand, without sharing. Closing a real request also depends on the adapter’s teardown. If both lookups fail for the selected station, the error ends this example.

**Read further** · [Scala Futures and Promises](https://docs.scala-lang.org/overviews/core/futures.html) · [RxJS catchError](https://rxjs.dev/api/operators/catchError) · [Chapter 4 on cancellation](04-first-principles.md#what-did-we-actually-cancel)

### What does sequential mean?

Hans proposed a definition while studying effects and latency.

> Sequential composition of actions that take time and can fail.

Try it on the bike board. A station can send a cached count while it checks for an update. **If the board already shows a count, is the station finished?**

Choose Bern at 0 ms. Bern reports two bikes at 10 ms. Choose Basel at 15 ms. Basel will report three bikes five milliseconds after its lookup starts. Use one reader, on-demand lookups and no sharing. This time we queue station choices with `concatMap`.

At 10 ms, `map` can already format Bern’s count for the board. At 15 ms, `concatMap` still has to decide what to do with Basel. Keep the first 15 ms identical and change only what happens to Bern.

| What happens at 30 ms? | When does Basel start? | What does the reader receive after Bern’s count? |
| --- | --- | --- |
| Bern completes | 30 ms | Basel’s three bikes at 35 ms |
| Bern fails without recovery | Never | An error at 30 ms |
| Bern stays open indefinitely | Never while Bern stays open | Nothing further if Bern stays silent |

Now let the reader leave at 25 ms. The connection to Bern closes and Basel never starts. The reader receives no completion.

**Where does the policy enter?** So far we have seen two kinds of multiplicity. One station can report several counts. The traveller can also choose several stations. Formatting every count needs only `map`. A station choice can start another computation. What if a second choice arrives while the first lookup is active?

Let the reader stay connected. Keep Bern’s cached count at 10 ms and normal completion at 30 ms. End the input at 16 ms, just after Basel is selected. Compare the [four runs](../test/frp.test.mjs).

| Policy at 15 ms | Bern’s connection closes | Basel starts | Board receives after the cached count | Result completes |
| --- | ---: | ---: | --- | ---: |
| Queue · `concatMap` | 30 ms | 30 ms | 3 at 35 ms | 35 ms |
| Allow overlap · `mergeMap` | 30 ms | 15 ms | 3 at 20 ms | 30 ms |
| Only latest · `switchMap` | 15 ms | 15 ms | 3 at 20 ms | 20 ms |
| Ignore while busy · `exhaustMap` | 30 ms | Never | No further count | 30 ms |

**Can you tell merge from switch by watching the numbers?** Both display two bikes at 10 ms and three at 20 ms. Check Bern’s connection at 25 ms. `mergeMap` still listens to Bern. `switchMap` closed that connection at 15 ms. Switching cannot take back the count already displayed.

> A value can start the next step in a calculation. Normal completion lets `concatMap` start the next waiting Branch.

We can compose independent Futures or Promises concurrently too. The recurring decision here comes from a sequence of new choices, each of which can start a Branch while earlier work is still active.

**Practise** · [Course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/future-promise-observable.md#latency-failure-and-multiplicity) · [Three Essential Statements](https://github.com/hansschenker/rxjs-cse-glossary/blob/main/ESSENTIAL-STATEMENTS.md#latency-failure-and-multiplicity)

**Check the rule** · [RxJS 7.8.2 sets concurrency to one](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/concatMap.ts#L78-L83) · [Where a value is forwarded and the queue advances](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeInternals.ts#L71-L121) · [Compare all four policies](04-first-principles.md#level-2--reactive-experiments)

### Continue with the worksheets

| Worksheet | What to look for |
| --- | --- |
| [Monads](https://github.com/vasnake/Principles-of-Reactive-Programming/blob/66b432473a81342569394c331fc092b8f39505de/worksheets/src/main/scala/ws06Monads.sc#L5-L32) | Derive `map` from unit and bind, then compare [our RxJS derivation](03-rx-net.md#three-ideas-behind-an-rxjs-query). |
| [From Iterables to Observables](https://github.com/vasnake/Principles-of-Reactive-Programming/blob/66b432473a81342569394c331fc092b8f39505de/worksheets/src/main/scala/ws4.2Iterables2Observables.sc) | Who decides when the next value arrives? |
| [Rx operators](https://github.com/vasnake/Principles-of-Reactive-Programming/blob/66b432473a81342569394c331fc092b8f39505de/worksheets/src/main/scala/ws4.5RXOperators.sc) | What changes when one input starts another sequence? |
| [Subscriptions](https://github.com/vasnake/Principles-of-Reactive-Programming/blob/66b432473a81342569394c331fc092b8f39505de/worksheets/src/main/scala/ws4.6Subscriptions.sc) | At 25 ms, who still needs the bike count? |

**Further reading** · [EPFL lecture description](https://graphsearch.epfl.ch/en/lecture/0_egv9r9v5) · [CF-21, Values, Events and Behaviors](https://github.com/hansschenker/rxjs-cf/blob/main/docs/CF-21.md#values-events-and-behaviors) · [CF-22, the engine and its world](https://github.com/hansschenker/rxjs-cf/blob/main/docs/CF-22.md) · [RxJS combineLatest](https://rxjs.dev/api/index/function/combineLatest) · [withLatestFrom](https://rxjs.dev/api/operators/withLatestFrom) · [shareReplay in 7.8.2](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/shareReplay.ts)
