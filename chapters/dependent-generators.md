# Dependent Generators and Higher-Order Observables

[Book](../README.md) · [Chapter 2](02-linq.md#what-does-a-generator-have-to-do-with-bind) · [TypeScript](../src/dependent-generators.ts) · [Tests](../test/dependent-generators.test.mjs) · [Course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/dependent-generators.md#worksheet)

*Companion to Chapter 2 · RxJS 7.8.2 · Hans Schenker, author and teaching direction · ChatGPT (OpenAI), AI co-author*

## Where did (2,1) go?

Choose a start day and an end day for a trip. There are three days to choose from. A day trip is fine. Coming home before you leave is impossible.

If you start on day 2, which return tickets would you even look for? Only days 2 and 3. That small decision explains the second generator in Hans’s Haskell example.

```haskell
pairs = [(x,y) | x <- [1..3], y <- [x..3]]
```

Read the part after the vertical bar first. The first generator introduces `x`. The second generator can now use `x` to choose the **lower bound** for `y`. The expression before the bar keeps both values.

| Start `x` | Possible returns `[x..3]` | Pairs in this row |
| ---: | --- | --- |
| 1 | `[1,2,3]` | `(1,1) (1,2) (1,3)` |
| 2 | `[2,3]` | `(2,2) (2,3)` |
| 3 | `[3]` | `(3,3)` |

Read across each row before going down to the next. The list is `[(1,1),(1,2),(1,3),(2,2),(2,3),(3,3)]`. Every pair satisfies `1 ≤ x ≤ y ≤ 3`. We can check the count before writing any RxJS. Three choices, then two, then one give six. With `n` days the same reasoning gives `n(n+1)/2`.

### Could a filter give the same answer?

```haskell
allTrips = [(x,y) | x <- [1..3], y <- [1..3]]
guarded  = [(x,y) | x <- [1..3], y <- [1..3], y >= x]
bounded  = [(x,y) | x <- [1..3], y <- [x..3]]
```

| Rule | Where does `x` affect the choice of return day? | Candidate combinations | Results |
| --- | --- | ---: | ---: |
| Independent ranges | Nowhere | 9 | 9 |
| Independent ranges with a guard | In the test after choosing `y` | 9 | 6 |
| Dependent range | In the source of `y` itself | 6 | 6 |

The last two answers agree. To distinguish the rules, ask **whether day 1 was ever a candidate for a day 2 departure**. These counts describe the choices in the expressions. They make no claim about how a Haskell compiler allocates lists.

## From a row to a Branch

Give one row a name. Haskell’s list `concatMap` visits each start day and concatenates the rows in order.

```haskell
row x = map (\y -> (x,y)) [x..3]
trips = concatMap row [1..3]
```

This is the list version of [bind in Chapter 2](02-linq.md#what-does-a-generator-have-to-do-with-bind). The key is a function that receives an earlier value and describes what can follow. In RxJS we call each inner Observable a **Branch**.

| Reading the Haskell expression | Reading the RxJS description | What changes? |
| --- | --- | --- |
| `[1..3]` | `range(1, 3)` | Supplies the start days |
| `[x..3]` | `range(x, 4 - x)` | Chooses a different return range for each start |
| `(x,y)` | `[x, y] as const` | Keeps the start with every reply |
| `map row [1..3]` | `range(1, 3).pipe(map(generatePairs))` | Produces three row descriptions in RxJS |
| `concatMap row [1..3]` | `range(1, 3).pipe(concatMap(generatePairs))` | Delivers pairs in row order here |

RxJS `range(start, count)` takes a **count**. There are `3 - x + 1` integers from `x` through 3 inclusive. At `x = 3` the count is one.

A higher-order Observable tells us **what flows**. It can carry three copies of the very same return-day source. Even the signature `(x: number) => Observable<number>` permits a function that ignores `x`. To find the dependency, look for the use of `x` in the choice of source. Merely keeping `x` as a label on every result also works with independent ranges.

Here *generator* means a clause that supplies choices in a comprehension. [JavaScript async generators](03-rx-net.md) have a separate protocol in which a reader can request the next item.

## The RxJS experiment

Predict how many values a reader receives at each of three points. Then run this complete synchronous example.

```ts
import { concatAll, concatMap, map, range, toArray, type Observable } from 'rxjs'

type Pair = readonly [number, number]

const generatePairs = (x: number): Observable<Pair> =>
  range(x, 4 - x).pipe(map(y => [x, y] as const))

const branches$: Observable<Observable<Pair>> = range(1, 3).pipe(map(generatePairs))
const pairs$ = branches$.pipe(concatAll())
const orderedPairs$ = range(1, 3).pipe(concatMap(generatePairs))

pairs$.pipe(toArray()).subscribe(row => console.log(row))
orderedPairs$.pipe(toArray()).subscribe(row => console.log(row))
```

1. A reader of `branches$` receives **three Observables**. Receiving a description alone leaves the inner range idle.
2. A reader of `pairs$` receives **six pairs**. `concatAll` connects to each Branch in turn. The inner `map` remembers that Branch’s `x`.
3. A reader after `toArray()` receives **one array** on normal completion. We use it to print a finite run. A reader can already process individual pairs before that collection step.

These sources are on demand and unshared. Each subscription starts its own run. Here every row finishes synchronously before the next start day arrives. Try `mergeMap`, `switchMap` or `exhaustMap` in place of `concatMap`. All four yield the same six pairs in the same order. This example alone cannot tell us which policy we used.

## Give each row a clock

Keep the return-day rule. Deliver start days 1, 2 and 3 at **0, 15 and 32 ms**. The outer source completes at **33 ms**. Each connected row releases its first pair after 10 ms and one more every 10 ms until it finishes. The [demo](../src/dependent-generators-demo.ts) uses a fresh virtual clock per run. In [the implementation](../src/dependent-generators.ts), `zipWith(interval(10, clock))` matches each pair with a private tick.

**Pause at 15 ms.** The reader has already seen `(1,1)`. Row 1 still has two pairs to give. What should happen to day 2?

| Policy | Decision at 15 ms | Deliveries in order, with time in ms | Complete |
| --- | --- | --- | ---: |
| `concatMap` | Queue 2 until row 1 completes | `(1,1)@10 (1,2)@20 (1,3)@30 (2,2)@40 (2,3)@50 (3,3)@60` | 60 ms |
| `mergeMap` | Start row 2 alongside row 1 | `(1,1)@10 (1,2)@20 (2,2)@25 (1,3)@30 (2,3)@35 (3,3)@42` | 42 ms |
| `switchMap` | Close row 1 and start row 2 | `(1,1)@10 (2,2)@25 (3,3)@42` | 42 ms |
| `exhaustMap` | Ignore 2 while row 1 is active | `(1,1)@10 (1,2)@20 (1,3)@30 (3,3)@42` | 42 ms |

Look for **(2,2)**. It arrives at 40 ms in the queue, at 25 ms in two other runs and never in the fourth. To distinguish those two 25 ms runs, look for **(1,3)** at 30 ms. Only the overlapping run still has row 1 connected.

Switching cannot retract a pair already delivered. Ignoring an input leaves nothing waiting to start later. With `exhaustMap`, row 1 finishes at 30 ms and the **next arrival**, day 3 at 32 ms, gets a turn. In every run the outer source has finished before the last pair arrives.

## What is waiting in the queue?

Both ordered versions deliver the same pairs here. At **18 ms**, let the only reader leave. Has the program already called the projection for day 2?

| Ordered expression | What happened at 15 ms? | Which rows connected before the reader left? |
| --- | --- | --- |
| `map(pacedPairs), concatAll()` | `map` built the description for row 2 and `concatAll` queued it | Only row 1 |
| `concatMap(pacedPairs)` | `concatMap` queued the number 2 and postponed the call | Only row 1 |

Both readers saw `(1,1)` at 10 ms. Leaving closes row 1 and its clock, discards the queue and sends no completion to the departing reader. A projection that performs work immediately could make this difference visible outside the stream. Keep the work tied to the Branch connection when its lifetime matters.

One more prediction. Replace row 2 with `EMPTY`, then with `NEVER`. The first completes without a value, so `concatMap` proceeds to row 3. The second stays open and silent. Row 3 waits for as long as that connection remains open.

**Dependency chooses which returns are possible. Policy decides which rows get a turn and which replies reach the reader.** The same questions apply to the station display in [Chapter 2](02-linq.md#what-does-a-reactive-comprehension-look-like) and the naming exercise in [Composable Behaviors](composable-behaviors.md#what-makes-a-name-predictable).

## Verification and sources

Use Node.js 22 or later from the book root.

```bash
npm ci
npm run demo:generators
npm test
```

[Seven checks](../test/dependent-generators.test.mjs) cover the independent square, row descriptions, fresh subscriptions, four timed histories, projection timing, early departure and a silent row. [Try the course predictions](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/dependent-generators.md#worksheet) before reading the assertions.

- The [Haskell 2010 Report, section 3.11](https://www.haskell.org/onlinereport/haskell2010/haskellch3.html) specifies the generator and guard translations. Hans supplied the pair of ranges. The trip, the tickets and the virtual times are teaching choices.
- RxJS 7.8.2 implements [range](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/range.ts), [concatMap](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/concatMap.ts) and [the queue before projection](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeInternals.ts#L52-L121). Compare [switchMap](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/switchMap.ts) and [exhaustMap](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/exhaustMap.ts) when a new input arrives.
- We use *dependent generator* as a way to read these RxJS workflows. The four policies make different promises about delivery. For finite, on-demand rows that finish normally, `concatMap` preserves list order even when their durations differ.

## Essential Statements

> **A dependent generator is a computation whose description is derived from a value produced by an earlier computation.**

> **Higher-order Observables provide the structure for dependent reactive computations. Flattening operators determine their execution policy.**

> **Haskell List Comprehensions compose dependent generators over sequences. RxJS extends this idea with explicit control over time, concurrency and cancellation.**

[Read the three statements in the glossary](https://github.com/hansschenker/rxjs-cse-glossary/blob/main/ESSENTIAL-STATEMENTS.md#dependent-generators-and-higher-order-observables)
