# Curried RxJS OperatorFunctions

[Book](../README.md) · [Chapter 6](../journey.md#6--functions-operators-and-composition) · [TypeScript](../src/curried-operator-functions.ts) · [Demo](../src/curried-operator-functions-demo.ts) · [Tests](../test/curried-operator-functions.test.mjs) · [Course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/curried-operator-functions.md#worksheet)

*Companion to Chapter 6 · RxJS 7.8.2 · Hans Schenker, author and teaching direction · ChatGPT (OpenAI), AI co-author*

## Intuition · What can we decide today?

Two accounts will receive the same three deposits. The first opens at 0. The opening balance of the second arrives tomorrow. We know how to post a deposit today. Can we give that decision a name and leave the opening balance open?

| Deposit | First account | Second account, once we learn it opens at 10 |
| ---: | ---: | ---: |
| 1 | 1 | 11 |
| 2 | 3 | 13 |
| 3 | 6 | 16 |

The two accounts share a rule. They each need their own balance. This is a good place to ask exactly what a reusable function can share.

Erik Meijer's [FP101x lesson on function types and currying](https://github.com/hansschenker/functional-programming-101-erik-meijer/blob/30c11de883c01ab0b05c54587859a0e56e391485/lessons/006/README.md) gives us the starting point. In Haskell, read the arrow from the right.

```haskell
add :: Int -> Int -> Int
add balance amount = balance + amount

postToTen :: Int -> Int
postToTen = add 10
```

`add 10` can wait for an amount. It always adds that amount to 10. Posting three successive deposits requires something more. After the first deposit, the next calculation must start at 11. RxJS `scan` remembers that new balance for the next arrival.

## Specification · Which function is unary?

[RxJS defines `OperatorFunction<T, R>`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/types.ts#L26-L40) as a `UnaryFunction<Observable<T>, Observable<R>>`. Its one input is the source. A factory such as `scan` can still take several settings together before returning that operator.

For the two accounts, write the types in full once.

```ts
import type { Observable, OperatorFunction } from 'rxjs'

type Update = (balance: number, amount: number) => number
type Totals = OperatorFunction<number, number>
type InOneCall = (update: Update, seed: number) => Totals
type InStages = (update: Update) => (seed: number) => Totals
type Expanded = (update: Update) => (seed: number) =>
  (source: Observable<number>) => Observable<number>
```

**Currying** gives us the successive one-input functions in `InStages`. **Partial application** is what we do when we supply the update now and keep the resulting function for tomorrow. **Composition** happens when we put ready operators together in `pipe`.

The [local experiment](../src/curried-operator-functions.ts) calls the staged version `stagedScan` so that we can use both versions on the same page.

```ts
import { of } from 'rxjs'
import { scan, stagedScan, sum } from './curried-operator-functions.js'

const deposits$ = of(1, 2, 3)
const totalsFrom = stagedScan(sum)
const fromTen = totalsFrom(10)

const first$  = deposits$.pipe(totalsFrom(0))
const second$ = deposits$.pipe(fromTen)
const same$   = deposits$.pipe(scan(sum, 10))
```

Which names could go inside `pipe`? `fromTen` can. `totalsFrom` still expects a number. TypeScript can catch a missing decision before any deposit arrives.

The expressions above construct three descriptions. Subscribing to `second$` twice runs this cold source twice. Both observations begin at 11. There is no balance of 16 left over for a new reader. A mutable object captured by an update could leak state across readers, which is one reason we use a pure update and an immutable seed here.

## One pair of parentheses

For application code, keep `deposits$.pipe(scan(sum, 10))`. The developer knows both settings. The adapter can do the staging internally. When different parts of an application choose the rule and the opening balance, `const totalsFrom = stagedScan(sum)` gives the intermediate decision a useful name.

There is one ambiguity. Native `scan(sum)` is already a complete, unseeded operator. Our default `stagedScan(sum)` still expects the seed. How can the next call tell whether an Observable is a source or a seed? Both are possible. Choose the number of settings before applying any of them.

| One call | Strict configuration | What happens at the first arrival |
| --- | --- | --- |
| `scan(sum, 10)` | `stagedScan(sum)(10)` | Call `sum(10, 1)` and emit 11 |
| `scan(sum, 0)` | `stagedScan(sum)(0)` | Call `sum(0, 1)` and emit 1 |
| `scan(sum)` | `stagedScan.at(1)(sum)` | Store and emit 1 directly |

The last two rows produce identical totals for addition. The seeded run calls the update three times, at indices 0, 1 and 2. The unseeded run calls it twice, at indices 1 and 2. Replace addition with subtraction to make the difference visible. From zero we get −1, −3, −6. Without a seed we get 1, −1, −4.

Even `undefined` can be a supplied seed. For `(state = 10, amount) => state + amount` and deposits 1, 2, an explicit `undefined` gives 11, 13. Omitting the seed gives 1, 3. This is why [RxJS tests the number of supplied arguments](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/scan.ts#L88-L95).

### Three folds at different times

The [previous chapter](fold-composition.md) built a function with a fold. Here we can distinguish three moments at which a sequence of steps has a result.

| When | Starting point | Step | Result |
| --- | --- | --- | --- |
| Configure the factory | Path chosen by argument count | `stage(setting)` | Operator ready for the source |
| Build the pipeline | Source Observable | `operator(previous$)` | Description ready for a reader |
| Observe deposits | Opening balance | `sum(balance, amount)` | Next running balance |

The general [one-call adapter](https://github.com/hansschenker/rxjs-curried/blob/a106b7bcb11001e5edb0f7a86884633463b41539/src/stages.ts) folds over a short array of settings. RxJS [applies the operators from left to right](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/util/pipe.ts#L83-L96). Only the last row processes deposits over time. Additional configuration closures cost some setup work. They add no extra processing step to each arrival.

## Experiment · Whose two values?

Keep the same two readers and change the question. Each wants to see the first two messages. Does that mean two **for each reader** or two **for the whole connection**?

A subscribes at 0 ms and B at 2 ms. A cold source sends `a`, `b` and `c` at 1, 3 and 5 ms and would complete at 7 ms. Both readers use the same output Observable in a run. `share()` provides one connection with no replay. Each run starts fresh.

```ts
const eachReader$ = source$.pipe(share(), take(2))
const wholeFeed$  = source$.pipe(take(2), share())
```

| Pipeline | A receives | B receives | Active upstream connection |
| --- | --- | --- | --- |
| `share(), take(2)` | a at 1, b at 3 | b at 3, c at 5 | 0 to 5 ms |
| `take(2), share()` | a at 1, b at 3 | b at 3 | 0 to 3 ms |

In the first run A finishes at 3 ms. B has only seen one value. Its subscription keeps the source alive until 5 ms. If B cancels at 4 ms, the last reader has gone. The source closes then, and B receives no completion notification.

In the second run there is one counter upstream of `share`. It reaches two at 3 ms. Both readers receive completion together. A's values alone would hide the difference. B's values and the upstream lifetime reveal it.

With strict configuration, `share` takes the source directly and `take(2)` has the usual spelling. The two traces stay the same. The position of the counter determines who owns it.

## Verification

From the book root with Node.js 22 or later, run the experiment and the tests.

```bash
npm ci
npm run demo:curried
npm test
```

The [tests](../test/curried-operator-functions.test.mjs) compare both configurations with native RxJS over all 121 lists of length zero through four drawn from `−1, 0, 2`, using addition and subtraction. They also check the update indices, explicit `undefined`, source errors, early departure, two readers and upstream cancellation. The [course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/curried-operator-functions.md#worksheet) lets you predict the observations before you run the clock.

[Continue with Configuration Composition and Operator Composition](configuration-composition.md). Can we choose a replay buffer size and a lifetime policy independently? What happens if we put each decision in a separate operator?

## Sources and interpretation

The [project analysis](https://github.com/hansschenker/rxjs-curried/blob/a106b7bcb11001e5edb0f7a86884633463b41539/docs/analysis.md) and [original experiment](https://github.com/hansschenker/rxjs-curried/blob/a106b7bcb11001e5edb0f7a86884633463b41539/examples/lesson.mjs) cover both interfaces. The [inventory](https://github.com/hansschenker/rxjs-curried/blob/a106b7bcb11001e5edb0f7a86884633463b41539/docs/operators.md) includes 114 public pipeable names, including aliases and deprecated names. Of these, 41 have current multi-argument forms in RxJS 7.8.2. Deprecated pipeable `partition` returns two Observables, so it cannot have the ordinary `OperatorFunction` output type.

The staged API and its `.at(n)` selector are our design. The book reproduces the relevant cases with small typed adapters over RxJS 7.8.2. It needs no unpublished package. Use the ordinary API when all settings are available. A staged API earns its extra syntax when an intermediate decision is worth keeping, testing or giving to another part of the application. For an operator builder, the useful question after each step is “Which input is still missing?”

## Essential Statements

> **A factory chooses the settings. An operator transforms a source. A subscription starts observing the result.**

> **Currying makes a partially configured operator reusable. One JavaScript call can supply all its settings at once.**

> **Reusing a function shares a decision. Sharing a stream shares an execution.**

[Read the three statements in the glossary](https://github.com/hansschenker/rxjs-cse-glossary/blob/main/ESSENTIAL-STATEMENTS.md#curried-rxjs-operatorfunctions)
