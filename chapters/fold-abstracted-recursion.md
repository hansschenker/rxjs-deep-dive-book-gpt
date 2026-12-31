# Fold — Abstracted Recursion

[Book](../README.md) · [Chapter 5](../journey.md#5--from-folds-to-rxjs) · [Experiment](../src/fold-abstracted-recursion-demo.ts) · [Tests](../test/fold-abstracted-recursion.test.mjs) · [Course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/fold-abstracted-recursion.md#worksheet)

*Companion to Chapter 5 · RxJS 7.8.2 · Hans Schenker, author and teaching direction · ChatGPT (OpenAI), AI co-author*

## Intuition · When is 15 final?

At a charity run, five runners report laps of 1, 2, 3, 4 and 5 km. A display beside the track shows 1, 3, 6, 10 and 15. The sponsor wants one receipt for the team's total distance when the event closes.

The fifth runner has arrived. The display reads **15 km**. Can we print the receipt?

A sixth runner might still arrive. **The fifth report tells us how far the team has run. Closing the event tells us that the total is final.** We can use one addition rule for both jobs if we separate the calculation from the decision to publish it.

## Find the recursion inside the calculation

Imagine we already have the list of lap lengths. To calculate its total, add the first distance to the total of the remaining distances. To count laps, add one to the count of the remaining distances. With no laps, both answers are zero.

```haskell
distanceR :: [Integer] -> Integer
distanceR []     = 0
distanceR (x:xs) = x + distanceR xs

lapsR :: [a] -> Integer
lapsR []     = 0
lapsR (_:xs) = 1 + lapsR xs
```

Cover the function names. Both definitions split a list into the empty case and the head-and-tail case. Both ask the same function for the answer on the tail. There are just two decisions to pass in.

1. What answer should the empty list give?
2. Given one element and the answer for the tail, how do we form the answer for the whole list?

Name those decisions `base` and `step`. The recursive call now has a permanent home in a higher-order function.

```haskell
foldR :: (a -> b -> b) -> b -> [a] -> b
foldR _    base []     = base
foldR step base (x:xs) = step x (foldR step base xs)
```

This is the list pattern behind Haskell's `foldr`. The step receives an element of type `a` and the folded tail of type `b`. It returns another `b`. A fold abstracts this specific pattern of structural recursion. The two equations alone do not describe every recursive algorithm.

### Replace the list constructors

Write `[1,2,3]` as `1 : (2 : (3 : []))`. The constructor `(:)` attaches a head to a tail. Replace every `(:)` by the step and the final `[]` by the base. For a sum we get `1 + (2 + (3 + 0))`. For a count we get `1 + (1 + (1 + 0))`. For the original list we put the constructors straight back.

| Desired answer | Base | Step | Definition |
| --- | --- | --- | --- |
| Same list | `[]` | `(:)` | `foldr (:) []` |
| Total distance | `0` | `(+)` | `foldr (+) 0` |
| Number of laps | `0` | Ignore the lap and add one | `foldr (\_ n -> 1 + n) 0` |
| Product | `1` | `(*)` | `foldr (*) 1` |
| All flags true | `True` | `(&&)` | `foldr (&&) True` |
| Concatenated lists | `[]` | `(++)` | `foldr (++) []` |

Once we allow **the answer itself to be a list**, we can derive transformation and selection. To map, attach the transformed head. To filter, decide whether to attach it or return the existing answer for the tail.

```haskell
mapR :: (a -> b) -> [a] -> [b]
mapR f = foldr (\x rest -> f x : rest) []

filterR :: (a -> Bool) -> [a] -> [a]
filterR keep = foldr (\x rest -> if keep x then x : rest else rest) []

-- mapR (*1000) (filterR odd [1,2,3,4,5]) == [1000,3000,5000]
```

This derivation concerns Haskell lists. Collecting a live Observable into one list before transforming it would remove the running display and require completion. In RxJS we can apply `filter` and `map` directly to each arrival.

## Specification · Which side holds the answer?

A right fold gives the step the answer for the **remaining tail**. A left fold gives it the state for the **prefix already seen**. Addition hides this difference. Subtraction makes it visible.

| Haskell expression | Grouping | Result |
| --- | --- | --- |
| `foldr (-) 0 [1,2,3]` | `1 - (2 - (3 - 0))` | 2 |
| `foldl (-) 0 [1,2,3]` | `((0 - 1) - 2) - 3` | −6 |

Grouping describes the expression. Haskell can leave the tail unevaluated when the step has enough information already. For instance, `foldr (&&) True (False : repeat True)` can return `False` immediately.

Our display knows the distance so far when a new lap arrives. That is the left-fold pattern. Starting with `s₀ = seed`, each arrival `xᵢ` gives `sᵢ = step(sᵢ₋₁, xᵢ)`. No future lap is needed. Ashwin Narayan makes this transition from a final answer to successive answers concrete with a moving average. The same reasoning gives us the running distance.

| For the five laps | Values visible to the reader |
| --- | --- |
| Haskell `foldl (+) 0` | `15` |
| Haskell `scanl (+) 0` | `[0,1,3,6,10,15]` |
| RxJS `reduce(add, 0)` | `15` when the source completes successfully |
| RxJS `scan(add, 0)` | `1, 3, 6, 10, 15` as the laps arrive |
| RxJS `scan(add, 0), startWith(0)` | `0` at connection, then `1, 3, 6, 10, 15` |

The seed initializes the calculation. Showing it is a separate choice. An empty event makes that distinction easy to check.

## Experiment · Two readers and one update rule

Start with the original five values. Each subscription below starts a separate synchronous run of `of`. The second reader sees every lap even though the first run has already finished.

```ts
import { of, reduce, scan } from 'rxjs'

const values$ = of(1, 2, 3, 4, 5)
const add = (state: number, value: number) => state + value

const finalState$ = values$.pipe(reduce(add, 0))
const successiveStates$ = values$.pipe(scan(add, 0))

finalState$.subscribe(console.log)      // 15
successiveStates$.subscribe(console.log) // 1, 3, 6, 10, 15
```

Now [put the reports on a virtual clock](../src/fold-abstracted-recursion-demo.ts). Each reader connects at 0 ms to a cold source. The test scheduler supplies the timing. Each row shows what the readers receive at that instant. A dash means no notification.

| Time | Report | State after the event | Display · `scan` | Receipt · `reduce` |
| --- | --- | --- | --- | --- |
| 0 ms | Subscribe | 0 | — | — |
| 1 ms | 1 km | 1 | 1 | — |
| 3 ms | 2 km | 3 | 3 | — |
| 5 ms | 3 km | 6 | 6 | — |
| 7 ms | 4 km | 10 | 10 | — |
| 9 ms | 5 km | 15 | 15 | — |
| 11 ms | Close | 15 | Complete | 15, then complete |

**Implementation check.** In RxJS 7.8.2, [`scan`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/scan.ts) and [`reduce`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/reduce.ts) both delegate to [`scanInternals`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/scanInternals.ts). The helper updates the state on arrivals. Its emission switches select whether to send that state on each update or just before completion. Each subscription in this experiment has its own state.

**Our interpretation.** In the vocabulary of *Behavior = Strategy + Policy + Parameterization*, the strategy is left accumulation, the policy chooses when to publish, and the parameters are `add` and `0`. We can change any one of those decisions and design a test for it.

### A counterexample and a useful repair

Does “the final state is the last running state” always work? An event closes with no laps. A seeded reduction prints 0. A seeded scan has emitted nothing, so applying `last()` to it raises `EmptyError`.

For the same finite, successfully completing input and a pure, total update, these two pipelines agree on the final value and its emission time, including empty input.

```ts
laps$.pipe(reduce(add, 0))
laps$.pipe(scan(add, 0), startWith(0), last())
```

The second line mirrors the Haskell equation `last (scanl f z xs) == foldl f z xs` for finite lists. Both pipelines need completion. An error sends the error onward. An unsubscribe ends observation silently. An event that stays open can keep updating its display indefinitely.

### Who receives the stop signal?

Suppose the organizer sends a stop signal at 6 ms. The first three laps add up to 6 km. Both connections to the lap source end at exactly the same time.

| Pipeline | What reaches the receipt reader at 6 ms |
| --- | --- |
| `laps$.pipe(takeUntil(stop$), reduce(add, 0))` | 6, then complete |
| `laps$.pipe(reduce(add, 0), takeUntil(stop$))` | Complete only |

In the first pipeline, `takeUntil` completes the input of `reduce`. In the second, it completes the downstream reader and unsubscribes from the reduction. A test of connection length alone would miss the difference.

## From laps to application state

A runner's watch and the public display should agree, even if the display connects late. Introduce two Actions, a lap and a reset. Our [Model–View–Update example](../src/fold-abstracted-recursion.ts) lets the pure `update` function define the meaning of each one.

```ts
import { distinctUntilChanged, scan, shareReplay, startWith, type Observable } from 'rxjs'

type Action = { type: 'lap', km: number } | { type: 'reset' }

const update = (km: number, action: Action) =>
  action.type === 'reset' ? 0 : km + action.km

const distance = (actions$: Observable<Action>) => actions$.pipe(
  scan(update, 0),
  startWith(0),
  distinctUntilChanged(),
  shareReplay({ bufferSize: 1, refCount: true })
)
```

Create `state$ = distance(actions$)` once and give both readers that same Observable. The first reader sees 0. A reader joining at 4 ms sees 3 immediately. A second reset while already at zero changes nothing on screen. The placement of `shareReplay` after the fold lets both readers share one computation. When the last reader leaves **before completion**, this configuration disconnects. A later group starts a fresh fold. A successfully completed replay retains its final value.

## Verification

From the book root with Node.js 22 or later, run the following commands.

```bash
npm ci
npm run demo:fold
npm test
```

The [tests](../test/fold-abstracted-recursion.test.mjs) check the five endings in the [course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/fold-abstracted-recursion.md#worksheet), the stop signal, the empty counterexample and two shared displays. An exhaustive check compares every prefix of 364 short lists against a fresh left fold, once with addition and once with subtraction. That gives 728 cases over a finite domain. The examples illustrate the law. They do not prove it for arbitrary functions.

**Next question.** What if the answer we keep is itself a function? Continue with [Fold as Abstracted Recursion and Function Composition](fold-composition.md).

## Sources and interpretation

- Ashwin Narayan, [*Haskell Folds Illustrated*](https://ashwinnarayan.com/post/a-study-on-haskell-folds/), especially the numerical integration and moving average examples.
- Graham Hutton, [*A Tutorial on the Universality and Expressiveness of Fold*](https://people.cs.nott.ac.uk/pszgmh/fold.pdf), §§2–3. The list constructors explain the recursion pattern.
- [Haskell 2010 Report, Standard Prelude](https://www.haskell.org/onlinereport/haskell2010/haskellch9.html), for the list equations and the initial element of `scanl`.
- RxJS 7.8.2 [`scan`](https://rxjs.dev/api/operators/scan), [`reduce`](https://rxjs.dev/api/index/function/reduce) and the versioned implementation linked above. The charity run, the two stop policies and the application example are our teaching experiments.

## Essential Statements

> **Fold is abstracted recursion. It separates the recursive structure of a computation from the computation-specific operations.**

> **Scan is a fold that makes the evolution of its accumulated state observable.**

> **Reactive state management is the incremental folding of values arriving over time.**

[Read the three statements in the glossary](https://github.com/hansschenker/rxjs-cse-glossary/blob/main/ESSENTIAL-STATEMENTS.md#fold--abstracted-recursion)
