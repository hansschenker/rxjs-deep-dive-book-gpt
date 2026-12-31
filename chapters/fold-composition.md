# Fold as Abstracted Recursion and Function Composition

[Book](../README.md) · [Chapter 5](../journey.md#5--from-folds-to-rxjs) · [Chapter 6](../journey.md#6--functions-operators-and-composition) · [TypeScript](../src/fold-composition.ts) · [Demo](../src/fold-composition-demo.ts) · [Tests](../test/fold-composition.test.mjs) · [Course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/fold-composition.md#worksheet)

*Companion to Chapters 5 and 6 · RxJS 7.8.2 · Hans Schenker and ChatGPT (OpenAI), AI co-author*

[Start with Fold — Abstracted Recursion](fold-abstracted-recursion.md) to see how a fold can keep a running distance. Here we let it keep a function.

## Intuition · Can you use the answer twice?

A scorekeeper starts with 3 points. Two instructions arrive, first **add one**, then **double**. The scorekeeper writes 4, then 8.

A second person has no starting score yet. She writes down a scoring rule. She starts with the identity function and, each time a rule arrives, puts it **before** the work she has already recorded. Her sheet now says “double the input, then add one.” Give her 3 and she gets 7. Give her 10 and she gets 21.

What did each person keep? The scorekeeper kept an answer for one player. The second person kept a function that works for any player. Both used a fold. The difference between 8 and 7 comes from **where the next rule goes**. We can also build a reusable function that gives 8.

## The recursion we can reuse

Put these two Haskell definitions side by side. Which parts would you have to change to write the second from the first?

```haskell
sumR, productR :: [Integer] -> Integer
sumR     []     = 0
sumR     (x:xs) = x + sumR xs

productR []     = 1
productR (x:xs) = x * productR xs
```

Both definitions ask the same two questions. What answer do we give for the empty list? Given the head and the answer for the tail, how do we combine them? Give those choices names and the shared recursion becomes visible.

```haskell
foldR :: (a -> b -> b) -> b -> [a] -> b
foldR _    base []     = base
foldR step base (x:xs) = step x (foldR step base xs)
```

Here `a` is the type of one element. **The type `b` is the type of our answer.** It can be a number, a list or a function. This list-specific definition is the pattern behind `foldr`. It captures structural recursion on the list, where the recursive call follows the tail. Other recursive algorithms can split their input into several new problems, as quicksort does.

Write `[2,3,4]` as `2 : (3 : (4 : []))`. Replace `[]` with the base and every `(:)` with the step. Addition gives `2 + (3 + (4 + 0)) = 9`. Multiplication gives `2 * (3 * (4 * 1)) = 24`. The parentheses describe grouping. Haskell can leave the tail unevaluated when the step already knows the answer, as in `False && rest`.

| Question | Empty answer | Step | Fold |
| --- | --- | --- | --- |
| What is the sum? | `0` | `(+)` | `foldr (+) 0` |
| What is the product? | `1` | `(*)` | `foldr (*) 1` |
| Are all flags true? | `True` | `(&&)` | `foldr (&&) True` |
| Is any flag true? | `False` | `(\|\|)` | `foldr (\|\|) False` |
| What is the concatenated list? | `[]` | `(++)` | `foldr (++) []` |
| What is the combined function? | `id` | `(.)` | `foldr (.) id` |

## Do not fear the algebra

Addition takes two integers and gives us another integer. Composition takes two compatible functions and gives us another function. That last word, **another**, is what makes repeated combination possible.

```haskell
(f . g) x = f (g x)

composeMany :: [a -> a] -> a -> a
composeMany = foldr (.) id
```

A single pair can change types. For example, `even . length` takes a list and returns a Boolean. To put any number of rules in one ordinary Haskell list and freely repeat the operation, we use rules of one type `a -> a`. The empty list still has a useful answer. Its combined rule, `id`, gives every player their original score.

Try two additions first. Adding 2 and 3 and then adding the result to 7 gives 12. Composing `(+2) . (+3)` and applying it to 7 also gives 12. Unfortunately, reversing those two rules gives 12 again. We need a better experiment to expose an order mistake.

| Rules as written | Which rule gets 3 first? | Calculation | Answer |
| --- | --- | --- | --- |
| `addOne . double` | `double` | `2 * 3 + 1` | 7 |
| `double . addOne` | `addOne` | `(3 + 1) * 2` | 8 |

## How a forward stream can build a right fold

RxJS receives one rule at a time. With the update `soFar . next`, the first rule goes on the outside. Write out the parentheses for three arrivals.

| Construction | Built function | Applied to `x` |
| --- | --- | --- |
| Haskell `foldr (.) id [f,g,h]` | `f . (g . (h . id))` | `f (g (h x))` |
| Forward updates using `soFar . next` | `((id . f) . g) . h` | `f (g (h x))` |
| Forward updates using `next . soFar` | `h . (g . (f . id))` | `h (g (f x))` |

The first two rows agree by **associativity** and **identity**. For each finite sequence of pure, total rules we can regroup the compositions and remove `id`. The third row changes the order. Composition generally does not commute. These laws explain this particular equivalence between left and right folds. Subtraction, for example, gives `1 - (2 - (3 - 0)) = 2` and `((0 - 1) - 2) - 3 = -6`.

## Experiment · What flows and when?

An `Observable<Rule>` delivers functions as values. Each reader subscribes at 0 ms and starts a private run of the same cold source. The virtual clock sends `addOne` at 1 ms, `double` at 3 ms and completion at 5 ms. There is no shared subscription.

Choose what to keep and when to publish it independently. Our display applies each emitted function to the **original** 3. Applying the second function to the first preview would count work twice.

| Reader | 1 ms | 3 ms | 5 ms |
| --- | --- | --- | --- |
| `scan` keeping a number | 4 | 8 | Complete |
| `scan` keeping a function | `addOne` gives 4 | `addOne . double` gives 7 | Complete |
| `reduce` keeping a number | — | — | 8, then complete |
| `reduce` keeping a function | — | — | `addOne . double` gives 7, then complete |

The two `scan` readers publish after each rule. Neither emits the seed by itself. The two seeded `reduce` readers publish once on successful completion. If no rules arrive, they deliver 3 and `id` respectively. The two scans then complete silently.

What if the last event changes? An error at 4 ms leaves the earlier previews visible in the trace and sends an error to all four readers. Neither reduction publishes a result. Unsubscribing at 2 ms closes each run after the first rule. Neither a completion nor an error reaches those readers. A source that stays open forever gives `reduce` no occasion to publish. The [earlier FP101x experiment](fp101.md) explores questions that can be settled sooner.

## Verification · Keep the two choices visible

Here are the updates used in the [executable example](../src/fold-composition.ts).

```ts
import { map, reduce, scan, type Observable } from 'rxjs'

type Rule = (x: number) => number
const id: Rule = x => x
const apply = (value: number, rule: Rule) => rule(value)
const compose = (soFar: Rule, next: Rule): Rule => x => soFar(next(x))

const readers = (rules$: Observable<Rule>) => ({
  scores$: rules$.pipe(scan(apply, 3)),
  finalScore$: rules$.pipe(reduce(apply, 3)),
  previews$: rules$.pipe(scan(compose, id), map(f => f(3))),
  finalRule$: rules$.pipe(reduce(compose, id))
})
```

Keep `finalRule$` as a stream of functions until a reader supplies an input. The [tests](../test/fold-composition.test.mjs) check that building the function invokes neither rule. Calling the result twice gives 7 and 21. For a fixed pipeline, `pipe(addOne, double)(3)` gives 8, just like `of(3).pipe(map(addOne), map(double))` when subscribed. In that pipeline the source delivers scores and the rules are already chosen.

Run from the book root with Node.js 22 or later.

```bash
npm ci
npm run demo:fold-composition
npm test
```

The virtual-time tests check notifications and subscription lifetimes across three rule sequences and three endings. A separate test checks every prefix and final result for 364 short rule lists on five inputs, using a loop and a right-to-left calculation as references. [Run the Haskell version](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/labs/fold-composition/FoldComposition.hs) on the same 1,820 pairs.

**A practical limit.** A running score needs one number. The composed function here retains a chain of closures. After `n` rules, previewing every prefix has called the underlying rules `1 + 2 + … + n` times. A deep chain also risks exhausting the call stack. For a live scoreboard with a fixed starting score and rules applied in arrival order, keep the number. Build a function when you need to apply the rules again.

[Continue with Curried RxJS OperatorFunctions](curried-operator-functions.md). What if we know the update rule today but will only learn the opening balance tomorrow?

## Sources and interpretation

Erik Meijer’s TU Delft FP101x lessons [Higher-Order Functions, Part 2](https://github.com/hansschenker/functional-programming-101-erik-meijer/blob/82a6c27e2589b9617297ed55cfc676b26104b975/lessons/015/README.md#one-recursion-many-meanings) and [Part 3](https://github.com/hansschenker/functional-programming-101-erik-meijer/blob/82a6c27e2589b9617297ed55cfc676b26104b975/lessons/016/README.md#laws-of-composition) motivate the two steps. See also Graham Hutton, *Programming in Haskell*, second edition, §§7.3–7.5, and the [Haskell examples](https://github.com/hansschenker/functional-programming-101-erik-meijer/blob/82a6c27e2589b9617297ed55cfc676b26104b975/lessons/016/Composition.hs). The scorekeepers, timed source and four RxJS readers are our teaching experiment.

## Essential Statements

> **Fold is structural recursion abstracted into a reusable higher-order function.**

> **The recursive structure determines how a computation progresses. The supplied operations determine what it computes.**

> **Function composition combines two functions into a new function. Folding over composition combines an entire sequence of functions into a new function.**

[Read the three statements in the glossary](https://github.com/hansschenker/rxjs-cse-glossary/blob/main/ESSENTIAL-STATEMENTS.md#fold-as-abstracted-recursion-and-function-composition)
