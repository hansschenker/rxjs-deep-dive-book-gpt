# Pattern Matching in TypeScript

[Book](../README.md) · [Chapter 8](../journey.md#8--state-remembers-a-history) · [Counter](../src/pattern-matching.ts) · [Demo](../src/pattern-matching-demo.ts) · [Tests](../test/pattern-matching.test.mjs) · [Course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/pattern-matching.md#worksheet)

*Companion to Chapter 8 · RxJS 7.8.2 · Hans Schenker and ChatGPT (OpenAI), AI co-author*

## Intuition · Two ticks disappear

A counter on a wall and a counter on a phone show the same number. The phone joins while the counter is running. It immediately shows **1**. A button press pauses both displays. The wall display disconnects, then the phone disconnects.

The clock sends a tick at **50 ms** and another at **70 ms**. Neither causes a display update. Only one reaches our counting rule.

**How would you tell which one?** Watching the number alone will never tell you. We need to see both the decision on each arrival and the lifetime of the connection.

[Tauan Camargo’s article](https://dev.to/tauantcamargo/how-ts-pattern-can-improve-your-code-readability-37dd) shows how to match a status, inspect a nested API response and choose a message for a screen. The counter adds a second input. We know that a tick arrived. To decide what it means, we also need the current mode.

## Specification · One rule for every pair

The model remembers a mode and a count. It starts paused at zero. A button sends `toggle` and a clock sends `tick`. At each arrival we apply the same transition function, `update(model, action) → nextModel`.

| Current mode | Action | Next mode | Next count | Return the same object? |
| --- | --- | --- | --- | --- |
| Paused | Tick | Paused | n | Yes |
| Running | Tick | Running | n + 1 | No |
| Paused | Toggle | Running | n | No |
| Running | Toggle | Paused | n | No |

There are many possible counts. Four rows suffice because the **choice of rule** depends only on the mode and action. The count is a parameter to that rule. A counter that stopped at ten would need an additional decision.

### From Haskell equations to TypeScript

A Haskell function can place the patterns directly on the left of its equations. Read down the first two columns of the table and across to the result.

```haskell
data Mode = Paused | Running deriving (Eq, Show)
data Action = Tick | Toggle deriving (Eq, Show)

update :: (Mode, Integer) -> Action -> (Mode, Integer)
update (Paused,  n) Tick   = (Paused,  n)
update (Running, n) Tick   = (Running, n + 1)
update (Paused,  n) Toggle = (Running, n)
update (Running, n) Toggle = (Paused,  n)
```

These equations describe values. For JavaScript objects we also make a decision about identity. The first row reuses the original model. That choice will matter when the displays compare successive values.

| Idea | Haskell | TypeScript with `ts-pattern` |
| --- | --- | --- |
| Choose one alternative | `Paused \| Running` | A union of string literals or tagged objects |
| Look at two inputs together | A pair or two arguments | A tuple such as `[m.mode, a] as const` |
| Choose a rule | Function equations or `case` | `match` followed by ordered `.with` clauses |
| Bind part of the input | A pattern variable such as `n` | A narrowed handler argument or `P.select()` |
| Add a condition | A guard | A predicate such as `P.when(isPositive)` |
| Cover anything left | `_` | `P._` or a fallback with `.otherwise()` |

In TypeScript, `ts-pattern` is a library. Each handler sees the part of the input type that can match its pattern. For the two literal unions here, the compiler can track which pairs remain.

```ts
import { match } from 'ts-pattern'

export type Model = Readonly<{ mode: 'paused' | 'running', count: number }>
export type Action = 'tick' | 'toggle'

export const initial: Model = { mode: 'paused', count: 0 }

export const update = (m: Model, a: Action): Model =>
  match([m.mode, a] as const)
    .returnType<Model>()
    .with(['paused', 'tick'],    () => m)
    .with(['running', 'tick'],   () => ({ ...m, count: m.count + 1 }))
    .with(['paused', 'toggle'],  () => ({ ...m, mode: 'running' }))
    .with(['running', 'toggle'], () => ({ ...m, mode: 'paused' }))
    .exhaustive()
```

`as const` keeps the two positions distinct. `.returnType<Model>()` checks the result of each branch. `.exhaustive()` checks coverage of the declared inputs. We have deliberately written the do-nothing row. An omitted decision and a deliberate decision to keep the same model deserve different treatment.

### Add a button without deciding what it does

Extend `Action` with `'reset'` and build again. The compiler points to the last line of the match. Inside its diagnostic we find the two decisions we owe the user.

```text
NonExhaustiveError<["paused", "reset"] | ["running", "reset"]>
```

Should reset stop a running counter or let it continue from zero? Both choices can have the right type. A blanket `.otherwise(() => m)` would silently ignore the new button. Even a final `.with(P._, () => m)` followed by `.exhaustive()` would cover both pairs.

TypeScript can also check a `switch` with a `never` check. A typed `Record` works well for a simple status-to-label lookup. Here the tuple lets readers compare each line with a row. For untrusted input, validate the value before treating it as an `Action`. The compiler reasons about the type we supply.

## Verification · Follow both connections

In our Model–Update–View workflow, `match` selects one rule. `scan` applies it to each arriving action and remembers the result. The view subscribes to the stream of models. Build this stream **once** and give both displays the same instance.

```ts
import { distinctUntilChanged, scan, shareReplay, startWith, type Observable } from 'rxjs'

export const createModel = (actions$: Observable<Action>) =>
  actions$.pipe(
    scan(update, initial),
    startWith(initial),
    distinctUntilChanged(),
    shareReplay({ bufferSize: 1, refCount: true })
  )
```

The demo uses a live `Subject` and a virtual clock. Constructing the pipeline leaves it disconnected. When A connects, `startWith` supplies the opening model before the first action. The seed in `scan` alone would leave A waiting for an action.

| Virtual ms | Event | What reaches the displays? | Why? |
| ---: | --- | --- | --- |
| 0 | A joins | A gets paused 0 | Initial model |
| 10 | Tick | Nothing | The first row returns the same object |
| 20 | Toggle | A gets running 0 | The mode changed |
| 30 | Tick | A gets running 1 | The count changed |
| 35 | B joins | B gets running 1 | Replay supplies the latest model without another tick |
| 40 | Toggle | Both get paused 1 | One update reaches two readers |
| 45 | A leaves | Nothing | B still owns a connection |
| 50 | Tick | Nothing | The tick reaches `scan`. The model stays the same |
| 60 | B leaves | Nothing | The last reader disconnects the still-open input |
| 70 | Tick | Nothing | The source sends it with no counter listening |

At 50 ms, `scan` emits the unchanged object. The default `===` comparison in `distinctUntilChanged()` suppresses it. At 70 ms, `update` never runs. Pausing is a domain decision. Disconnecting changes the lifetime of the work. An external clock may keep ticking after disconnection.

There is a third possibility. If the input **completes normally** while connected, this RxJS 7.8.2 configuration retains the last model and completion for a late reader. If all readers leave **before** completion, the next connection starts afresh. The tests exercise both histories, plus an input error.

### Three ways to break the example

| Change one thing | Does the match still compile? | What reveals the mistake? |
| --- | --- | --- |
| Add `reset` without a decision | No | The two uncovered pairs |
| Add two on every running tick | Yes | At 30 ms A sees 2. The running-tick rule promised 1 |
| Return `{ ...m }` for a paused tick | Yes | The duplicate at 10 ms has equal fields and a different reference |

The tests use an independent rule for a second check. Starting paused, **a tick counts exactly when an odd number of toggles precedes it**. We check every history of length zero through eight, 511 histories in all. Marble tests then check delivery times and the single upstream subscription. Coverage, arithmetic and lifetime answer three different questions.

### From a specification to a pipeline

Suppose we give a pipeline construction tool this sentence. “While paused, keep the count unchanged when a tick arrives.” We can derive one row of `update`. We still need to ask whether a display should receive a repeated value and whether the clock should stay connected.

| Requirement | Where we express it | How we check it |
| --- | --- | --- |
| Keep the count while paused | A pattern in the transition function | Apply `update` to paused 7 and a tick |
| Send only changed models | Preserve identity and use `distinctUntilChanged` | Look for silence at 50 ms |
| Show a late reader the current count | Share the accumulated model and replay one value | Look for running 1 at 35 ms |
| Release the open input after the last reader | Enable reference counting | Check the upstream subscription ends at 60 ms |

This is our proposed way to split the specification. In the language of state machines, the table describes the transition function. A separate delivery rule determines what a reader observes. Matching the pair alone cannot choose the sharing policy.

### Run it

From the book root with Node.js 22 or later, use the following commands.

```bash
npm ci
npm run demo:pattern-matching
npm test
```

Find the two `source sends tick` lines at 50 and 70 ms. Which one has an `action reached scan` line beside it? Try the [course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/pattern-matching.md#worksheet) to add reset and test your own policy.

## Sources and interpretation

- [Haskell 2010, sections 3.13 and 3.17](https://www.haskell.org/onlinereport/haskell2010/haskellch3.html) describe cases and pattern matching. [The TypeScript handbook](https://www.typescriptlang.org/docs/handbook/2/narrowing.html#exhaustiveness-checking) explains narrowing and `never`.
- [Camargo’s examples](https://dev.to/tauantcamargo/how-ts-pattern-can-improve-your-code-readability-37dd) prompted this comparison. The [ts-pattern documentation](https://github.com/gvergnaud/ts-pattern#readme) demonstrates a reducer that matches state and event together. Our counter uses ts-pattern 5.9.2 and TypeScript 5.8.3.
- RxJS 7.8.2 supplies [scan](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/scan.ts), [reference comparison](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/distinctUntilChanged.ts) and [replay with reference counting](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/shareReplay.ts). The times, the counter rules and the use of two complementary languages for decisions and dataflow are our teaching choices.

## Essential Statements

> **Pattern matching makes the behavioral rules of a function visible in its definition.**

> **An exhaustive pattern match turns a state transition table into a compiler-checked executable specification.**

> **RxJS determines how values flow over time. Pattern matching determines how a computation responds to the values that arrive.**

[Read the three statements in the glossary](https://github.com/hansschenker/rxjs-cse-glossary/blob/main/ESSENTIAL-STATEMENTS.md#pattern-matching-in-typescript)
