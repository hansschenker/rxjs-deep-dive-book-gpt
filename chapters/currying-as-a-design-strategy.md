# Currying as a Design Strategy

[Book](../README.md) · [Chapter 9](../journey.md#9--find-an-operator-by-intention) · [Chapter 12](../journey.md#12--when-another-job-arrives) · [Implementation](../src/currying-as-a-design-strategy.ts) · [Demo](../src/currying-as-a-design-strategy-demo.ts) · [Tests](../test/currying-as-a-design-strategy.test.mjs) · [Course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/currying-as-a-design-strategy.md#worksheet)

*RxJS 7.8.2 · TypeScript 5.8.3 · Hans Schenker, author and teaching direction · ChatGPT (OpenAI), AI co-author*

## Intuition · Who should choose the limit?

A dashboard and an archive worker both request reports. The dashboard should show each result as soon as it arrives and keep up to three loads active. The archive worker has to process requests in order. Both teams know how to load a report. Should both teams also have to know how to configure `mergeMap`?

Start with the code we want a colleague to read.

```ts
const dashboard$ = requests$.pipe(loadThreeAtOnce)
const archive$ = requests$.pipe(loadSequentially)
```

The first line permits overlap. The second gives each request the full time it needs before the next one starts. These lines describe two independent workflows. Subscribing to both can load each report twice.

There is a third caller. A batch processor reads a limit from its settings. A name for every possible number would make its job harder. It needs one function with one argument.

```ts
const batch$ = requests$.pipe(mergeMapLoad(maxActive))
```

These three calls express our design goal. **The person who knows a decision should be able to make it once.** A person who needs a different limit should be able to change just that limit.

## Specification · Preserve each decision as a function

> Currying allows us to make one design decision at a time, preserve that decision as a function, and reuse it wherever it applies.

[Curried RxJS OperatorFunctions](curried-operator-functions.md) introduced the mechanics with `scan`. Here the question is where to stop applying arguments and give the intermediate result a name.

**Currying** arranges the arguments into successive one-argument calls. **Partial application** supplies a known argument and saves the function that still needs the others. **Naming** tells the next programmer what was decided. These are three separate choices. A well-named function can be the most useful result of doing the first two.

### The operator author's view

The following uses [the strict entry point of rxjs-curried](https://github.com/hansschenker/rxjs-curried/blob/068a10529852866c89d76ce474a421249cd1ebcc/src/index.ts). Assume `load` accepts one report request and returns an Observable of its results.

```ts
import { mergeMap } from 'rxjs-curried/strict'

const mergeMapLoad = mergeMap(load)
const loadSequentially = mergeMapLoad(1)
const loadTwoAtOnce = mergeMapLoad(2)
const loadThreeAtOnce = mergeMapLoad(3)
```

Read each line as a decision. The first fixes the projection and the strategy for combining its results. The next three specialize that same function independently. Calling `mergeMapLoad(1)` leaves `mergeMapLoad` available for another choice.

| Expression | What it remembers | What it still needs |
| --- | --- | --- |
| `mergeMap(load)` in the strict API | How to turn a request into a load and merge its results | A concurrency limit |
| `mergeMapLoad(3)` | The loader and a maximum of three active loads | An Observable of requests |
| `requests$.pipe(loadThreeAtOnce)` | The complete description, including the source | A subscriber |

The type of our application-facing factory makes the middle step explicit.

```ts
type LoadWithLimit<Request, Report> =
  (maxActive: number) => OperatorFunction<Request, Report>
```

The resulting `OperatorFunction<Request, Report>` takes a single `Observable<Request>` and returns an `Observable<Report>`. Calling `pipe` supplies that last argument. Calling `subscribe` starts observing the result. Choosing three creates no requests, runs no timers and reserves no capacity.

### The import changes the meaning

| Expression | What the caller gets |
| --- | --- |
| `mergeMap(load)` from `rxjs` or `rxjs-curried` | A source-ready operator with the default unlimited concurrency |
| `mergeMap(load)` from `rxjs-curried/strict` | A function waiting for the limit |
| `mergeMap(load, 3)` from `rxjs` | A source-ready operator that allows up to three active loads |
| `mergeMap(load)(3)` from `rxjs-curried/strict` | A source-ready operator with the same concurrency behavior |

The ordinary native call already gives us a reusable operator when we know both arguments. The extra value of the strict form is the function we keep **between** the decisions. With a single local use, `mergeMap(load, 3)` is often all we need.

### The application developer's view

The [report example](https://github.com/hansschenker/rxjs-curried/blob/068a10529852866c89d76ce474a421249cd1ebcc/examples/functional/reports.ts) packages the choices as `reportOperators(load)`. An application module can bind its own loader once and export the resulting names.

```ts
export const { loadSequentially, loadTwoAtOnce, loadThreeAtOnce, mergeMapLoad } =
  reportOperators(load)
```

A screen can then import only `loadThreeAtOnce`. The batch processor imports `mergeMapLoad`. The application chooses familiar names or one ordinary pair of parentheses. The author takes responsibility for the argument order, validation, [editor documentation](tsdoc-for-functional-rxjs-operators.md) and behavioral tests.

The example accepts a positive safe integer for the custom limit. It rejects zero immediately because with no available slot a queued request would wait indefinitely. This restriction is our application policy. Native RxJS also supports unlimited overlap.

## Verification · Which report arrives first?

Run the experiment from the book root with Node.js 22 or later.

```bash
npm ci
npm run demo:currying-design
npm test
```

The book uses a small local adapter for the strict two-setting form. It delegates to native RxJS 7.8.2. The book and course can run without installing the private `rxjs-curried` package.

A, B and C arrive in that order at 0 ms. The request source then completes. Each load emits once and completes 30, 10 or 5 ms after **its own start**, respectively. Each row uses an independent subscription. Times are virtual milliseconds.

| Choice | A starts | B starts | C starts | Results in delivery order | Output completes |
| --- | ---: | ---: | ---: | --- | ---: |
| `loadSequentially` | 0 | 30 | 40 | A at 30, B at 40, C at 45 | 45 |
| `loadTwoAtOnce` | 0 | 0 | 10 | B at 10, C at 15, A at 30 | 30 |
| `loadThreeAtOnce` | 0 | 0 | 0 | C at 5, B at 10, A at 30 | 30 |
| `loadTwoAtOnce` with a downstream stop at 12 | 0 | 0 | 10 | B at 10 | 12 |

**Two and three finish at the same time.** A occupies one slot for 30 ms in either case. The extra slot changes the first result and its arrival time. A test that checked only the final completion time would miss the difference. Which measure matters to a dashboard that can show a partial result?

### One emission can leave a load active

Change the experiment. Four requests arrive together. With three slots, A reports progress at 1 ms and completes at 5. B and C finish at 7 and 8. D needs 1 ms.

D starts at **5 ms** and delivers at 6. A's first notification can flow to the display while A still occupies its slot. The [subscription test](../test/currying-as-a-design-strategy.test.mjs) checks when D actually starts. This is the behavioral detail worth putting in the hover for `loadThreeAtOnce`.

### Who owns the queue?

- **Completion.** Once the outer source finishes, active and queued loads can still produce results. The output completes when the source has finished, the queue is empty and all loads have completed.
- **Cancellation.** In `requests$.pipe(loadTwoAtOnce, takeUntil(stop$))` a stop emission at 12 completes the output and unsubscribes A and C. A stop placed before the loading operator cannot retract requests already admitted. Real I/O needs a teardown that aborts the underlying work.
- **Errors.** An unhandled load error ends the run, unsubscribes its siblings and leaves queued work unstarted. A design that should survive one failed request needs a recovery rule inside the load.
- **Sharing.** The limit belongs to a subscription. Two independent subscriptions using `loadThreeAtOnce` can run six loads between them. If readers need one queue, create one output with `share()` after the loading operator and have them subscribe to that same output. Overlapping readers then share the work. A late reader gets no replay from `share()`.

## What earns a name?

A name earns its place when a reader can use it to predict a decision and a test can catch a violation. For this example, `loadThreeAtOnce` makes a precise promise about active subscriptions. It sets no limit on the waiting queue and promises no completion order. A source that consistently outruns the loader can still grow that queue.

If the number changes frequently, preserve `mergeMapLoad` and let the caller supply the limit. If a particular workflow must remain sequential, `loadSequentially` removes a repeated choice. Both uses can coexist. The application vocabulary stays small because each new name answers a question a caller actually has.

## Sources and scope

- The [original explanation](https://github.com/hansschenker/rxjs-curried/blob/068a10529852866c89d76ce474a421249cd1ebcc/project-explanations.md#reuse-a-loader-with-different-concurrency-limits), [report operators](https://github.com/hansschenker/rxjs-curried/blob/068a10529852866c89d76ce474a421249cd1ebcc/examples/functional/reports.ts) and [tests](https://github.com/hansschenker/rxjs-curried/blob/068a10529852866c89d76ce474a421249cd1ebcc/test/reports.test.mjs) document our design choices.
- The RxJS 7.8.2 sources for [mergeMap](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeMap.ts), [queue and completion handling](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeInternals.ts) and [takeUntil](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/takeUntil.ts) define the behavior exercised by the local adapter.
- [Functional RxJS Programming](functional-rxjs-programming.md#specification--five-levels-of-construction) situates the named operator between the reusable mechanism and the application workflow.

## Essential Statement

> **The operator author manages the complexity. The application developer expresses the intention.**

[Essential Statement 285 in the glossary](https://github.com/hansschenker/rxjs-cse-glossary/blob/main/ESSENTIAL-STATEMENTS.md#currying-as-a-design-strategy)
