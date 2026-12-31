# TSDoc for Functional RxJS Operators

[Book](../README.md) · [Chapter 9](../journey.md#9--find-an-operator-by-intention) · [Four calls to inspect](../src/tsdoc-for-functional-rxjs-operators-demo.ts) · [Experiment](../src/tsdoc-for-functional-rxjs-operators.ts) · [Tests](../test/tsdoc-for-functional-rxjs-operators.test.mjs) · [Course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/tsdoc-for-functional-rxjs-operators.md#worksheet)

*Companion to Functional RxJS Programming · RxJS 7.8.2 · TypeScript 5.8.3 · Hans Schenker, author and teaching direction · ChatGPT (OpenAI), AI co-author*

## Intuition · What happened while the screen was closed?

A station attendant closes the last message display. Four milliseconds later another display opens. Should it show the most recent message immediately, or start a fresh reading?

A reviewer sees a one-line change. The project compiles. Both versions still return an `Observable<string>`. Yet the second display shows a different message.

```ts
const counter$ = messages$.pipe(replayWhileObserved(1))
const history$ = messages$.pipe(replayKeepConnected(1))
```

We deliberately give both buffers the same capacity. We want the reader to notice **who owns the connection**. The name hints at the answer. The hover should let us predict exactly what happens when the last reader leaves.

These are names from [our functional vocabulary](https://github.com/hansschenker/rxjs-fp-style/blob/e5b270f4899e442566ae5845e0dcf3600fad96a0/CONTRIBUTING.md). Each delegates to RxJS `shareReplay`. The two lines illustrate alternative designs. Within each design, A and B subscribe to the **same** output.

## Specification · Three questions at the call site

| What am I trying to learn? | Where to look | Answer for `replayWhileObserved(1)` |
| --- | --- | --- |
| Which policy did the author choose? | Name | Let the readers own the active connection. |
| Can this step fit in my pipeline? | Type signature | Supply a number, then a source. Its value type is preserved. |
| What happens when the last reader leaves? | TSDoc | An active connection closes and its buffer resets. A completed buffer remains available. |

In the [previous chapter](functional-rxjs-programming.md#specification--five-levels-of-construction) we constructed a named operator by fixing a decision in advance. Now we want to make that decision visible to the next programmer. Both replay factories have this type, formatted across two lines.

```ts
type ReplayFactory = (bufferSize: number) =>
  <T>(source$: Observable<T>) => Observable<T>
```

The placement of `<T>` matters. We can choose a capacity before we know what will flow. TypeScript infers the element type separately when each source arrives.

```ts
const latest = replayWhileObserved(1)
const count$ = of(2, 3).pipe(latest)          // Observable<number>
const city$ = of('Bern', 'Basel').pipe(latest) // Observable<string>
```

The type describes both uses accurately. It leaves sharing, caching, deadlines and cancellation unspecified. For example, swapping `replayWhileObserved` for `replayKeepConnected` in the first line still type-checks. The reader gap is the observation that distinguishes them.

### Put the contract on the name people use

Document the exported partial application. A reader looking at `replayWhileObserved(1)` should learn what the author already decided by passing `true` to `shareReplayWith`. Repeating the buffer size type in prose would waste the most useful line of the hover.

````ts
/**
 * Share one connection and replay recent values to late subscribers.
 * The first reader connects. When the last reader leaves an active source,
 * disconnect and clear the buffer. Completion preserves the buffer.
 * After an error the next reader starts fresh.
 *
 * @param bufferSize - Maximum number of recent values to replay. Use a positive integer.
 * @returns An operator that shares the source and preserves its value type.
 * @example
 * ```ts
 * const state$ = interval(1000).pipe(replayWhileObserved(1))
 * ```
 */
export const replayWhileObserved = shareReplayWith(true)
````

Compare the first sentence of [`replayKeepConnected`](../src/configuration-composition.ts). Its important promise is that the connection survives a gap **after the first subscription**. The name alone might sound as though constructing the pipeline starts the producer. The example also shows who can stop a live source.

```ts
const sessionClosed$ = timer(60_000)
const history$ = interval(1000).pipe(
  takeUntil(sessionClosed$),
  replayKeepConnected(10)
)
```

Here the first reader activates the session. Even with zero readers, the session timer can close the upstream connection. Putting `takeUntil` downstream of replay would instead end individual readings. Successful completion still leaves the final buffer available to readers holding this result. Discard the old result when a new session must start with no previous history.

### Document the current stage of a curried function

| Hover target | Argument at this stage | What the result still needs |
| --- | --- | --- |
| `shareReplayWith` | `refCount` fixes the active connection policy | A capacity, then a source |
| `replayWhileObserved` | `bufferSize` fixes the history size | A source whose element type can be inferred |
| `suppressUnchanged` | No argument | A source. Consecutive values compare with strict equality. |
| `latestWith` | `lookup` converts a term to a result stream | Invoke the returned factory, then supply search terms. |

The [annotated functions](../src/functional-rxjs-programming.ts) illustrate a useful discipline. Give `@param` to the parameters a caller is supplying now. Use `@returns` to explain the next step. With `latestWith<R>`, `@typeParam R` explains what the lookup emits. The generic `T` of a replay operator belongs to the returned function, so the outer factory has no `@typeParam T`.

## Verification · Try to disprove the hover

Run these commands from the book root with Node.js 22 or later.

```bash
npm ci
npm run demo:tsdoc
npm test
```

Open the [demo](../src/tsdoc-for-functional-rxjs-operators-demo.ts) in VS Code and hover over the four named operators. Read a sentence, make a prediction, then compare it with the [recorded events and connection intervals](../test/tsdoc-for-functional-rxjs-operators.test.mjs). All times are virtual milliseconds.

### Experiment 1 · A gap between readers

A cold feed produces a, b, c and d at offsets 1, 3, 5 and 7 ms after each connection. It completes at offset 9. A subscribes at 0 and leaves at 2. B subscribes at 6. Both versions give A just a at 1.

| Policy | Upstream connected | B receives | B completes |
| --- | --- | --- | ---: |
| `replayWhileObserved(1)` | 0–2 and 6–15 | a at 7, b at 9, c at 11, d at 13 | 15 |
| `replayKeepConnected(1)` | 0–9 | c at 6, d at 7 | 9 |

B receives c at the instant of subscription because the original connection collected c at 5. The fresh connection produces a at 7 because this particular source restarts its schedule on subscription. A live external feed could behave differently on reconnection.

**Test one word.** Why does the comment say *active*? Let A stay through completion at 9 and let B join at 12. Both versions now give B d and completion at 12. Each source connected once. A sentence promising to clear the buffer whenever the last reader leaves would predict the wrong result.

### Experiment 2 · A deadline or a period of silence?

A source sends a at 0, b at 100 and c at 200. Both operators accept 300 milliseconds. Both output c. An assertion checking only the value would accept either implementation.

| Source completes | `throttleTrailing(300)` | `waitForSilence(300)` |
| ---: | --- | --- |
| 600 ms | c at 300, complete at 600 | c at 500, complete at 600 |
| 250 ms | c and completion at 300 | c and completion at 250 |

The first arrival sets the throttle deadline. Each arrival restarts the quiet period. Early completion **reverses the delivery order** because debounce releases its pending value immediately while the trailing throttle waits for the deadline. Unsubscribing at 250 would cancel delivery for that reader. Completion and cancellation deserve separate sentences when they have different effects.

## A review checklist for the next operator

| Part of the comment | A useful review question |
| --- | --- |
| Summary | Which observable decision would change if I used the closest alternative? |
| `@param` and `@typeParam` | What is still configurable? Which unit, default or generic role might be misunderstood? |
| `@returns` | Is this a factory, an operator or a stream? Who owns the state? |
| `@throws` | Can construction itself fail? For example, [`displayStep(0)`](https://github.com/hansschenker/rxjs-fp-style/blob/e5b270f4899e442566ae5845e0dcf3600fad96a0/src/display.ts) throws synchronously. A lookup error during a subscription belongs in the stream description. |
| `@example` | Does the example use the public name and show a meaningful choice? |
| Behavioral test | Would exchanging two operators with compatible types cause this test to fail? |

We use three separate checks. The TypeScript language service can show that documentation reaches an imported call. Compiling the example can catch an invalid argument. Only observing delivery and teardown can establish whether the prose matches the run. See the [course lab](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/labs/tsdoc-for-functional-rxjs-operators/README.md) for all three checks.

**Continue with [Currying as a Design Strategy](currying-as-a-design-strategy.md).** What should the hover for `loadThreeAtOnce` say about a fourth request when the first load sends a progress update?

## Sources and scope

- Our [TSDoc convention](https://github.com/hansschenker/rxjs-fp-style/blob/e5b270f4899e442566ae5845e0dcf3600fad96a0/CONTRIBUTING.md), [replay helpers](https://github.com/hansschenker/rxjs-fp-style/blob/e5b270f4899e442566ae5845e0dcf3600fad96a0/src/replay.ts), [timing operators](https://github.com/hansschenker/rxjs-fp-style/blob/e5b270f4899e442566ae5845e0dcf3600fad96a0/src/operators.ts) and [example checks](https://github.com/hansschenker/rxjs-fp-style/blob/e5b270f4899e442566ae5845e0dcf3600fad96a0/test/tsdoc.test.mjs) come from the reviewed `rxjs-fp-style` revision. The naming and checklist are our teaching choices.
- [VS Code TypeScript hover](https://code.visualstudio.com/docs/typescript/typescript-editing#_hover-information) and the TSDoc references for [parameters](https://tsdoc.org/pages/tags/param/), [generic parameters](https://tsdoc.org/pages/tags/typeparam/), [examples](https://tsdoc.org/pages/tags/example/) and [exceptions](https://tsdoc.org/pages/tags/throws/) describe the tooling and notation.
- The RxJS 7.8.2 implementations of [shareReplay](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/shareReplay.ts), [throttle](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/throttle.ts) and [debounceTime](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/debounceTime.ts) supply the behaviors exercised here.

## Essential Statement

> **The operator name communicates intention. The type signature communicates structure. TSDoc communicates behavior.**

[Essential Statement 284 in the glossary](https://github.com/hansschenker/rxjs-cse-glossary/blob/main/ESSENTIAL-STATEMENTS.md#tsdoc-for-functional-rxjs-operators)
