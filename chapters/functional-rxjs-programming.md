# Functional RxJS Programming

[Book](../README.md) · [Chapter 9](../journey.md#9--find-an-operator-by-intention) · [Implementation](../src/functional-rxjs-programming.ts) · [Demo](../src/functional-rxjs-programming-demo.ts) · [Tests](../test/functional-rxjs-programming.test.mjs) · [Course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/functional-rxjs-programming.md#worksheet)

*Companion to Chapters 9 and 16 · RxJS 7.8.2 · Hans Schenker, author and teaching direction · ChatGPT (OpenAI), AI co-author*

## Intuition · What should a reader know from the name?

The station has two displays. The occupancy display needs the latest count while someone is watching. The message display should remember up to ten messages, even if the attendant closes the view for a minute. Both use replay. Which connection should survive an empty room?

```ts
replayWhileObserved(1)
replayKeepConnected(10)
```

The names tell a maintainer what happens when the last reader leaves an active source. The numbers tell us how much history each display needs. Changing 10 to 20 keeps the lifetime decision intact. Changing `replayKeepConnected` to `replayWhileObserved` changes who can stop the work.

This is the payoff for the extra work of building a small vocabulary. We decide what a policy means, implement it once and test its consequences. The next workflow can express that choice in a single call.

## Specification · Five levels of construction

These are five design responsibilities. They help us move from an application requirement to an executable description. They are our teaching model for working with RxJS 7.8.2.

| Level | Responsibility | Example | What can we verify here? |
| --- | --- | --- | --- |
| 1. Pure functions | Define business rules | `update(state, action)` | A departure from an empty station leaves the count at zero. |
| 2. Configuration functions | Define behavioral decisions | `shareReplayRefCount(true)` | The result is a record with `refCount` set to true. |
| 3. Curried operator factories | Assemble policies incrementally | `shareReplayWith(true)` | The lifetime is fixed. Capacity is still open. |
| 4. Named OperatorFunctions | Expose reusable behaviors | `replayWhileObserved(1)` | The operator accepts a source. The last early departure disconnects it. |
| 5. Reactive pipelines | Describe application workflows | `actions$.pipe(accumulateState(0), suppressUnchanged(), replayWhileObserved(1))` | Two readers share the same count and a late reader gets the latest value. |

A function can play more than one role. Configuration builders are also pure. The distinction is what they produce. `update` calculates a domain value. `shareReplayRefCount` describes a choice. The five levels need no class hierarchy or fixed number of wrappers.

### Follow a decision through the levels

The [configuration chapter](configuration-composition.md) gives us the two setting functions and the curried factory. We can give the partially applied functions names before we know the required capacities.

```ts
const replayWhileObserved = shareReplayWith(true)
const replayKeepConnected = shareReplayWith(false)
```

`replayWhileObserved` is still a factory. `replayWhileObserved(1)` is a ready operator. Applying that operator to a source produces an Observable. Two readers share an execution by subscribing to **the same resulting Observable**.

Our naming rule is **Operator name = behavior + selected policy**. The arguments carry the remaining parameters. Consider the following translations, implemented in [the replay helpers](../src/configuration-composition.ts) and [the station example](../src/functional-rxjs-programming.ts).

| RxJS 7.8.2 expression | Our proposed spelling | Choice fixed by the name |
| --- | --- | --- |
| `shareReplay({ bufferSize: 1, refCount: true })` | `replayWhileObserved(1)` | Disconnect an active source at zero readers |
| `shareReplay({ bufferSize: 10, refCount: false })` | `replayKeepConnected(10)` | Keep an active connection across gaps |
| `throttleTime(300, asyncScheduler, { leading: true, trailing: false })` | `throttleLeading(300)` | Send the first value immediately |
| `throttleTime(300, asyncScheduler, { leading: false, trailing: true })` | `throttleTrailing(300)` | Release the latest pending value at the end of the interval |
| `throttleTime(300, asyncScheduler, { leading: true, trailing: true })` | `throttleLeadingAndTrailing(300)` | Send the first and, if another arrived, the latest pending value |

The new names are local TypeScript functions. The library still implements the timing, subscription and teardown behavior. An application can keep ordinary single-call syntax while using currying to construct its vocabulary.

## Three workflows for one station

The station uses four more local names. Each has a specific contract that we can test against the underlying library.

| Local expression | RxJS construction | What to watch for |
| --- | --- | --- |
| `accumulateState(initialModel)` | `pipe(scan(update, initialModel), startWith(initialModel))` | The opening count appears before the first action. |
| `suppressUnchanged()` | `distinctUntilChanged()` | Only adjacent equal values are suppressed. |
| `waitForSilence(300)` | `debounceTime(300)` | Each arrival restarts the wait. Completion releases a pending value early. |
| `searchLatest()` | `switchMap(lookup)` | The previous lookup loses its subscription when the next accepted term arrives. |

### State · Who remembers the count?

A person enters or leaves. A reset empties the station. The pure update function clamps departures at zero. The application assumes a nonnegative starting count.

```ts
function update(state: number, action: 'enter' | 'leave' | 'reset') {
  switch (action) {
    case 'enter': return state + 1
    case 'leave': return Math.max(0, state - 1)
    case 'reset': return 0
  }
}
```

We fix that rule with `const accumulateState = accumulateWith(update)`. Inside the factory, `pipe(scan(rule, opening), startWith(opening))` produces a reusable operator. The initial value appears immediately because of `startWith`.

```ts
const state$ = actions$.pipe(
  accumulateState(initialModel),
  suppressUnchanged(),
  replayWhileObserved(1)
)
```

For the sequence `enter, enter, leave, reset, reset`, the first display sees **0, 1, 2, 1, 0**. The final reset produces no change. A second display joining after the second arrival gets 2 immediately. If all readers leave before completion, a later group starts with a fresh calculation. If the count must remain authoritative while nobody is watching, give the calculation a longer-lived owner or supply a current snapshot when reconnecting.

### History · Who stops the work?

```ts
const history$ = messages$.pipe(
  takeUntil(sessionClosed$),
  replayKeepConnected(10)
)
```

The first subscription opens the connection. A sees a at 1 ms and leaves at 2 ms. The feed still receives b and c. When B joins at 6 ms, it receives a, b and c together, then d live at 7 ms. A session-close **emission** at 8 ms releases the source and completes B.

Putting `takeUntil` upstream lets the session stop the shared work even when no view is open. Merely completing the control stream without a value does not trigger `takeUntil`. Successful completion retains the replayed history in this example. A new session should construct its own history Observable. Closing the connection alone does not erase the cache.

### Search · Latest relative to which input?

The application supplies a lookup function. `const searchLatest = latestWith(lookup)` prepares a factory that uses `switchMap`. Keeping the dependency explicit lets the tests supply a controllable lookup.

```ts
const searchResults$ = searchTerms$.pipe(
  waitForSilence(300),
  suppressUnchanged(),
  searchLatest(),
  replayWhileObserved(1)
)
```

| Virtual time | What happens |
| ---: | --- |
| 0 ms | The user types B. |
| 100 ms | Bern replaces the pending B. |
| 400 ms | Bern has been quiet for 300 ms. Its lookup starts. |
| 500 ms | The user types Basel. Bern is still active. |
| 800 ms | Basel reaches `searchLatest()`. RxJS unsubscribes from any active Bern lookup and starts Basel. |
| 900 ms | Basel returns. |

When Bern takes 500 ms, only Basel reaches the reader. When Bern takes 200 ms, the reader also sees Bern at 600 ms. **Latest means latest distinct term accepted by this stage.** An application that must invalidate old work on every keystroke needs to move cancellation to the raw input boundary. Renaming the existing pipeline cannot provide that guarantee.

The sample uses cancellable test Observables. Unsubscribing from a real request stops physical work only if its adapter implements that teardown. A lookup error terminates this example. A search box that must stay usable after a failed request can handle the failure inside the lookup branch.

## Verification · What earns a new name?

Run the experiment from the book root with Node.js 22 or later.

```bash
npm ci
npm run demo:functional
npm test
```

The [tests](../test/functional-rxjs-programming.test.mjs) compare 364 short action histories to an independent counter model. They verify both reader and source lifetimes, the ten-message limit, search cancellation and error handling. With a burst a, b, c at 0, 100 and 200 ms, the leading policy emits a at 0 ms, the trailing policy emits c at 300 ms, and the combined policy emits both. A single a produces no duplicate.

A new name is useful when a reader can predict a consequence and a test can disprove the prediction. If a wrapper only repeats a familiar operation, consider keeping the native name. `suppressUnchanged()` uses adjacent default equality here. A stream of objects may require an explicit comparison rule. Choose that rule before promising what “unchanged” means.

## Sources and interpretation

- [Curried RxJS OperatorFunctions](curried-operator-functions.md), [Configuration Composition and Operator Composition](configuration-composition.md) and [Composable Behaviors](composable-behaviors.md) develop the ideas behind the five levels.
- [Functional account example in rxjs-curried](https://github.com/hansschenker/rxjs-curried/blob/b01372f5d1e9f054c5cc32792d9e2cbd1cbd881b/examples/functional/account.ts) demonstrates the same separation of rules, operators and input wiring. This chapter runs directly on RxJS 7.8.2.
- Versioned RxJS implementations for [replay](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/shareReplay.ts#L155-L172), [throttling](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/throttle.ts), [debouncing](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/debounceTime.ts) and [switching](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/switchMap.ts) establish the underlying behavior.

**Continue with [TSDoc for Functional RxJS Operators](tsdoc-for-functional-rxjs-operators.md).** Which sentence tells a new reader what the replay name promises? Test it by closing the last display.

## Essential Statements

> **Functional programming moves complexity into the construction of reusable abstractions so that application programming becomes simpler and more expressive.**

> **A well-designed operator name communicates the behavioral decisions already made. Its arguments communicate the decisions still open.**

> **The ultimate goal of functional RxJS programming is to describe reactive behavior by composing explicitly named, independently verifiable behaviors.**

[Read the three statements in the glossary](https://github.com/hansschenker/rxjs-cse-glossary/blob/main/ESSENTIAL-STATEMENTS.md#functional-rxjs-programming)
