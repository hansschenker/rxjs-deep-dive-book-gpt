# What can the next operator tell apart?

[Book](../README.md) · [What can we change safely?](../journey.md#17--what-can-we-change-safely) · [TypeScript](../src/algebra.ts) · [Demo](../src/algebra-demo.ts) · [Tests](../test/algebra.test.mjs)

*Companion to Chapter 17 · RxJS 7.8.2 · Hans Schenker and ChatGPT (OpenAI), AI co-author*

A programmer moves `take(1)` past a delay. On both runs, the desk display receives ticket A at 30 ms and completes at 30 ms. Even the timestamps match.

A second display in the hall connects at 15 ms. In one run it gets A. In the other it gets B.

**How can moving an operator on the desk’s line change the ticket in the hall?**

Try **03 · Reader lifetime** in the [RxJS Trace Lab](https://github.com/hansschenker/rxjs-deep-dive-book-gpt/raw/refs/heads/main/labs/CF-26-29/RxJS-Trace-Lab.html). Open the downloaded HTML file, set the clock to 15 ms and switch the order of the two operators. Count reader starts before advancing to 20 ms and 25 ms. Compare your prediction with the two timelines on page 7 of [What Happens Next?](../editions/RxJS-What-Happens-Next.pdf).

## A lesson from CSP

Return to the [two buttons at the ticket machine](readiness.md#who-chooses-what-the-printer-does). Imagine that a station can issue either a paper ticket or a digital ticket. One machine offers both buttons. Another decides internally which button will work. Their logs can show the same possible ticket types. Connect a customer who can accept only paper and the difference becomes visible. The second machine can leave the customer waiting.

In [*The Theory and Practice of Concurrency*, §8.1](https://www.cs.ox.ac.uk/ucs/tpc2010.pdf#page=204), A. W. Roscoe asks whether a proposed model of CSP retains enough information to explain a composite process. His example shows what can go wrong when we forget which events a process may refuse. We can ask a similar question about RxJS. **What information will the surrounding workflow need?**

Write `C[ ]` for a workflow with a place to insert a component. The usual term for an equivalence preserved by the allowed operations is *congruence*.

```text
P ≈ Q  implies  C[P] ≈ C[Q]  for every allowed C
```

We choose what counts as an observation and which contexts are allowed before using this rule. One context that tells P and Q apart is enough to disprove a proposed substitution. A single matching run cannot establish the law.

## 1. Completion can become a value

A reader emits A at 10 ms and B at 20 ms, then stays open. Connect at 0 ms. Close any unfinished display at 40 ms. Each run has a fresh reader.

- **P** takes the first ticket and finishes.
- **Q** passes only the ticket at index zero. It keeps listening.

Cover the last column and compare the values on the display. Then put the same second batch, containing just Z, after each selection.

| Selection | Values alone | With the second batch appended by `concat` |
| --- | --- | --- |
| `take(1)` | A | A, Z at 10 ms, then completion |
| `filter((_, i) => i === 0)` | A | A at 10 ms. Z never starts before the display closes. |

The first batch’s **completion** is the second batch’s **start signal**. Removing completion from our description makes it impossible to predict what `concat` will do. If the reader instead completes at 30 ms, both arrangements reach Z, but at different times.

The smallest example involves no tickets at all in the first batch. Both `EMPTY` and `NEVER` deliver zero values. Yet `concat(EMPTY, of('Z'))` delivers Z immediately, while `concat(NEVER, of('Z'))` never reaches Z. This echoes [Hoare’s sequential composition laws](https://www.cs.ox.ac.uk/ucs/hoarebook.pdf#page=179). In CSP, `SKIP ; P = P` and `STOP ; P = STOP`. The analogy concerns when the second part may start. An RxJS subscription to `NEVER` can still be cancelled.

## 2. A matching display can hide a different lifetime

The same reader now feeds a display that waits 20 ms before showing a ticket. In the first arrangement the desk selects A immediately and delays delivery. In the second it delays the readings and selects the first arrival.

| Desk workflow | Reader active | Tickets read | Desk receives |
| --- | --- | --- | --- |
| `take(1), delay(20)` | 0 to 10 ms | A | A and completion at 30 ms |
| `delay(20), take(1)` | 0 to 30 ms | A, B | A and completion at 30 ms |

The clock, values and terminal notification at the desk agree **on this input**. The reader’s lifetime differs. Change one condition at a time.

- **Cancel at 15 ms.** Both displays stay blank. The first reader disconnected at 10 ms. The second disconnects at 15 ms.
- **Replace B with a fault at 20 ms.** The first arrangement still delivers A at 30 ms. The second receives the error immediately at 20 ms and cancels the pending delivery of A.

## 3. A lifetime can become someone else’s value

Restore B. Put default `share()` immediately after the reader, before the two displays split. The reader is an on-demand simulation. Every new source connection starts its schedule again. There is no replay. Hall connects at 15 ms, takes the next ticket directly from the shared reader and leaves.

| Time | Desk takes first, then delays | Desk delays, then takes first |
| --- | --- | --- |
| 0 ms | Desk connects. Reader starts. | Desk connects. Reader starts. |
| 10 ms | A is waiting for delivery. The last reader connection closes. | A is waiting for delivery. The reader stays connected. |
| 15 ms | Hall opens a fresh reader connection. | Hall joins the existing connection. |
| 20 ms | The new reader is still waiting for its first ticket. | **Hall gets B** and leaves. |
| 25 ms | **Hall gets A** and leaves. | Hall has left. |
| 30 ms | Desk gets A and completes. | Desk gets A and completes. The reader disconnects. |

In the first arrangement, Hall receives a **new reading** of A. The source restarted at 15 ms. A live reader that cannot restart would need a different prediction.

The desk’s subscription to the reader can end while the desk is still waiting for its result. That distinction explains the puzzle. The lifetime of one connection changes which value another observer receives.

Use one desk arrangement per run. Hall always uses the last line, connecting at 15 ms.

```ts
const shared$ = reader$.pipe(share())
const takeFirst$ = shared$.pipe(take(1), delay(20))
const delayFirst$ = shared$.pipe(delay(20), take(1))
const hall$ = shared$.pipe(take(1))
```

## 4. A law worth keeping

Can we label two batches separately and then join them? Or must we label the combined sequence? Start with labels that depend only on the ticket ID.

```ts
concat(a$, b$).pipe(map(label))
concat(a$.pipe(map(label)), b$.pipe(map(label)))
```

For two independent, finite, synchronous, successful batches with a single uninterrupted observer and a pure, total, value-only label function, these forms agree on ordered values and completion. Each ticket in A gets exactly one label in order, then each ticket in B does too. An empty batch contributes no labels.

Change the label to `(id, index) => id + index`. For batches containing A and B respectively, mapping after concatenation gives **A0, B1**. Mapping each batch gives **A0, B0**. The second subscription to `map` starts a fresh index. Even a pure function can depend on an input whose meaning changed.

The business question is precise. Should we number tickets across the day or restart numbering for each batch?

### Can the station sort each batch separately?

The desk receives platform numbers **3, 1, 4, 3, 2**. The first three arrive together. Can the desk put those three in order and publish them immediately if the whole display must end up sorted?

| Same sorting function | First three arrivals | On normal completion |
| --- | --- | --- |
| `toArray(), map(quickSort)` | Nothing yet | `[1, 2, 3, 3, 4]` |
| `bufferCount(3), map(quickSort)` | `[1, 3, 4]` | `[2, 3]` |

Read the two batches in order. The 4 comes before the 2. Both batches pass a sorting test on their own, and both copies of 3 survive. The error lies at the join.

**Our rule for ordered values.** For two nonempty finite lists of integers, sorting each list and appending the results agrees with sorting the combined list exactly when `max(A) <= min(B)`. Once each list is sorted, the only adjacent pair left to check is the last element of A and the first of B. If either list is empty, the flattened values agree automatically.

Even when that condition holds, an observer of **time** can distinguish the workflows. A complete batch can arrive before the source finishes. Cancel after the fourth arrival and the batch display keeps its first three numbers, while the whole-input display has received nothing.

Erik Meijer’s [FP101x quicksort example](https://www.youtube.com/watch?v=4KUx8Yqh0Ss&t=592s) supplies the list algorithm. The [batch comparison](https://github.com/hansschenker/functional-programming-101-erik-meijer/blob/4d405db94b7445fe230ca4f0af64666096b287ed/lessons/002/README.md#try-it-in-rxjs) is our extension. Its [RxJS 7.8.2 tests](https://github.com/hansschenker/functional-programming-101-erik-meijer/blob/4d405db94b7445fe230ca4f0af64666096b287ed/lessons/002/sort.mts) check both emission times and cancellation.

## A test for every proposed law

[CF-02](https://github.com/hansschenker/rxjs-cf/blob/d54bdb7ad62a259847ba121440273516c613ffab/docs/CF-02.md#4-consolidated-conditional-laws) gives conditional composition laws. [CF-05](https://github.com/hansschenker/rxjs-cf/blob/d54bdb7ad62a259847ba121440273516c613ffab/docs/CF-05.md#2-semantic-objects-and-an-explicit-observation-contract) names four levels of observation. Use a context that can expose the information each level adds.

| Level | What we compare | A way to reveal a difference |
| --- | --- | --- |
| V · Values | Which observer receives which ordered values, including duplicates | Label both sides of a batch boundary |
| N · Notifications | V plus time, error and completion | Append Z, add a deadline or inject a fault |
| L · Lifetimes | N plus selected intervals of connection and cancellation | Join a shared source during a gap |
| E · Effects | L plus selected calls and external actions | Count ticket reads or [actual print starts](readiness.md#two-workers-or-two-displays) |

CSP also distinguishes [refinement from equivalence](https://www.cs.ox.ac.uk/projects/concurrency-tools/fdr-2.94-html-manual/fdr2manual_5.html). For each allowed input and environment, ask whether every behavior of the implementation is permitted by the specification. Equivalence requires agreement in both directions. To require progress, say what must happen. “At most one ticket” permits silence. “When A arrives at 10 ms and the display stays connected without a fault, show A at 30 ms” excludes silence.

For the Construction Engine, record the **equation**, its **conditions**, the **observations** to preserve and a **counterexample** outside the conditions. Label the evidence as a derivation, an exhaustive check of a finite domain or a set of sample runs.

> A useful law tells us what we may change, what must stay the same and who could tell the difference.

## Verify it

```bash
npm ci
npm run demo:algebra
npm test
```

The [four runs](../src/algebra-demo.ts) print the observations. The [eleven checks](../test/algebra.test.mjs) include all 225 pairs of batches built from A and B with lengths zero through three. That finite check supports the value-only rule in its tested domain. The index example gives a counterexample to the unrestricted rule.

Follow the RxJS 7.8.2 source for [completion in take](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/take.ts#L48-L70), [the predicate in filter](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/filter.ts#L60-L75), [the next subscription in concat](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/concat.ts#L25-L39), [delay](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/delay.ts#L62-L65), [the last disconnection in share](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/share.ts#L181-L209) and [the local index in map](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/map.ts#L47-L59).
