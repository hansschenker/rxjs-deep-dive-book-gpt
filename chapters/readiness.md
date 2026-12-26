# Who decides when the next ticket can be read?

[Book](../README.md) · [When another job arrives](../journey.md#12--when-another-job-arrives) · [TypeScript](../src/readiness.ts) · [Tests](../test/readiness.test.mjs)

*Companion to Chapter 12 · RxJS 7.8.2 · Hans Schenker and ChatGPT (OpenAI), AI co-author*

A station printer takes one second per ticket. Three tickets are available. A comes out at one second, B at two seconds and C at three seconds.

At half a second, **where is C?**

You know the order. You know every finishing time. You still cannot answer the question. C might be waiting in the printer’s software. The station might still have it. That difference matters if we disconnect the printer.

Try [What Happens Next?](../editions/RxJS-What-Happens-Next.pdf) alongside this chapter. [Download the RxJS Trace Lab](https://github.com/hansschenker/rxjs-deep-dive-book-gpt/raw/refs/heads/main/labs/CF-26-29/RxJS-Trace-Lab.html), open it locally and switch between **Queue** and **Pace** at 500 ms. Then choose **Who gets A?** and reverse the order of the two requests.

## The question behind the talk

In [*Taming the Asynchronous Beast with CSP Channels in JavaScript*](https://www.youtube.com/watch?v=r7yWWxdP_nc), Vincenzo Chianese asks [what makes two requests difficult](https://www.youtube.com/watch?v=r7yWWxdP_nc&t=399s). Starting them is easy. Deciding what to do when the replies arrive takes thought. You already met this problem when [Berlin appeared after Bern](01-history-and-evolution.md).

At [11:10](https://www.youtube.com/watch?v=r7yWWxdP_nc&t=670s) a click settles a Promise. A second click cannot settle it again. At [12:55](https://www.youtube.com/watch?v=r7yWWxdP_nc&t=775s) Chianese puts events, data and a single value on common ground. One result can be a sequence of length one. He names both RxJS and Communicating Sequential Processes (CSP) as ways forward. He prefers CSP and [leaves his broader concerns about reactive streams for a private conversation](https://www.youtube.com/watch?v=r7yWWxdP_nc&t=808s).

His [slow consumer](https://www.youtube.com/watch?v=r7yWWxdP_nc&t=1280s) gives us a concrete comparison. The consumer takes one value per second. What keeps the producer from getting too far ahead?

## What does a successful handoff mean?

Consider one producer that waits for each `put` to succeed on an open, unbuffered `js-csp` channel. One worker takes a ticket, prints it, then calls `take` again. Separate three events.

1. The producer **offers** A.
2. The worker **accepts** A. The producer can now offer B.
3. The worker **finishes** A. Only now does this worker ask for another ticket.

Half a second into the run, A is printing and the producer can be waiting with B. The producer cannot get past that handoff to offer C. The waiting process yields control so the JavaScript event loop can continue. This is *backpressure*. The receiver’s readiness constrains how far the sender can advance.

A successful handoff tells the producer that someone took A. For evidence that A actually printed, send a receipt back. If the worker starts a print and immediately takes another ticket, even an unbuffered channel can feed overlapping print jobs.

The details matter. A [fixed buffer](https://github.com/js-csp/js-csp/blob/912a86310a00fd0500e207073b82157f8b460612/doc/basic.md#L77-L108) lets the producer advance while space remains. Dropping and sliding buffers choose which values to lose. An adapter that starts an independent send on every mouse move can accumulate pending sends. The person moving the mouse never waits for a channel.

### Who resumes after the handoff?

Two clerks, Desk and Hall, are waiting for work. One ticket arrives. There are two questions here. **Which clerk can proceed? What will that clerk do with the ticket?**

**CSP** stands for *Communicating Sequential Processes*. In [CSP notation](https://cocotec.io/fdr/manual/cspm/processes.html), `tickets?id → Print(id)` describes a process that can receive a ticket and then behave as `Print(id)`. The [synchronization rules](https://www.cs.ox.ac.uk/projects/concurrency-tools/fdr-2.94-html-manual/fdr2manual_4.html) determine which participants must agree on the event. In the ordinary unbuffered `js-csp` channel below, one put matches one take.

**CPS** stands for *continuation-passing style*. A continuation is the rest of a computation expressed as a function. If a clerk accepts A, that function might label it and send it to the printer. The [Continuation Monad](https://downloads.haskell.org/ghc/9.10.2.20250807/docs/libraries/transformers-0.6.1.1-5a8c/Control-Monad-Trans-Cont.html) gives us a way to compose computations written in this style. In TypeScript, the shape is `type Cont<R, A> = (k: (value: A) => R) => R`. A is the intermediate value, R the answer type.

In this optional example with `js-csp` 1.0.1, `pure` passes a value to the continuation. `bind` inserts a step before the final continuation. Here R is `void`. Each call to `readLabel` registers one take. The channel can supply either a ticket ID or the closed marker.

```js
import csp from 'js-csp'

const pure = value => k => k(value)
const bind = (m, f) => k => m(value => f(value)(k))

const tickets = csp.chan()
const receive = k => csp.takeAsync(tickets, k)
const readLabel = bind(receive, id =>
  pure(id === csp.CLOSED ? 'closed' : 'ticket ' + id)
)

readLabel(label => console.log('Desk', label))
readLabel(label => console.log('Hall', label))
csp.putAsync(tickets, 'A', () => tickets.close())
```

| Order of requests | Desk | Hall |
| --- | --- | --- |
| Desk, Hall | ticket A | closed |
| Hall, Desk | closed | ticket A |

Try swapping just the two calls to `readLabel`. In both runs the code that builds the label is identical. The [channel implementation](https://github.com/js-csp/js-csp/blob/912a86310a00fd0500e207073b82157f8b460612/src/impl/channels.js#L85-L96) matches the waiting requests. The final put callback closes the channel, so the remaining clerk learns that it closed. The observed order belongs to this implementation. The continuation type alone says nothing about who wins, how long to wait or how many times a continuation can be invoked.

Where is the continuation in a generator? After `yield csp.take(tickets)`, the generator remembers where to resume. The [js-csp process runner](https://github.com/js-csp/js-csp/blob/912a86310a00fd0500e207073b82157f8b460612/src/impl/process.js#L86-L111) schedules it and passes the received value to `gen.next`. The generator lets us write the remaining steps in ordinary sequence.

Compare the [two shared displays below](#two-workers-or-two-displays). Both observers can receive A from one RxJS `share()` connection. A value handler also describes what happens next. The Observable protocol adds error and completion notifications, and a Subscription controls the connection’s lifetime.

### Why call it the mother of all monads?

Put two tickets, A and B, in front of **one** clerk. Now we have the reverse of the [two-consumer experiment](https://github.com/hansschenker/rxjs-cf/blob/c616194d8127f3d25ff84bd64b119800ad969a85/docs/CF-29.md#the-two-consumer-experiment). We have one next step and want to know how often it runs.

In [*Your Mouse Is a Database*, p. 73](https://doi.org/10.1145/2160718.2160735), Erik Meijer calls the Continuation Monad the “mother of all monads.” He sets aside exceptions, termination and cancellation to expose the shape of Rx value delivery, `(T → void) → void`. The source receives the work to do with each value.

Why *all*? Try [Dan Piponi’s construction](https://www.schoolofhaskell.com/school/to-infinity-and-beyond/pick-of-the-week/the-mother-of-all-monads) with an ordinary list. Give the batch its next step, `k`. Each ticket can produce a list of results. The batch joins those lists in order.

```ts
const batch = <A>(values: readonly A[]) =>
  <B>(k: (value: A) => readonly B[]) => values.flatMap(value => k(value))

const tickets = batch(['A', 'B'])

tickets(id => ['ticket ' + id])       // ['ticket A', 'ticket B']
tickets(id => id === 'A' ? [id] : []) // ['A']
tickets(id => [id])                   // ['A', 'B']
```

The last line is the clue. Wrapping each ID in a one-element list recovers the original batch. That operation is `pure` for lists.

For **any lawful monad** M, represent a computation `m` of type `M<A>` by the function `k => bind(m, k)`. For each result type B, the next step takes an A and returns an `M<B>`. The whole function has the continuation shape with answer type `M<B>`. Choose B equal to A and supply `pure`. The [right identity law](https://github.com/hansschenker/rxjs-cf/blob/c616194d8127f3d25ff84bd64b119800ad969a85/docs/CF-29.md#what-the-laws-preserve) gives us `bind(m, pure) ≈ m`. Each monad supplies its own rules for continuing through `bind`.

Return to RxJS. Both `EMPTY` and `NEVER` invoke the value handler zero times. [Append one ticket with `concat`](algebra.md#1-completion-can-become-a-value) and only `EMPTY` lets that ticket through. **Completion itself can tell the workflow what to do next.**

### Where is the continuation in pipe()?

In the [Trace Lab](../README.md#what-happens-next), open **04 · Apple Conveyor**. Select **Composition**, then **Activation**, then **Execution**. Watch the order of `filter` and `map` as the display connects and the first reading arrives. Page 9 of the guide shows the three phases together.

The reader offers A, a cancelled ticket X, then B. The display should label only valid tickets. Which part of the workflow knows what to do after a ticket passes inspection?

```ts
import { filter, map, of } from 'rxjs'

const isValid = (id: string) => id !== 'X'
const label = (id: string) => 'ticket ' + id
const tickets$ = of('A', 'X', 'B')
const labels$ = tickets$.pipe(filter(isValid), map(label))

labels$.subscribe(text => console.log(text))
// ticket A
// ticket B
```

**Read forward to build the description.** [Observable.pipe](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Observable.ts#L426-L428) applies the operators in order. The [composition function](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/util/pipe.ts#L83-L95) passes an Observable from one to the next. Writing `map(label)(filter(isValid)(tickets$))` builds the same description. Neither `isValid` nor `label` has run yet.

**Read back from the display to find the continuation.** Call the display’s value handler `k`. At subscription, [map](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/map.ts#L47-L61) gives the preceding stage a receiver that behaves like `id => k(label(id))` for values. [filter](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/filter.ts#L62-L74) adds the condition. When X arrives, the reader continues to B even though X never reaches the label function.

The Continuation Monad’s `bind` receives the remaining work as a function and inserts a step before it. Here `pipe()` uses ordinary function composition. The resemblance to continuations appears in how the connected operators use the downstream receiver. The operator order alone says nothing about whether two print jobs can overlap.

### Who chooses what the printer does?

The station sells paper tickets and digital tickets. A passenger needs paper. Can they insist on it? A log showing that the station has issued both kinds of ticket cannot answer that question.

CSP gives us a **process algebra**. We can describe the behavior of each part, combine the descriptions into a new process and use laws to reason about the result. In the expressions below, `a → P` means that after event a the station behaves like P. Let P print a ticket and Q send a digital ticket.

| Station | What can the passenger choose? |
| --- | --- |
| `(paper → P) □ (digital → Q)` | Either button. The distinct events let the passenger select the outcome. |
| `(buy → P) □ (buy → Q)` | The passenger can buy a ticket. Both alternatives offer the same event. |

Why does the second design lose a choice? Apply the law for a shared initial event from [Hoare, §3.3.1, law 5](https://www.cs.ox.ac.uk/ucs/hoarebook.pdf#page=109).

```text
(buy → P) □ (buy → Q) = buy → (P ⊓ Q)
```

The square means an external choice. The symbol ⊓ means an internal choice. With only a `buy` event, the station can decide how to issue the ticket. To preserve the passenger’s decision in RxJS, keep the selected format in the Action. If both buttons produce the same `buy` Action and no other information survives, no downstream operator can recover which button was pressed.

Hoare also describes [two compatible pipes that compose into another pipe](https://www.cs.ox.ac.uk/ucs/hoarebook.pdf#page=153). We can likewise group several RxJS operators into one reusable operator. [CF-27](https://github.com/hansschenker/rxjs-cf/blob/d54bdb7ad62a259847ba121440273516c613ffab/docs/CF-27.md#composing-a-pipe) tests this with a scale and a sorting rule. It also shows why [a refused handoff](https://github.com/hansschenker/rxjs-cf/blob/d54bdb7ad62a259847ba121440273516c613ffab/docs/CF-27.md#one-joint-event) and a reading discarded by `filter` have different consequences for the next arrival.

## Can the channel slow down a click?

Open Chianese’s [CSP for events](https://codepen.io/XVincentX/pen/beJQRa?editors=1010#0). Click each button three times, dismissing each alert as you go. Predict the counts before you try it.

| What survives between clicks? | Results from three clicks |
| --- | ---: |
| One Promise with one reaction | 1 |
| A listener that creates a fresh Promise on every click | 3 |
| A channel and a consumer that keeps taking | 3 |

Add a fourth button as our RxJS experiment. Connect once to `fromEvent(button, 'click')` and keep the subscription open for three clicks. You get three values. Unsubscribe and the fourth click produces no value for that observer.

Look closely at the third button. The listener calls [`putAsync`](https://github.com/js-csp/js-csp/blob/912a86310a00fd0500e207073b82157f8b460612/doc/basic.md#L20-L38) and returns. If the consumer is busy, the send can remain pending while the listener handles another click. The printer’s producer suspends at [`yield put`](https://github.com/js-csp/js-csp/blob/912a86310a00fd0500e207073b82157f8b460612/doc/basic.md#L164-L174). It must finish that handoff before it can offer the next ticket.

**To find where backpressure acts, ask who has to wait before sending again.**

## Two RxJS workflows with identical receipts

Our printer is a teaching example. An on-demand reader supplies one ticket immediately and completes. Each print is a Branch that sends a receipt and completes one second after it starts. We can choose when to ask for another ticket.

| What we measure | Read all three and queue | Read one after each print |
| --- | --- | --- |
| Read A, B, C | 0 s, 0 s, 0 s | 0 s, 1 s, 2 s |
| Start A, B, C | 0 s, 1 s, 2 s | 0 s, 1 s, 2 s |
| Finish A, B, C | 1 s, 2 s, 3 s | 1 s, 2 s, 3 s |
| At 0.5 s | B and C wait in the queue | B and C remain unread |
| Disconnect at 1.5 s | C was read and never starts | C was never requested |

In both runs `concatMap` allows one active print. When B arrives during A, it can wait in memory. With sustained arrivals faster than completions, that queue can grow without bound. The standard RxJS [Observer](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/types.ts#L192-L216) has no signal for “I can accept one more”. Synchronous work inside `next` can delay its caller. A returned Promise supplies no automatic acknowledgement of asynchronous work.

**A concurrency limit tells you how many jobs may run. It says nothing about how many jobs are waiting.**

### Move one operator

Both descriptions stay idle until we connect. `defer` calls `readOne` on each subscription. `repeat(3)` runs the part above it three times in total. Which completion does it see?

```ts
const queued$ = defer(readOne).pipe(
  repeat(3),
  concatMap(print)
)

const paced$ = defer(readOne).pipe(
  concatMap(print),
  repeat(3)
)
```

The first Loop repeats **read**. The second repeats **read and print**. In the second, the reader has completed and the print Branch must also complete before the next read. Move the receipt to 200 ms and leave completion at 1,000 ms. B still waits until 1,000 ms. An error ends the Loop. Closing the connection tears down the active timer and prevents further reads. A physical printer needs its own cancellation support.

The second workflow waits even to request B. The CSP sender could already be holding B. Both arrangements can keep this printer busy while assigning responsibility for waiting differently. Pacing the reads requires a source that cooperates. Reconnecting to a live keyboard cannot recover the keys pressed while nobody was listening.

## Two workers or two displays?

In the [two-consumer demonstration](https://www.youtube.com/watch?v=r7yWWxdP_nc&t=1386s), one successful take removes the value from the channel. If two ticket clerks compete for work, one should get A. If a desk display and a hall display show receipts, both should see A.

Now connect both displays before a single ticket arrives. Each call to the printer starts work on subscription. Count starts before looking at the displays.

| Workflow | Ticket source connections | Print starts | Receipts seen |
| --- | ---: | ---: | --- |
| `tickets$.pipe(share(), concatMap(print))` | 1 | 2 | Both see A |
| `tickets$.pipe(concatMap(print), share())` | 1 | 1 | Both see A |

In the first row each display runs its own printing workflow. In the second they share the print and each receives its result. The last display leaving an unfinished shared print disconnects it. A real station where printing must continue after every display closes needs a separate owner for that work.

The two models offer several distribution choices. For example, `js-csp` has an explicit [multicast operation](https://github.com/js-csp/js-csp/blob/912a86310a00fd0500e207073b82157f8b460612/doc/advanced.md#L261-L277). In RxJS a single `mergeMap(print, 2)` workflow can start one Branch per ticket with up to two active prints. Extra tickets can still queue. That limit supplies neither named workers nor a readiness signal to the producer.

### One print, two communication channels

Both displays connect to `shareReceipts`. A arrives at 10 ms. At 100 ms the desk disconnects. Does the hall still receive A at 1,010 ms?

**Yes.** One print is running. Each display has its own connection to the result. We can picture each connection as a *communication channel*. The Observable describes how to open it. Subscribing connects the observer. The returned Subscription lets the consumer close that connection.

| Time | Desk | Hall |
| --- | --- | --- |
| 0 ms | Connects | Connects |
| 100 ms | Unsubscribes silently | Stays connected |
| 1,010 ms | Receives nothing | Receives `next('A')`, then `complete()` |

One channel can carry three kinds of notification. It can deliver zero or more values through `next`. If `error` or `complete` arrives, it is the last notification on that connection. The desk closes its connection early. Calling `unsubscribe()` delivers neither `complete` nor `error` to its observer.

The [RxJS 7.8.2 description of `catchError`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/catchError.ts#L14-L25) also uses “error channel” to single out one kind of notification. All three follow [one protocol](https://github.com/hansschenker/rxjs-cf/blob/bdac564c3356bd0aeef59228be26dce0e2092fc3/docs/CF-16.md#the-communication-protocol) and share one lifetime per subscription. Unlike the unbuffered handoff above, a delivery of `next` needs no matching `take`. The hall connects once and can receive every subsequent receipt while connected.

### One transducer, two ways to deliver

At [27:50](https://www.youtube.com/watch?v=r7yWWxdP_nc&t=1670s), Chianese mentions transducers. Can the very same function transform values for a channel and an Observable? Try a rule from [Hans’s transducers-ts example](https://github.com/hansschenker/transducers-ts/blob/0ec983e12c78ee564e5c2390ac6a4e2f931008e9/README.md#L55-L126). Triple each number, retain the even results and stop after two matches.

Offer 1, 2, 3, 4, 5. The two matches are **6 and 12**. Now connect two consumers before offering 1. How many numbers will each receive?

| Arrangement | Desk | Hall |
| --- | --- | --- |
| One ordinary buffered channel. Desk requests one value first, then Hall requests one. | 6 | 12 |
| One RxJS execution shared after the transformation. Both displays stay connected. | 6, 12 | 6, 12 |

A [transducer](https://clojure.org/reference/transducers) takes a reducing function and returns another reducing function. In this example the same rule wraps two different destinations. One adds a result to a channel buffer. The other sends a notification to a connected observer. The choice of destination and distribution policy explains the table.

This optional example uses `js-csp` 1.0.1, RxJS 7.8.2 and a local build of [transducers-ts](https://github.com/hansschenker/transducers-ts/blob/0ec983e12c78ee564e5c2390ac6a4e2f931008e9/package.json). It leaves the book’s dependencies unchanged.

```js
import csp from 'js-csp'
import { Subject, share } from 'rxjs'
import { composeT, mapT, filterT, takeT } from 'transducers-ts'
import { transduce } from 'transducers-ts/rxjs'

const firstTwoEvenTriples = composeT(
  mapT(n => n * 3),
  filterT(n => n % 2 === 0),
  takeT(2)
)

const channel = csp.chan(2, firstTwoEvenTriples)
csp.takeAsync(channel, n => console.log('Channel desk', n))
csp.takeAsync(channel, n => console.log('Channel hall', n))

const input$ = new Subject()
const results$ = input$.pipe(transduce(firstTwoEvenTriples), share())
results$.subscribe(n => console.log('RxJS desk', n))
results$.subscribe(n => console.log('RxJS hall', n))

for (const n of [1, 2, 3, 4, 5]) {
  csp.putAsync(channel, n)
  input$.next(n)
}
```

Follow the fourth input. After passing 12, `takeT(2)` signals `Reduced`. [js-csp closes the channel](https://github.com/js-csp/js-csp/blob/912a86310a00fd0500e207073b82157f8b460612/src/impl/channels.js#L61-L76) and rejects the next put. The [RxJS adapter](https://github.com/hansschenker/transducers-ts/blob/0ec983e12c78ee564e5c2390ac6a4e2f931008e9/src/rxjs/index.ts#L19-L95) completes the shared result and disconnects from the input. The Subject can still produce 5 for other consumers. Each host creates its own counter from the same description.

[RxJS 4 documented a built-in transduce method](https://github.com/Reactive-Extensions/RxJS/blob/master/doc/api/core/operators/transduce.md). In RxJS 7.8.2 the example imports an adapter. In [js-csp, a channel with a transducer requires a buffer](https://github.com/js-csp/js-csp/blob/912a86310a00fd0500e207073b82157f8b460612/doc/basic.md#L112-L131).

For a [Chapter 17](algebra.md) challenge, change the count to zero on a source that never emits or completes. [Native take(0)](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/take.ts#L48-L52) completes without connecting. [This adapter with takeT(0)](https://github.com/hansschenker/transducers-ts/blob/0ec983e12c78ee564e5c2390ac6a4e2f931008e9/README.md#L184-L188) waits for an input step to request termination. Both produce zero values. Only one immediately releases a waiting `concat`.

## What does a small API buy us?

Watch Chianese [build a join](https://www.youtube.com/watch?v=r7yWWxdP_nc&t=1481s) before he [compares API sizes](https://www.youtube.com/watch?v=r7yWWxdP_nc&t=1610s). A small set of primitives lets him express a new coordination rule. When we already know the rule, a familiar name can spare the reader the work of reconstructing it.

For example, take three finite lookups, each delivering one result. To obtain all three results in input order after they finish, [Chapter 1 uses `forkJoin`](01-history-and-evolution.md#when-does-the-second-lookup-start). To compare any hand-built join with it, try an empty lookup, a failure and a lookup that never completes. A successful run alone leaves those policies open.

Try one more test with [Chianese’s published follow-up](https://github.com/XVincentX/vncz/blob/c05cb74a57c25fce471b42433f7fa11a37221c2a/_posts/2016-09-25-csp-async.markdown). Start A, B and C together. Let their single results reach the channel in the order B, C, A. His collector appends each result as it arrives, giving `[B, C, A]`. The corresponding `forkJoin([a$, b$, c$])` gives `[A, B, C]`. To preserve input order in the channel version, send each result with its input index and write to that position. The tasks can still finish in any order.

Before choosing a tool, ask two questions. **Who decides when another ticket may enter? Who should receive it?** Then test a third. **When the last display closes, what should still be running?**

### Verify it

Run `npm ci` once, then `npm run demo:readiness` and `npm test`. The [demo](../src/readiness-demo.ts) runs the two RxJS comparisons on virtual clocks. The [tests](../test/readiness.test.mjs) check reads, Branch subscriptions, receipts, errors and early disconnection. The channel trace above follows the talk and the [documented handoff rules](https://github.com/js-csp/js-csp/blob/912a86310a00fd0500e207073b82157f8b460612/doc/basic.md#L8-L36).

For RxJS 7.8.2, follow [`concatMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/concatMap.ts) to the [decision to start or enqueue](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeInternals.ts#L31-L54). Then locate the [completion that triggers another subscription](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/repeat.ts#L145-L170) and the [last disconnection in `share`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/share.ts#L181-L209).
