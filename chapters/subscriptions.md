# The algebra of subscriptions

[Book](../README.md) · [Who owns the work?](../journey.md#13--who-owns-the-work) · [TypeScript](../src/subscriptions.ts) · [Demo](../src/subscriptions-demo.ts) · [Tests](../test/subscriptions.test.mjs)

*Companion to Chapter 13 · RxJS 7.8.2 · Hans Schenker, author and teaching direction · ChatGPT (OpenAI), AI co-author*

Two displays show earthquake reports. A map and a list both show Q1. You close the map. A moment later the list shows Q2.

**How many connections to the reporting service were open before you closed the map?**

In [Chapter 3](03-rx-net.md#complexify--who-chooses-the-callback) we derived the Observer’s three methods and gave the reader a way to leave. In [Erik Meijer’s lecture on subscriptions](https://www.youtube.com/watch?v=TxahXwv7GMM&list=PLMhMDErmC1TdBMxd3KnRfYiBV2ELvLyxN&index=30&t=38s), the earthquake example raises the next question. When a reader leaves, what else should stop?

## Experiment 1 · Count the connections

Connect both displays at 0 ms. Our simulated feed sends Q1 at 10 ms and Q2 at 20 ms, then stays open. Close the map at 15 ms and the list at 25 ms. Neither display receives a completion notification when we close it.

| What we observe | Private feed per display | One feed shared with `share()` |
| --- | --- | --- |
| Map | Q1 | Q1 |
| List | Q1, Q2 | Q1, Q2 |
| Feed connections opened at 0 ms | Two | One |
| At 15 ms | The map’s feed closes | The list keeps the feed open |
| At 25 ms | The list’s feed closes | The last reader leaves and the feed closes |

The reports alone cannot answer the opening question. Count connections **upstream of the sharing point**. A counter on each display records two readers in either arrangement. [Our experiment](../src/subscriptions.ts) places the counter before `share()` and uses its default settings.

Meijer contrasts a private sequence of random numbers with a live mouse. Registering a listener changes the browser’s listener list. It does nothing to start the mouse moving. A better question than “Did subscribing have a side effect?” is **“Which producer, if any, did this connection start?”** Even releasing the last listener leaves the physical mouse free to move.

### A detail worth checking in the Scala example

At [2:05](https://www.youtube.com/watch?v=TxahXwv7GMM&t=125s) Meijer describes a separate USGS request for each subscription. The [course repository at revision 312ae41](https://github.com/headinthebox/CourseraCodeSamplesReactiveProgramming/tree/312ae41b44f6c4519b8bb1a048a88ee05149c7d0) lets us distinguish two ways of obtaining those requests.

[EarthQuakes.quakes()](https://github.com/headinthebox/CourseraCodeSamplesReactiveProgramming/blob/312ae41b44f6c4519b8bb1a048a88ee05149c7d0/src/test/scala/coursera/rx/EarthQuakes.scala#L12-L16) calls [Usgs.apply()](https://github.com/headinthebox/CourseraCodeSamplesReactiveProgramming/blob/312ae41b44f6c4519b8bb1a048a88ee05149c7d0/src/test/scala/coursera/usgs/Usgs.scala#L11-L31). That method creates an `AsyncSubject`, calls Retrofit’s `get` and returns a sequence derived from the subject. The request starts when the method runs.

| Reader code | Requests started | When |
| --- | ---: | --- |
| Call `quakes()` once and connect twice to its result | 1 | At the call |
| Call `quakes()` separately for each display | 2 | At the two calls |
| In RxJS, connect twice to `defer(request)`, where each call to `request` starts fresh work | 2 | At the two subscriptions |

The distinction is visible even with **zero readers**. Calling the Scala method already initiates a request. Constructing `defer(request)` waits. Our [local check](../test/subscriptions.test.mjs) models the factory and the saved response without contacting USGS. It makes no assumption about which revision appeared on screen.

**Why an AsyncSubject?** In [From Promises to Subjects](subjects.md#experiment-2--move-cranberry-one-step-earlier), move a reader across the moment of completion. Compare what the reader sees when the request succeeds with what happens when it fails.

## Experiment 2 · What happens to A when B arrives?

A panel has an open subscription A. A second subscription B comes along. The panel later closes. Predict **when A closes** before reading the table.

Meijer calls these three arrangements an [algebra of subscriptions](https://www.youtube.com/watch?v=TxahXwv7GMM&t=355s). We can combine small handles into another handle. The result still answers the same two questions. Is it closed? What happens if I close it?

| Arrangement | When B arrives | When the panel closes | Who still needs to close A? |
| --- | --- | --- | --- |
| Composite | Keep A and add B | Close A and B | Nobody |
| Multiple assignment | Detach A and keep B | Close B | Whoever took responsibility for A |
| Serial | Close A and keep B | Close B | Nobody |

Assume distinct open children and no independent endings. **Multiple assignment changes responsibility without ending A.** If A was drawing on the map, it can keep drawing. Losing the last handle to A can leave work running with no convenient way to stop it.

The [Scala examples](https://github.com/headinthebox/CourseraCodeSamplesReactiveProgramming/blob/312ae41b44f6c4519b8bb1a048a88ee05149c7d0/src/test/scala/coursera/rx/Subscriptions.scala#L35-L78) use Apple, Banana and Cranberry to demonstrate grouping, reassignment and a late addition. Meijer describes [serial replacement at 9:29](https://www.youtube.com/watch?v=TxahXwv7GMM&t=569s). In RxJS 7.8.2, `Subscription` supports grouping directly. We can reproduce the other two decisions with its public operations. Begin each row with a fresh `owner` that already holds A.

| Policy | Operations for B in this experiment |
| --- | --- |
| Composite | `owner.add(b)` |
| Multiple assignment | Call `owner.remove(a)`, then `owner.add(b)` |
| Serial | Call `a.unsubscribe()`, then `owner.add(b)` |

These are individual steps in our experiment. The Scala class names describe the policies. RxJS needs no extra classes here. Closing A automatically detaches it from its parent. Removing A by itself leaves it open.

### Two rules that survive composition

1. **Closing is idempotent.** Close the same owner twice. The second call repeats none of its cleanup. In RxJS, `closed` records the final state. It cannot tell us whether completion, failure or a reader’s decision brought us there.
2. **A closed owner releases a new child immediately.** Add an open C after closing the owner. C closes during `add`. No future call to `unsubscribe()` is required.

Repeat the second rule with another group in place of C. Its attached children close too. This is why an operator can hand its caller one subscription even when it manages several connections.

### Which reader gets to stop the work?

Here is a consequence we can derive in RxJS. Attach one alarm subscription to both a view and a login session with `add`. The alarm must stop if the view closes **or** the session ends. Compare that with our two displays sharing one feed.

| Arrangement | First closes at 15 ms, second at 25 ms | Rule |
| --- | --- | --- |
| One child attached to two parents | The first parent closes the child at 15 ms | Earlier of the two times |
| Two readers of a default `share()` connection | The last reader releases the feed at 25 ms | Later of the two times |

Here both connections begin at 0 ms, nobody rejoins, and the work never ends on its own. Under those conditions, the two closing times are `min(15, 25)` and `max(15, 25)`. **Choose the first rule when either owner can revoke permission. Choose the second when either reader can keep the work useful.**

### Where the serial rule appears in an operator

Change the selected region from A to B after 10 ms. Each region needs 20 ms for a report. We want only the latest region’s report. [RxJS 7.8.2’s `switchMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/switchMap.ts#L92-L127) unsubscribes the active Branch before it calls the projection for the new region. This is the **serial replacement** part of its behavior. A queue would instead let A finish first.

At 12 ms, try two different endings.

| What happens at 12 ms? | When does B close? | What reaches the display? |
| --- | --- | --- |
| The region selector completes | 30 ms | B’s report and completion at 30 ms |
| The display unsubscribes from the result | 12 ms | Nothing |

The selector has no more regions to offer in the first run. B still has a report to deliver. In the second run the reader has left. The [two tests](../test/subscriptions.test.mjs) check the Branch lifetimes as well as the reports. Closing a Branch stops delivery through that connection. An external request stops only if its adapter can cancel it and does so.

## Experiment 3 · Can cleanup arrive too late?

Why would anyone add cleanup to an owner that has already closed? Imagine that the first report is available immediately. The display wants exactly one report. Can it finish **before the source returns its cleanup function**?

```ts
import { Observable, take } from 'rxjs'

const report$ = new Observable<string>(reader => {
  reader.next('Q1')
  console.log('source closed = ' + reader.closed)
  return () => console.log('release')
})

report$.pipe(take(1)).subscribe({
  next: value => console.log(value),
  complete: () => console.log('complete')
})
console.log('subscribe returned')
```

Read the log in order. **Q1 → complete → source closed = true → release → subscribe returned.**

The call to `next` gives [`take(1)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/take.ts#L47-L72) everything it needs. It completes the display, and [the Subscriber releases its connections](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Subscriber.ts#L104-L130). Execution resumes inside the source. Only now can the source return its cleanup function.

[`Observable.subscribe`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Observable.ts#L205-L230) adds that function to the already closed subscriber. [`Subscription.add`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Subscription.ts#L115-L138) runs it immediately. The rule Meijer illustrates with a late Cranberry handles a real ordering problem, even on a single synchronous call stack.

## Essential Statements

1. **An Observable describes what a reader can receive. A Subscription gives that reader a way to leave.**
2. **Grouping, detaching and replacing decide which connections will close together and which can continue independently.**
3. **To learn who owns the work, record when it starts and stops. Two readers can receive identical reports while using different numbers of connections.**

## Verify it

From the book directory, run the following commands. The demo uses a virtual clock for the feeds and synchronous calls for the ownership and cleanup experiments.

```bash
npm ci
npm run demo:subscriptions
node --test test/subscriptions.test.mjs
```

Try moving the map’s departure from 15 ms to 5 ms. Which display still receives Q1? Will the shared feed open twice? Check the upstream log before changing the expectations.

**Further reading** · [Meijer on idempotence](https://www.youtube.com/watch?v=TxahXwv7GMM&t=422s) · [Late additions and reassignment](https://www.youtube.com/watch?v=TxahXwv7GMM&t=504s) · [RxJS parent removal and teardown](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Subscription.ts#L47-L115) · [Detaching a child](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Subscription.ts#L187-L195) · [Reference counting in share](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/share.ts#L142-L207) · [How a lifetime becomes visible to a second reader](algebra.md#3-a-lifetime-can-become-someone-elses-value)
