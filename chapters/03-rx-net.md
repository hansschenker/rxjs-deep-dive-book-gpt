# 3. How Rx.NET influenced RxJS

[RxJS Deep Dive](../README.md) · [Previous chapter](02-linq.md) · [Next chapter](04-first-principles.md)

## Who makes the next move?

Our recorded log is a comfortable place to work. We can pause halfway through it, inspect a value and decide when to ask for another. Now put the traveller back in front of the keyboard. The traveller determines when to make the next edit. The program has to be ready.

Try this with two people. One holds the four query cards. In the first round the reader says “next” before receiving each card. In the second round the reader gives the holder a desk address. The holder delivers cards there whenever they become available. The reader can withdraw the address.

In the first round the request moves from reader to holder and an item comes back. In the second round a connection is established once, then items travel to the reader. **The direction of initiative changes.** The order printed on the cards can stay exactly the same.

### The insight behind the interfaces

Erik Meijer’s account of duality makes this relationship precise by examining the roles played by the two sides of an interaction. On the pull side an enumerable supplies an enumerator. The caller advances it and reads the current item. On the push side an observable accepts an observer that knows how to receive an item, a failure or the end of the sequence.

A useful consequence is easy to overlook. Both sides give the consumer a way to stop participating. Reversing who delivers the next value does not deprive the reader of the ability to leave.

The card exercise illustrates initiative. Speed is a separate question. Yesterday’s four edits can be pushed synchronously, as we saw in Chapter 2. A live keyboard typically produces events later. Both can obey the same push protocol.

**Read the argument** · [Meijer, Subject/Observer is Dual to Iterator](https://csl.stanford.edu/~christos/pldi2010.fit/meijer.duality.pdf) · [Introduction to Rx.NET, Key Types](https://introtorx.com/chapters/key-types)

## One connection, several possible endings

In [exercise 1 of the Microsoft lab](https://download.microsoft.com/download/1/6/1/161ABC6D-2CBB-4BFF-B9D8-D28B799FA8D8/Rx%20HOL%20JavaScript.pdf#page=2), the authors explicitly model the JavaScript objects on the two .NET 4 interfaces. Here is how their responsibilities appear in today’s RxJS.

| Responsibility | .NET | RxJS 7.8.2 |
| --- | --- | --- |
| Describe a source that can be observed | `IObservable<T>` | `Observable<T>` |
| Receive its notifications | `IObserver<T>` | `Observer<T>` |
| Connect a consumer | `Subscribe` | `subscribe` |
| Deliver one item | `OnNext` | `next` |
| Report normal completion | `OnCompleted` | `complete` |
| Report a failure | `OnError` | `error` |
| Release the connection | `IDisposable.Dispose` | `Subscription.unsubscribe` |

A well-behaved subscription receives zero or more values. If a terminal notification arrives, it is either completion or error. Nothing follows it on that subscription. A live subscription can also stay open indefinitely.

### Follow the same edit through two connections

Place `take(2)` after a filter, as we did in the previous chapter. The second useful edit reaches the display. From the display’s point of view the job has finished successfully. It receives completion. Looking towards the source, we see something else. The filter’s connection to the source is released because no more edits are required.

Now imagine the user closes the page after just one useful edit. The view explicitly unsubscribes. That consumer receives no synthetic completion message. Cleanup can still run.

These observations are compatible. Completion and cancellation tell us different things about different connections. When drawing a workflow, label the connection whose end you are describing.

**Reference** · [Observable subscription in RxJS 7.8.2](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Observable.ts) · [Reactive Extensions for .NET](https://dotnet.github.io/reactive/)

## What did Throttle mean?

The timed [Rx.NET Throttle](https://learn.microsoft.com/en-us/previous-versions/dotnet/reactive-extensions/hh229400%28v%3Dvs.103%29) restarts its wait whenever another value arrives. The early Microsoft JavaScript lab carried both the rule and the name into its typing example. Someone translating the example might naturally reach for `throttleTime`. Before opening the API reference, let us settle the question with an experiment.

The text changes four times. The source completes at 500 ms. Set the interval to 100 ms. We want the latest edit once a full interval has passed without another edit.

| Edit time | Text | Waiting for quiet | Passing the first edit, then waiting |
| --- | --- | --- | --- |
| 0 ms | B | Plan B for 100. | Pass B. Close the gate until 100. |
| 40 ms | Be | Replace B. Plan Be for 140. | Gate closed. |
| 90 ms | Ber | Replace Be. Plan Ber for 190. | Gate closed. |
| 230 ms | Bern | Ber passed at 190. Plan Bern for 330. | Pass Bern. Close the gate until 330. |

The first rule produces **Ber at 190 and Bern at 330**. The second produces **B at 0 and Bern at 230**. Both produce two values and complete at 500. A test that only counts the results approves both implementations.

```ts
const quiet$ = input$.pipe(debounceTime(100))
const leading$ = input$.pipe(throttleTime(100))
```

For the typing behavior in the old lab, choose `debounceTime`. The default `throttleTime` passes the leading value and suppresses further arrivals during its interval. Both operations are useful. A button that must respond immediately may need the second behavior.

> To translate an operator across libraries or versions, write down the arrivals and the expected departures first.

**Compare** · [Typing exercise 5, step 4](https://download.microsoft.com/download/1/6/1/161ABC6D-2CBB-4BFF-B9D8-D28B799FA8D8/Rx%20HOL%20JavaScript.pdf) · [debounceTime](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/debounceTime.ts) · [throttleTime](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/throttleTime.ts)

## Who supplies the clock?

At 190 ms no one touched the keyboard. How did Ber reach the next stage?

At 90 ms a value arrived. The quiet-period rule remembered that value and arranged for a future check. The clock reaching the deadline supplied the opportunity to act. Had a new edit arrived before then, the relevant deadline would have moved. The computation responds to the passage of time as well as to new data.

Rx.NET made scheduling an explicit part of reactive programming. A scheduler supplies a notion of time and a way to arrange work. RxJS adapts this idea to JavaScript’s execution environment. A scheduler can organize when work runs. Two outstanding lookups can overlap even when JavaScript processes their replies one at a time.

### Why use virtual time?

Waiting 100 real milliseconds during a demonstration introduces a second question. How busy was the computer? In our lab, `TestScheduler.run` lets RxJS timers use a virtual clock. The input arrives at specified instants and a test can inspect the exact time of each reply. The requested duration is a parameter. The active scheduler determines how that wait is realized.

This works here because the inputs and lookup timers are under the test’s control. Advancing this clock cannot make a real train service answer sooner.

### Check your understanding

Move the completion of the input to 100 ms, ten milliseconds after Ber, and remove the last edit. When does the quiet workflow emit? In RxJS 7.8.2 normal completion releases the pending Ber at **100 ms** and then completes. An unsubscribe at the same point, in a separate run before completion, would discard the pending value.

We can now state what Rx.NET contributed to our example. It brought sequence queries to a push protocol, gave the consumer a way to release a connection and made the scheduling of work explicit. Chapter 4 will use all three ideas to decide exactly when a search becomes stale.

**Further reading** · [Scheduling in Rx.NET](https://introtorx.com/chapters/scheduling-and-threading) · [Early JavaScript schedulers](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-custom-schedulers/) · [RxJS virtual time](https://rxjs.dev/guide/testing/marble-testing)

---

[Run the timing comparison](../README.md#run-the-station-search) · [Continue to first principles](04-first-principles.md)
