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

### Who asks for the second card?

Suppose the reader needs a moment to check **B**. Can **Be** arrive before the check finishes? Replay just those two cards with the same JavaScript async generator in both rounds. Predict where `finished B` will appear.

```js
import { defer, from } from 'rxjs'

async function* edits() {
  yield 'B'
  yield 'Be'
}

async function inspect(edit) {
  console.log('received', edit)
  if (edit === 'B') {
    await new Promise(resolve => setTimeout(resolve, 0))
    console.log('finished B')
  }
}

for await (const edit of edits()) await inspect(edit)

const edits$ = defer(() => from(edits()))
edits$.subscribe(inspect)
```

| Reader | First | Second | Third |
| --- | --- | --- | --- |
| `for await` with `await inspect(edit)` | received B | finished B | received Be |
| RxJS 7.8.2 with `subscribe(inspect)` | received B | received Be | finished B |

In the first round, the loop waits for the check to finish before calling `iterator.next()` again. In the second, `from` reads the generator and calls `observer.next(value)` for each card. RxJS does not await the Promise returned by `inspect`. The adapter can ask for **Be** while the reader is still checking **B**. The timer simulates a slow check.

**The same word travels in opposite directions.** The consumer calls `iterator.next()` to request a value. The producer calls `observer.next(value)` to deliver one. Both rounds involve asynchronous work.

Here `defer` creates a fresh generator for each subscription. Each reader can start at **B**. Passing one generator object directly to `from` would give both readers the same cursor.

**Check the protocols** · [JavaScript async generator steps](https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Global_Objects/AsyncGenerator/next) · [RxJS 7.8.2 async iteration](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/innerFrom.ts#L112-L132) · [Observer delivery](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Subscriber.ts#L151-L161) · [Per-subscription factory](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/defer.ts#L46-L56)

### Why does Iterable have two pairs of parentheses?

With the four query cards in front of us, why might a reader see **B, B** when the first two cards are **B, Be**?

In the Scala course, [worksheet 4.2](https://github.com/vasnake/Principles-of-Reactive-Programming/blob/master/worksheets/src/main/scala/ws4.2Iterables2Observables.sc) and [worksheet 4.3](https://github.com/vasnake/Principles-of-Reactive-Programming/blob/master/worksheets/src/main/scala/ws4.3Iterables2Observables2.sc) simplify the iterator interface to expose its shape. These are teaching types. The [usual Scala iterator](https://docs.scala-lang.org/overviews/collections-2.13/iterators.html) offers `hasNext` and `next()`.

```scala
import scala.util.Try

type Step[T] = Try[Option[T]]
type Iterator[T] = () => Step[T]
type Iterable[T] = () => Iterator[T]

val edits: Iterable[String] = () => {
  val cursor = List("B", "Be", "Ber", "Bern").iterator
  () => Try(cursor.nextOption())
}
```

The outer function starts a traversal. The function it returns remembers the cursor. Calling `edits()()` twice opens two traversals and asks each for its first card. Instead, keep the returned function.

```scala
val pull = edits()
pull()  // Success(Some("B"))
pull()  // Success(Some("Be"))
```

After Ber and Bern, one more pull reports the end. `Option` distinguishes a value from the end. `Try` lets the read itself fail.

| One pull returns | What the reader learns | Corresponding push notification |
| --- | --- | --- |
| `Success(Some(value))` | Here is a value. | `next(value)` |
| `Success(None)` | The sequence ended normally. | `complete()` |
| `Failure(error)` | The read failed. | `error(error)` |

Now reverse who supplies the function. In the simplified push model, the reader gives the producer a function that accepts one step.

```scala
type Pull[T] = () => (() => Step[T])
type Push[T] = (Step[T] => Unit) => Unit
```

The pull source **returns** a function. The push source **accepts** a function. Both are higher-order functions. The three outcomes survive the reversal. Silence is different from `Success(None)`. A live keyboard can be quiet for an hour and still deliver the next edit.

### Complexify · Who chooses the callback?

We have flipped the arrows. [Worksheet 4.3](https://github.com/vasnake/Principles-of-Reactive-Programming/blob/master/worksheets/src/main/scala/ws4.3Iterables2Observables2.sc#L50-L86) now expands the small function type into a public interface. Suppose the producer has found Bern and the search is finished. How can a reader tell those two messages apart?

```scala
import scala.util.Success

type Packed[T] = (Try[Option[T]] => Unit) => Unit
type Expanded[T] = (Throwable => Unit, () => Unit, T => Unit) => Unit
```

With one callback the reader can pattern-match on each message. With three callbacks the producer selects the appropriate function. Compare the same delivery in both forms.

```scala
val packed: Packed[String] = send => {
  send(Success(Some("Bern")))
  send(Success(None))
}

val expanded: Expanded[String] = (onError, onCompleted, onNext) => {
  onNext("Bern")
  onCompleted()
}
```

If the search fails after Bern, the last call becomes `onError(error)`. **The choice of callback now carries information that the receiver previously had to read from the message.**

Group the three responses into one Observer. Give the operation that accepts it a name, `subscribe`, and return a handle so the reader can leave. These Scala teaching interfaces separate the three responsibilities.

```scala
trait Observable[T] {
  def subscribe(observer: Observer[T]): Subscription
}

trait Observer[T] {
  def onNext(value: T): Unit
  def onError(error: Throwable): Unit
  def onCompleted(): Unit
}

trait Subscription {
  def unsubscribe(): Unit
  def isUnsubscribed: Boolean
}
```

**What does the return type add?** Connect a board and a phone to the same live source. Send Bern, disconnect the board, send Basel and complete. In our RxJS 7.8.2 check, the board received only Bern. The phone received both stations and completion. Both connections were closed in the end. In RxJS, `subscription.closed` answers the question represented here by `isUnsubscribed`. It cannot tell us why the connection ended.

The types describe which calls are possible. The protocol also specifies their order. The three methods alone cannot prevent a producer from calling `onNext` after `onCompleted`.

What if the board owns two connections and needs to replace one? [The algebra of subscriptions](subscriptions.md) follows Meijer’s earthquake example from a single handle to three ways of managing several lifetimes.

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

## One unifying interface for event sources

Imagine three ways to choose a destination in the station finder. A traveller can press a favourite button, speak a station name or scan a ticket. The button can be pressed repeatedly. The speech recognizer calls a function once. The ticket reader returns a Promise.

The requirement fits on one line. **Accept the first nonblank station name, whichever way it arrives.**

Where should that rule live? If we put it in the click handler, the speech recognizer and ticket reader still need to consult it. If we repeat it in all three places, each needs to know whether one of the others has already made the choice.

### Find what the sources have in common

On the .NET side the same problem might involve a button event, a component that calls a delegate and a method returning a `Task<string>`. Each has its own way of delivering a result. The question we want to ask is independent of those conventions.

There is a precedent in Chapter 2. Once a list and an array both offer `IEnumerable<T>`, a query can ask either for the next item. With `IObservable<T>`, a consumer can instead subscribe to receive items. Rx.NET uses this .NET interface as the common input to its queries. RxJS serves the same purpose with the `Observable<T>` class.

An **adapter** knows the native convention for one source. It translates that convention into notifications and supplies cleanup where the underlying API permits it. Beyond the adapter, our rule can work with three sources of strings. The interface unifies how we observe results. Each source still determines what work a subscription starts and what it can stop.

> We can pass a function to describe how to handle a future event. We can also pass an Observable to describe where future events will come from. That lets us compose the sources before the first event occurs.

**Origins** · [Meijer on the search for commonality](https://github.com/hansschenker/rxjs-inspired#1-the-quest-to-find-commonality) · [Microsoft’s JavaScript lab, exercise 4](https://download.microsoft.com/download/1/6/1/161ABC6D-2CBB-4BFF-B9D8-D28B799FA8D8/Rx%20HOL%20JavaScript.pdf#page=14)

## Event sources as first-class citizens

Imagine passing a colleague the instruction “display Bern”. That is a function they can call. Now imagine handing them **the source of future favourite selections**. They can decide for themselves whether to display every selection, keep only the first, or combine it with speech and ticket scans.

Three things are easy to confuse.

| Concept | In the station finder | What we can do with it |
| --- | --- | --- |
| Occurrence | One particular click | Inspect when it happened. |
| Handler | A function called on a click | Pass it to a component to be called later. |
| Event source | The sequence of possible future clicks | Name it, store it, pass it to a function and return a new source. |

In C#, a delegate is already a value representing callable code. Outside the declaring type, we can add or remove a handler with `+=` or `-=`. We cannot simply read the event member and pass it to a query as a sequence. Rx.NET can wrap the two registration operations in an observable value.

### What did Rx contribute?

F# already offered first-class events in 2006. Don Syme recounts that this work influenced Wes Dyer’s collaboration with Erik Meijer on Rx. Rx.NET gave .NET languages a shared interface for composing events **alongside other asynchronous sources**. The early JavaScript Rx lab taught the same move with Observable objects. Modern RxJS extends that reasoning to Promises.

**Evidence** · [C# events, section 15.8](https://learn.microsoft.com/en-us/dotnet/csharp/language-reference/language-specification/classes#158-events) · [Syme, The Early History of F#, section 9.6](https://fsharp.org/history/hopl-final/hopl-fsharp.pdf#page=30) · [First-class event sources, CF-14](https://github.com/hansschenker/rxjs-cf/blob/main/docs/CF-14.md)

### Three ideas behind an RxJS query

Can we ask for the first two useful edits while the traveller is still typing? [Chapter 2](02-linq.md#carry-the-question-into-javascript) asked that question of a recorded log. Three ideas let us ask it of a live search box.

1. **First-class event sources.** We can hand the query a description of future edits, `edits$`, before the traveller has typed a single letter.
2. **[From pull to push](#who-makes-the-next-move).** A loop asks an iterator for each edit. With the live source, we connect once and the browser delivers edits as the traveller types. Browser callbacks already worked this way. Rx makes the sequence itself available to a query.
3. **Functional composition.** Each step returns an Observable that the next step can use. When one value leads to another sequence, [monadic bind](02-linq.md#does-having-sequence-operators-make-observable-a-monad) explains how to bring its results into the query. LINQ calls this operation `SelectMany`. In RxJS we can use `mergeMap` when Branches may overlap.

How much of the query can we build from that last idea? Keep Chapter 2’s `trim` and `longEnough` functions. Let each edit contribute one value or none.

| Usual spelling | Same result for these edits |
| --- | --- |
| `map(trim)` | `mergeMap(text => of(trim(text)))` |
| `filter(longEnough)` | `mergeMap(query => longEnough(query) ? of(query) : EMPTY)` |

The first row uses **unit** to put one value into a sequence and **bind** to combine the results. The second row needs one more idea. `EMPTY` lets a short query contribute nothing. The wider LINQ vocabulary also includes operations such as grouping and aggregation. The monad laws alone do not supply all of them.

**Check the connection.** Put `take(2)` after both steps in each column. Send `"B"`, `" Be "`, `"Ber"` and `"Bern"` at 0, 40, 90 and 230 ms. In RxJS 7.8.2 with a virtual clock, both queries delivered Be at 40 ms and Ber at 90 ms. Both released their source connection at 90 ms. The traveller could keep typing.

**Derivation** · [Meijer and Bierman, projection and selection, p. 57](https://gavinbierman.github.io/assets/pdf/cacm2011.pdf#page=9) · [Microsoft’s JavaScript lab, Return and SelectMany](https://download.microsoft.com/download/1/6/1/161ABC6D-2CBB-4BFF-B9D8-D28B799FA8D8/Rx%20HOL%20JavaScript.pdf#page=8)

### Which click is the first click?

A traveller presses the Bern button twice. Call the clicks **A** and **B**. The main display is ready before A. A second display opens between A and B. Both displays ask for the first click. Should they show the same one?

That depends on what we give them.

| What we give the displays | Main display | Second display |
| --- | --- | --- |
| A separate DOM callback for each display, registered when it opens | A and B | B |
| The same Promise for the first click, created before A | A | A |
| The same Observable description, with each display taking one click from its own subscription | A | B |

The callback tells the browser **what to do** on each click. A future represents **one eventual outcome**. JavaScript gives us a Promise for that purpose. An Observable lets us describe **a sequence of occurrences** and decide which ones matter. A DOM listener already handles repeated clicks. Rx lets us take the sequence of all clicks and derive a new one, such as the first click after each display opens.

What if the first value arrives and the refresh then fails? [Compare the first count, the final count and the full sequence](frp-principles.md#latency-failure-and-multiplicity) on the bike board.

Here is the history behind those choices. [Netscape’s 1996 guide](https://citeseerx.ist.psu.edu/document?doi=c592d0bbadb7b7bed6dd0eccc948c3a3f9e64010&repid=rep1&type=pdf#page=35) showed how to call a function from `onClick`. The [DOM Level 2 Events recommendation](https://www.w3.org/TR/2000/REC-DOM-Level-2-Events-20001113/events.html) specified listener registration and removal in 2000. [CommonJS participants discussed Promises in 2009](https://groups.google.com/g/commonjs/c/tFO0rDFYAmg/m/0kDHteaMRB8J). In February 2010, [Matthew Podwysocki](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-creating-observables/) used `FromDOMEvent` to observe mouse movements. [ECMAScript standardized Promise in 2015](https://262.ecma-international.org/6.0/#sec-promise-objects). The approaches grew alongside one another.

Try the comparison with the Bern button in RxJS 7.8.2. Run these lines once, before A.

```ts
import { firstValueFrom, fromEvent, take } from 'rxjs'

const clicks$ = fromEvent(button, 'click')
const firstClick = firstValueFrom(clicks$)
const nextClick$ = clicks$.pipe(take(1))
```

`firstValueFrom` subscribes immediately. When A arrives, it resolves the Promise and removes its listener. Both displays can await that same result. With `nextClick$`, each display calls `subscribe` when it opens. Each gets its own listener, which is removed after one click or on earlier unsubscription. The button is live. A new listener receives no past clicks.

**Try one change.** Call `firstValueFrom(clicks$)` again when the second display opens. Now it gets B. The two displays now have separate Promises, each with its own starting time.

**RxJS 7.8.2 sources** · [fromEvent](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/fromEvent.ts) · [firstValueFrom](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/firstValueFrom.ts) · [take](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/take.ts)

### One click, two receivers

The traveller clicks Bern once. The station display shows the destination and a counter records a selection. How many clicks happened? How many times did our application receive the news?

**One occurrence, two deliveries.** The browser dispatches the click. Each receiver decides what to do with it. If we disconnect the counter, the display still works. Even with both disconnected, the traveller can still click.

To describe the event, ask **what happened and when**. To describe the communication, ask **who sends the notification and who receives it**. The sender and receiver have different responsibilities even when delivery is synchronous.

Try the same click with both receivers connected before it happens. This time use the full `clicks$` sequence above. Count only the listeners that our example installs.

| How the two receivers connect | Listeners on the button | Clicks | Deliveries to receivers |
| --- | ---: | ---: | ---: |
| Both subscribe to `clicks$` | 2 | 1 | 2 |
| Both subscribe to the same `sharedClicks$ = clicks$.pipe(share())` | 1 | 1 | 2 |

What does `share()` share here? The listener on the button. The two receivers still have their own subscriptions. When the last one leaves, RxJS removes the shared listener.

**Explore** · [CF-16, Observable as a communication protocol](https://github.com/hansschenker/rxjs-cf/blob/main/docs/CF-16.md) · [fromEvent in RxJS 7.8.2](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/fromEvent.ts) · [share in RxJS 7.8.2](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/share.ts)

### Is the channel still there when everyone leaves?

First, what did RxJS establish in the button example? **Calling `subscribe()` connects an observer to an Observable.** With `fromEvent(button, 'click')`, that connection takes the form of a registered listener. Calling `unsubscribe()` on the returned `Subscription` removes that listener. No separate communication channel is required.

Now suppose the station finder wants a single place to publish station names even as displays come and go. We can choose to add a shared channel. Compare the two steps in this experiment.

```ts
const channel = new Subject<string>()
const stations$ = channel.asObservable()

const display = stations$.subscribe(showStation)
const counter = stations$.subscribe(countSelection)
```

The application creates the Subject once and uses it as a live **publish–subscribe channel**. The two calls to `subscribe()` establish two receiver connections. The station finder publishes each choice with `channel.next(name)`. What happens when both receivers leave?

| What changes before the next selection? | Station sent | Display receives | Counter receives |
| --- | --- | --- | --- |
| Both subscribe | Bern | Bern | Bern |
| The display leaves | Basel | — | Basel |
| The counter leaves too | Luzern | — | — |
| The display subscribes again | Zürich | Zürich | — |

Why did the display miss Luzern but receive Zürich? The channel stayed open with zero receivers. A plain Subject delivers each value to the observers listening at that moment and keeps no history for later arrivals.

**A channel can outlive every connection to it.** Calling `unsubscribe()` on one receiver’s subscription ends that connection. Calling `channel.complete()` ends the sequence for everyone still listening.

**Compare** · [Observable.subscribe in RxJS 7.8.2](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Observable.ts) · [Publish-Subscribe Channel, Enterprise Integration Patterns](https://www.enterpriseintegrationpatterns.com/patterns/messaging/PublishSubscribeChannel.html) · [Subject in RxJS 7.8.2](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Subject.ts)

### From events to reactive systems

A sensor at Bern station reports 21 °C. The station service receives the reading. If the service sends a push notification to a traveller’s phone, it becomes the sender in a second exchange. **Sender and receiver are roles in an exchange.** What counts as an external event depends on where we draw the system boundary.

Now take the station service as our system. Its display must mark a reading as stale after five seconds without a new report. The sensor reports 21 °C twice. Can we ignore the second report?

| Time | Input to the service | What the traveller sees |
| --- | --- | --- |
| 0 s | The sensor reports 21 °C. | 21 °C |
| 3 s | The sensor reports 21 °C again. The deadline moves from 5 s to 8 s. | Still 21 °C |
| 8 s | The timer fires. | Reading out of date |
| 10 s | The sensor reports 21 °C again. | 21 °C |

**The temperature stayed the same. The second report gave us a fresh observation.** At 8 s we know the service has received no new reading for five seconds. The cause is still unknown.

Try this with RxJS 7.8.2. Use `switchMap` to show each reading immediately and replace the previous timer. Apply `distinctUntilChanged()` to the resulting display values. In our virtual-time check, moving that filter before `switchMap` made the display go stale at 5 s and miss the recovery at 10 s.

The [input, logic and output model](https://github.com/hansschenker/rxjs-cf/blob/main/docs/CF-22.md) helps us specify a response over time. The [Reactive Manifesto](https://www.reactivemanifesto.org/) asks a wider question. Can the service stay responsive when a sensor fails or thousands of stations report at once? [Explore the four system properties](message-order.md#what-makes-the-whole-system-reactive).

*Hans Schenker, author · ChatGPT (OpenAI), AI co-author.*

## Different adapters, one way to compose

The native API determines how to connect. The application decides what counts as an answer. Look for the adapter that matches how often a source can deliver and how the consumer can leave.

| Native mechanism | Rx.NET | RxJS 7.8.2 |
| --- | --- | --- |
| Repeated event | `FromEventPattern` wraps adding and removing a handler. | `fromEvent` attaches and removes a listener. |
| Custom registration | `FromEvent` can bridge delegate-based add and remove operations. | `fromEventPattern` accepts registration and removal functions. |
| One operation with a callback | For the older Begin/End pattern, `FromAsyncPattern` adapts that pair. | `bindCallback` wraps a one-result callback API. Use `bindNodeCallback` for an error-first callback. |
| An existing result to observe | `task.ToObservable()` observes an existing `Task<T>`. | `from(promise)` observes an existing Promise. |
| Start work on subscription | `Observable.FromAsync` calls a task factory. | `defer` calls a factory that can return a Promise. |

The rows compare purposes. Microsoft’s Asynchronous Programming Model (APM) specifically refers to Begin/End operations. A JavaScript callback can follow many conventions. Ask about its contract before choosing an adapter.

A successful task or fulfilled Promise can supply one result and then completion. A failed task or rejected Promise can deliver an error. An event listener can remain connected without receiving anything. For repeated callbacks, plan how to unregister the handler.

### When does the work start?

Compare `from(readTicket())` with `defer(() => from(readTicket()))`. The first calls the reader immediately and observes the same Promise on each subscription. The second calls the reader for each subscription. Both expose the same type. Their costs can be very different.

Here are the three adapters from the station finder. The outer `defer` around the speech adapter gives each subscriber a fresh callback invocation.

```ts
const favourite$ = fromEvent(button, 'click').pipe(map(() => 'Bern'))
const speech$ = defer(() => bindCallback(requestSpeech)())
const ticket$ = defer(() => from(readTicket()))
```

**References** · [.NET async patterns](https://learn.microsoft.com/en-us/dotnet/standard/asynchronous-programming-patterns/) · [Rx.NET adapters](https://introtorx.com/chapters/creating-observable-sequences) · [RxJS adapters](https://github.com/ReactiveX/rxjs/tree/7.8.2/src/internal/observable)

## Three sources, one decision

Here is the decision in C# with Rx.NET and `System.Reactive.Linq`. The inputs have already been adapted to sources of station names. Read down the lines to see where a name becomes eligible and where the decision becomes final.

```csharp
IObservable<string> FirstStation(params IObservable<string>[] sources) =>
    Observable.Merge(sources)
        .Select(name => name.Trim())
        .Where(name => name.Length > 0)
        .Take(1);
```

Here is the same rule in RxJS. It accepts sources as arguments and returns another source.

```ts
export const firstStation = (...sources: Observable<string>[]) =>
  merge(...sources).pipe(
    map(name => name.trim()),
    filter(name => name.length > 0),
    take(1)
  )

const choice$ = firstStation(favourite$, speech$, ticket$)
```

### Predict before you run

Speech returns three spaces. The traveller clicks the Bern button. The ticket reader then resolves with Basel. Which name reaches the display?

The spaces become an empty string and fail the test. Bern passes. The limit delivers Bern, completes the result and releases its connections. The click listener is removed. The ticket can still finish, but Basel has no route to this display. A rejection *before* a choice would end this version with an error. There is no recovery rule here.

Run `npm run demo:sources` in the book project. The program uses a local event target, a one-shot callback and a real Promise. Each subscription sets up its own adapters. No sharing is added.

**Try a change.** Move `take(1)` before `filter`. The blank speech result now uses up the only place. The display receives completion without a station. We are back at Chapter 2’s question. What does the limit count?

**Lab** · [Adapters and decision](../src/station-sources.ts) · [Runnable example](../src/sources-demo.ts) · [Checks](../test/station-sources.test.mjs) · [Rx.NET Merge](https://introtorx.com/chapters/combining-sequences)

### The first ticket or the first destination?

Two passengers scan tickets, A then B. Both lookups are already running. B answers **Basel** first. Later A answers **Bern**. One display must show the destination on the first ticket scanned. Another must show the first destination we learn. Which display can update while A is still pending?

Four familiar operations help us phrase the two requests. In this table `read(id)` returns a Promise for a station name. The last row uses two inputs we can specify in advance.

| Intention | JavaScript Promise | RxJS Observable |
| --- | --- | --- |
| Lift one plain ID (unit) | `Promise.resolve('A')` | `of('A')` |
| Transform each name (map) | `namePromise.then(trim)` | `names$.pipe(map(trim))` |
| Choose a lookup from an ID (bind) | `idPromise.then(read)` | `ids$.pipe(mergeMap(read))` if lookups may overlap |
| Combine two independent results | `Promise.all([pA, pB])` | `forkJoin([a$, b$])` for the last values of two nonempty, successfully completing sources |

A Promise returned from a `.then` handler determines the outcome of the next Promise. RxJS `map(read)` delivers the Promise **itself** as a value. To receive station names, we can use `mergeMap(read)`. It observes each returned Promise and forwards each successful reply as it arrives.

Here is the prediction to check. Both displays use `firstValueFrom`, which subscribes immediately and disconnects at the first value. Each display has its own subscription to the IDs. They share the same two existing Promises.

| What happens | First ticket · `map(read)` | First destination · `mergeMap(read)` |
| --- | --- | --- |
| The IDs are offered in order | Receives A’s Promise and disconnects before reading B | Observes A and B, still waiting for a name |
| B answers Basel | Still waiting for A’s Promise | Shows **Basel** and disconnects |
| A answers Bern | Shows **Bern** | Keeps Basel |

Try it in a JavaScript module with Node.js 22 or later. We choose the reply order ourselves so no real clock or network is involved.

```js
import { firstValueFrom, map, mergeMap, of } from 'rxjs'

const a = Promise.withResolvers()
const b = Promise.withResolvers()
const read = id => id === 'A' ? a.promise : b.promise
const ids$ = of('A', 'B')

const firstTicket = firstValueFrom(ids$.pipe(map(read)))
const firstDestination = firstValueFrom(ids$.pipe(mergeMap(read)))

b.resolve('Basel')
console.log(await firstDestination) // Basel
a.resolve('Bern')
console.log(await firstTicket)      // Bern
```

How can the first display disconnect so early and still receive Bern? The Promise returned by `firstValueFrom` adopts A’s Promise. Its outcome is still pending when the RxJS subscription closes. Neither display can stop the existing ticket reads by unsubscribing.

**Try just one ticket.** If `p` eventually fulfills with Bern, both `await firstValueFrom(of(p))` and `await firstValueFrom(from(p))` give you Bern. Watch the values **before** the conversion. `of(p)` supplies a Promise immediately. `from(p)` supplies a name later. If the read fails, only `from(p)` reports an Observable error. Both awaited expressions reject. The [three checks](../test/station-sources.test.mjs) record what crossed each connection.

> Decide what counts as one value before you ask for the first one.

The [choice of Branch policy](04-first-principles.md#level-2--reactive-experiments) matters when another ID arrives during a lookup. With independent inputs, ask a different question. Do we want [each update of the latest pair with `combineLatest`](frp-principles.md#experiment-1--who-updates-the-total) or [one final pair with `forkJoin`](01-history-and-evolution.md#four-ways-to-coordinate-three-replies)? Neither choice guarantees parallel execution.

**Sources** · [Promise resolution and chaining](https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Global_Objects/Promise#chained_promises) · [RxJS 7.8.2 map](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/map.ts#L51-L61) · [How a Branch accepts a Promise](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/innerFrom.ts#L84-L98) · [Where firstValueFrom disconnects](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/firstValueFrom.ts#L56-L75) · [forkJoin](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/forkJoin.ts#L55-L88)

*Hans Schenker, author · ChatGPT (OpenAI), AI co-author.*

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

We can now state what Rx.NET contributed to our example. A common interface makes event sources and asynchronous results available to the same queries. Subscriptions let us release connections. Schedulers give time a place in the computation. Chapter 4 will use all three ideas to decide exactly when a search becomes stale.

**Further reading** · [Scheduling in Rx.NET](https://introtorx.com/chapters/scheduling-and-threading) · [Early JavaScript schedulers](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-custom-schedulers/) · [RxJS virtual time](https://rxjs.dev/guide/testing/marble-testing)

---

[Run the timing comparison](../README.md#run-the-station-search) · [Continue to first principles](04-first-principles.md)
