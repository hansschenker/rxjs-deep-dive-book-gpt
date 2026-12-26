# 1. RxJS history and evolution

[RxJS Deep Dive](../README.md) · [Introduction · Our RxJS Journey](00-our-rxjs-journey.md) · Part I · [Next chapter](02-linq.md)

## How did Berlin get back on the screen?

A traveller in Zürich types **Bern** into a station finder. For a moment the display offers Bern and Bern Wankdorf. Then Berlin appears.

The spelling in the box is still correct. Both searches succeeded. The server returned exactly the stations it had been asked to find.

The traveller typed B at 0 ms, Be at 40 and Ber at 90. The finder starts a request after 100 ms of quiet. Now read the log. The station list is fictional and the clock is under our control.

| Time | What happened | What the traveller sees |
| --- | --- | --- |
| 190 | The search for `Ber` starts. | Waiting for suggestions |
| 230 | The traveller adds `n`. | The box says `Bern`. |
| 330 | The search for `Bern` starts. | Still waiting |
| 380 | The reply for `Bern` arrives. | Bern, Bern Wankdorf |
| 430 | The reply for `Ber` arrives. | Berlin is back. |

The older request took 240 ms. The newer one took 50. The programmer had given every successful reply permission to replace the list.

### Where would you fix it?

We could make the first search faster. That would make this particular failure harder to reproduce. We could also check every station name against the current text. That would quietly assume we knew the server’s matching rules.

There is a smaller question. **Which reply still has permission to update the screen?** We can answer it without knowing a single station name. The same answer could work for a dictionary, a price quote or a list of patients.

RxJS is the JavaScript implementation of Reactive Extensions (Rx). It lets us describe how sequences of values are transformed and coordinated over time. In our example, the station service decides which names match. Our reactive program decides which replies reach the screen.

## What the team at Microsoft saw

A list of stored station names has a useful property. Once a program knows how to ask for the next item, it can search many kinds of collections with the same query. The collection owns the details of finding an item. The query supplies the rule for recognizing one.

A keystroke poses the opposite problem. The application cannot walk through tomorrow’s keystrokes. It can arrange to receive each edit as it occurs. A reply from a remote machine arrives in much the same way.

Erik Meijer recalls that his Cloud Programmability team at Microsoft was looking for a simpler way to compose asynchronous services. Around the summer of 2007, they saw a connection between the interfaces used to pull items from collections and a pair of interfaces that could deliver events to an observer. They could reuse a surprising amount of the thinking behind sequence queries. They also needed ways to manage time and concurrent work.

| Milestone | Why it matters here |
| --- | --- |
| 2007 | LINQ query expressions ship with C# 3.0. Query operations have a familiar vocabulary. |
| November 2009 | Microsoft makes Reactive Extensions for .NET available through DevLabs. The push model can be tried in running programs. |
| 16 February 2010 | Matthew Podwysocki introduces Rx for JavaScript by comparing successive mouse positions during a drag. |
| 18 March 2010 | Podwysocki reports the DevLabs release of Rx for JavaScript. His example plots tweets on Bing Maps. |
| 23 April 2010 | He uses `ForkJoin` to collect flight statuses. The replies can arrive in any order. |
| 13 May 2010 | In a [.NET Rocks! interview](#matthew-podwysocki-on-early-rxnet-and-rxjs), Podwysocki uses Mouse Drag and Dictionary Suggest to explain when to stop listening. |

An insight can precede an implementation. A preview can precede a stable release. The 2010 dates mark the publication of Podwysocki’s articles and the podcast episode. On 15 March, three days before he reported the DevLabs release, he showed how to search Wikipedia as you type.

**Historical sources** · [Meijer’s foreword, pp. xiii–xiv](https://api.pageplace.de/preview/DT0400.9781491931622_A28389484/preview-9781491931622_A28389484.pdf#page=15) · [C# history](https://learn.microsoft.com/en-us/dotnet/csharp/whats-new/csharp-version-history#c-version-30) · [DevLabs announcement](https://devblogs.microsoft.com/dotnet/reactive-extensions-and-parallel-extensions/) · [Podwysocki’s 24 articles from 2010](#historical-references)

## From the Task Parallel Library to RxJS

Our traveller is meeting friends arriving on three flights. The status of flight B arrives first. Should the display show each reply as it arrives, wait for a complete list, or keep only the first reply? What if we can afford only one request at a time?

### Where the two Microsoft projects met

On 19 November 2009, Stephen Toub described how the .NET Framework 3.5 release of Rx.NET depended on a version of Parallel Extensions that Microsoft shipped with it. Toub and Wes Dyer of the Rx team discussed the integration in *Rx and Px – Working Together*. The Task Parallel Library (TPL) was part of Parallel Extensions.

Erik Meijer recalls that the Rx team drew on Java’s executors and added virtual time and cooperative rescheduling. In Rx.NET a scheduler can arrange **when and where** work runs. One implementation, `TaskPoolScheduler`, uses the TPL. An operator decides **which replies** reach the display. Several requests can be in progress together even when one JavaScript thread handles every reply.

On 4 April 2010, Toub showed how to observe a `Task<T>` with `ToObservable()`. A successful task supplies one value followed by completion. An Observable can also deliver many values. On 23 April, Matthew Podwysocki used `ForkJoin` in JavaScript to collect flight statuses in the order requested. The last flight on the list could answer first and still appear last.

**Sources** · [Toub on Rx and Parallel Extensions](https://devblogs.microsoft.com/dotnet/reactive-extensions-and-parallel-extensions/) · [Meijer’s foreword](https://api.pageplace.de/preview/DT0400.9781491931622_A28389484/preview-9781491931622_A28389484.pdf#page=15) · [Rx.NET scheduling](https://introtorx.com/chapters/scheduling-and-threading) · [Toub on Task.ToObservable](https://devblogs.microsoft.com/dotnet/parallelextensionsextras-tour-2-tasktresult-toobservable/) · [Podwysocki’s flights](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-going-parallel-with-forkjoin/)

### Four ways to coordinate three replies

Here is how we could express those choices today. Each lookup returns one value and completes immediately. We call the sequence for one lookup a **Branch**.

| What we want | .NET task pattern | Rx.NET | RxJS 7.8.2 |
| --- | --- | --- | --- |
| One list in request order | `Task.WhenAll` | `ObservableEx.ForkJoin` | `forkJoin` |
| The first response | `Task.WhenAny` | `Observable.Amb` | `race` |
| Every reply as it arrives | Repeat `WhenAny` and remove each finished task | `Observable.Merge` | `mergeAll` |
| One lookup at a time | Start and await each task in turn | `Observable.Concat` | `concatAll` |

`Task.WhenAll` waits for the tasks it receives. They may already be running. Rx.NET marks `ObservableEx.ForkJoin` as experimental. In RxJS we pass the Branches directly to `forkJoin` or `race`. We give `mergeAll` and `concatAll` a sequence of Branches.

**Compare the APIs** · [Task.WhenAll](https://learn.microsoft.com/en-us/dotnet/api/system.threading.tasks.task.whenall) · [Task.WhenAny](https://learn.microsoft.com/en-us/dotnet/api/system.threading.tasks.task.whenany) · [Rx.NET ForkJoin](https://github.com/dotnet/reactive/blob/rxnet-v7.0.0/Rx.NET/Source/src/System.Reactive/Linq/ObservableEx.cs#L119-L188) · [Rx.NET Amb, Merge and Concat](https://github.com/dotnet/reactive/blob/rxnet-v7.0.0/Rx.NET/Source/src/System.Reactive/Linq/Observable.Multiple.cs) · [Dmytro Misik’s WhenAny loop](https://medium.com/@dmytro.misik/task-whenany-in-net-bb15b6d2f85f)

### When does the second lookup start?

A takes 300 ms, B takes 100 ms and C takes 200 ms. Each starts when we subscribe to it. We supply A, B and C in that order at time zero. Each row gets its own clock and its own requests. **Can B finish before A if we wait for all three?**

| RxJS | When requests start | What reaches the display | Completion |
| --- | --- | --- | --- |
| `forkJoin` | All at 0 ms | `[A, B, C]` at 300 ms | 300 ms |
| `race` | All at 0 ms | B at 100 ms | 100 ms |
| `mergeAll` | All at 0 ms | B at 100, C at 200, A at 300 ms | 300 ms |
| `concatAll` | A at 0, B at 300, C at 400 ms | A at 300, B at 400, C at 600 ms | 600 ms |

With `forkJoin`, as with `Task.WhenAll` on three tasks started together, B finishes first. Its answer waits in the second position until A completes. With `concatAll`, B spends the first 300 ms waiting to **start**. Both displays preserve request order for different reasons.

**Try changing one event.** A still replies at 300 ms but completes at 350 ms. Now `forkJoin` emits its array at 350 ms. With `concatAll`, A still appears at 300 ms. B starts at 350 ms, so it appears at 450 ms and C at 650 ms.

> A completion signal can either authorize the activation of the next Branch or authorize the emission of a combined result.

#### Where the comparisons end

- **Joining.** `Task.WhenAll` waits for every supplied task to finish, even after one faults. RxJS 7.8.2 `forkJoin` reports an error immediately and unsubscribes from the other Branches. On success it uses each Branch’s last value. If a Branch completes without a value, the join completes without a list.
- **Racing.** `Task.WhenAny` returns a task whose result is the first finished task, even if that task failed or was cancelled. The others keep running. RxJS `race` follows the first Branch to send a notification, which can also be an error or completion. It closes the other subscriptions. Stopping the underlying work depends on the source’s cleanup. If B sends three updates after winning, the display gets all three.

**RxJS 7.8.2** · [forkJoin](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/forkJoin.ts) · [race](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/race.ts) · [mergeAll](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeAll.ts) · [concatAll](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/concatAll.ts)

### When may the sixth request start?

In his 2022 article on [Task.WhenAll](https://medium.com/@dmytro.misik/task-whenall-in-net-7ac4fa017f43), Dmytro Misik looks up a list of friends for each user. His final example divides the users into batches of five. The requests within a batch may overlap. Every request in that batch must finish successfully before the next batch starts.

Suppose four of the first five lookups have finished by 200 ms. The slowest reply arrives at 300 ms. Could we start user 6 at 200 ms? A limit of five active requests would allow it as soon as the first slot opened. With separate batches, user 6 must wait. Once started, requests 6 and 7 take 80 ms and 40 ms respectively.

`bufferCount(5)` groups the users and releases the final short batch when the input completes. For each group, `map` builds a `forkJoin` that will deliver one array. `concatAll` subscribes to those groups in order.

```typescript
import { bufferCount, concatAll, forkJoin, from, map } from 'rxjs'

const usersWithFriends$ = from(users).pipe(
  bufferCount(5),
  map(batch => forkJoin(batch.map(loadUserWithFriends))),
  concatAll()
)
```

The function `loadUserWithFriends` returns an on-demand Observable. Calling it describes a request. Subscribing starts the work. This matters because `map` can prepare the second batch while the first is still active. If we started every request while building the batches, `concatAll` could only queue our observation of work already under way.

| Time | What the example does | Emitted IDs |
| --- | --- | --- |
| 0 ms | Start requests 1–5. | — |
| 200 ms | Only request 1 is still active. Requests 6 and 7 wait. | — |
| 300 ms | Request 1 completes. Emit the first batch, then start 6 and 7. | `[1, 2, 3, 4, 5]` |
| 380 ms | Request 6 completes after 7. Emit the last batch and complete. | `[6, 7]` |

No requests are shared. Each subscription starts a fresh run. Unsubscribe at 250 ms and the timer for user 1 stops. The second batch never starts. An unhandled error also stops the queue, but the reader receives an error.

**Run the experiment** · After `npm ci`, run `npm run demo:coordination` and `npm test`. Compare the [workflows](../src/coordination.ts), [virtual clock](../src/coordination-demo.ts) and [checks](../test/coordination.test.mjs). The demonstration uses local timers and prints just the IDs from each batch.

Our traveller needed every flight status. Back at the station finder, what should happen to the reply for `Ber` once the traveller has asked for `Bern`? A conversation about a mouse and a dictionary gives us a way to ask that question more precisely.

## Matthew Podwysocki on early Rx.NET and RxJS

In a 2010 podcast about Rx, one of the hosts imagines a bucket filling with mouse movements. When the drag ends, does the program hand you the bucket? Picture drawing a line that way. **When would the first stroke appear?**

At the start of [.NET Rocks! episode 558, *Matthew Podwysocki Codes the Reactive Framework*](https://www.dotnetrocks.com/details/558), the speakers settle on a name. The research project they knew as the *Reactive Framework* had become *Reactive Extensions*. Podwysocki recalls that the JavaScript version had just been released at MIX.

Another early name, *LINQ to Events*, helps explain the bucket. A programmer could describe which movements belonged to a drag before any of them happened. Each matching movement could reach the drawing surface as it happened. The word *collection* gave us a way to query the movements. It left us free to decide whether to store any of them.

### What did the two platforms have in common?

Podwysocki describes the choices facing .NET programmers. They had ordinary events, paired Begin/End methods, operations with completion events and Tasks. How could a programmer start with one of these, continue with another and still know how to stop if something went wrong? In JavaScript, jQuery, Dojo, Ext JS and YUI each offered their own way to listen for events. Podwysocki worked on bindings that let developers keep their chosen library and bring its events into the same query.

The common interface gave both platforms the same starting point. Represent each source as an Observable, compose those Observables into a query, and use the query to decide when to listen and when to stop.

Consider three possible outcomes of asking an iterator to advance. It can make a value available, report that the sequence has ended, or throw. In Rx.NET the producer delivers those outcomes through `OnNext`, `OnCompleted` and `OnError`. The consumer can still leave early. `Subscribe` returns a handle whose `Dispose` method releases the connection. In [today’s RxJS](03-rx-net.md#one-connection-several-possible-endings) we call `unsubscribe()` on the returned Subscription.

This also changed how teams could test event-driven code. Podwysocki recalls the Silverlight Toolkit as the first product to ship Rx and describes its use in testing the toolkit. Once a query accepts an event source as a value, a test can supply a precisely timed sequence in place of a person moving a mouse. The query stays the same.

**Historical sources** · [Episode listing, 13 May 2010](https://podcastrepublic.net/podcast/130068596#:~:text=Matthew%20Podwysocki%20Codes%20the%20Reactive%20Framework) · [Introducing the Reactive Framework, 14 October 2009](https://weblogs.asp.net/podwysocki/introducing-the-reactive-framework-part-i/) · [Podwysocki’s interview list and bindings, 21 May 2010](https://weblogs.asp.net/podwysocki/talking-reactive-extensions/) · [A JavaScript event adapter, 5 June 2010](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-mootools-integration/)

### Mouse Drag

**While the button is down, deliver each move. On release, stop delivering moves until the next press.** In his [2009 C# example](https://weblogs.asp.net/podwysocki/introducing-the-reactive-framework-part-i/), Podwysocki first shared a Boolean between three event handlers. His LINQ version expressed the same everyday gesture by listening for moves *until* a release. Where did the Boolean go?

Try the following sequence. The letters stand for positions. Decide which ones a pencil should draw before reading the last column.

| Time in ms | Mouse or consumer action | What the pencil receives |
| --- | --- | --- |
| 5 | Move to A before pressing. | Nothing |
| 10, 15, 20 | Press, move to B, move to C. | B at 15, C at 20 |
| 25, 30 | Release, then move to D. | Nothing |
| 35, 40 | Press again and move to E. | E at 40 |
| 45, 50 | Close the subscription, then move to F. | Nothing |

The active connection to the moves now carries the state that the Boolean represented. A press opens a **Branch**. The moves are its data. The release is a control signal that makes `takeUntil` complete that Branch. The workflow keeps listening for the next press. Closing the consumer’s subscription at 45 ms releases both the active Branch and the listener for future presses. The consumer receives no completion notification for that cancellation.

Here and in Dictionary Suggest, the timings and RxJS 7.8.2 code are our teaching examples. Each example has one subscriber. The inputs are live, and each new subscription would run the operators independently. For a second press before release, we choose to replace the current Branch. That extra decision explains `switchMap`.

```typescript
const drag$ = mouseDown$.pipe(
  switchMap(() =>
    mouseMove$.pipe(
      takeUntil(mouseUp$)
    )
  )
)
```

**Try moving one line.** Put `takeUntil(mouseUp$)` after `switchMap`. The first release now completes the whole workflow. B and C still arrive. E disappears. The position of *until* tells us which lifetime it controls.

### Dictionary Suggest

Podwysocki’s second example returns us to the station finder. Someone types a fourth letter while the dictionary is still looking up the first three. The older answer could overwrite a better one. **How often should a lookup start? Which answer may still appear?**

The interview mentions 250 ms and uses the word *throttle*. For this experiment we choose 250 ms of quiet after a distinct, valid edit. We trim the text, convert it to lowercase and ignore empty strings. A repeated normalized term leaves the timer alone. [Chapter 3](03-rx-net.md#what-did-throttle-mean) compares two timing rules.

| Time | What happens |
| --- | --- |
| 0 ms | The text is `mat`. The quiet period begins. |
| 250 ms | Start the lookup for `mat`. Its reply is due at 750 ms. |
| 300 ms | The reader adds `h`. The box says `math`. |
| 550 ms | Admit `math`. Close the `mat` subscription and start the new lookup. |
| 600 ms | Show the suggestions for `math`. The old reply can no longer reach the display. |

```typescript
const suggestions$ = input$.pipe(
  map(normalize),
  filter(isValid),
  distinctUntilChanged(),
  debounceTime(250),
  switchMap(lookup)
)
```

**Change just one time.** Let the answer for `mat` arrive at 400 ms. It appears, even though the reader has already typed `math`. At 400 ms, `switchMap` has only seen `mat`. The answer for `math` replaces it at 600 ms. The word *latest* means the latest query to reach that operator. An edit rejected by `filter` cannot cancel a lookup either.

The demo uses a virtual clock and a separate timer per lookup. Unsubscribing stops that timer. A real request stops only if its source implements cancellation. In [Chapter 4](04-first-principles.md#give-each-edit-its-own-waiting-time) we will give each edit the power to invalidate the previous lookup immediately.

**Run both examples** · After `npm ci`, run `npm run demo:podcast` and `npm test`. Compare the [workflows](../src/podcast.ts), [virtual clock](../src/podcast-demo.ts) and [tests](../test/podcast.test.mjs). The lookup emits the query it answered so you can identify each reply without a dictionary service.

### What the two examples teach us

On the show, a host notices how closely the query follows the spoken requirement. Try reading the two examples aloud. In the first, *until release* ends one drag. In the second, *when the next lookup starts* ends the previous lookup. Try replacing *when the next lookup starts* with *when the reader types*. The reply at 400 ms tells you which promise the program keeps.

This is the starting point for our [Reactive Intention Model](https://github.com/hansschenker/rxjs-rim) and [Reactive Intention Language](https://github.com/hansschenker/rxjs-ril). Describe the promise in the reader’s words, then choose events that could prove the implementation wrong.

These six [Essential Statements](https://github.com/hansschenker/rxjs-cse-glossary/blob/main/ESSENTIAL-STATEMENTS.md#lessons-from-matthew-podwysocki-on-early-rx) are our interpretation of the interview.

1. The Observable unifies the representation of event-based and asynchronous computations.
2. Making event sources first-class citizens makes reactive computation composable.
3. The lifetime of a computation can itself be specified by another computation.
4. A common representation makes sources interchangeable and reactive workflows independently testable.
5. The purpose of a reactive abstraction is to preserve the intention of the programmer.
6. LINQ made collections queryable. Rx made events and asynchronous operations queryable over time.

*Hans Schenker, author · ChatGPT (OpenAI), AI co-author.*

## A search box survives a rewrite

An early Microsoft JavaScript lab asked students to search Wikipedia while someone typed. The authors showed how a slow, earlier request could overwrite the results of a later one. They also described a design debate. Should starting a new request automatically disconnect the previous one?

Imagine replacing the search box with a button that submits a parcel for dispatch. Two parcels arrive. Dropping the first receipt simply because the second parcel arrived would be a poor default. The right decision depends on what the user means by a new input. Keeping more than one result and switching to a new source deserve distinct operations.

### Reading examples across generations

| Edition | What you may see in code |
| --- | --- |
| Early RxJS and the older `rx` package | Methods attached to Observable objects. Spelling and capitalization vary across editions. |
| RxJS 5.0, December 2016 | A rewrite aimed at modularity, performance and easier debugging. |
| RxJS 5.5, October 2017 | Standalone operators used with `pipe`. The guide called them “lettable” operators. |
| RxJS 7.8.2, February 2025 | The edition used in this book. We import the operators in our examples directly from `rxjs`. |

A name can be a poor guide across those editions. In Chapter 3 we will translate a historic timing operation by running two candidates against the same edits.

### A prediction to carry forward

Suppose the first reply arrives at **300 ms** instead of 430. At 300 the traveller has typed Bern, yet the second request has yet to start. Is the old answer still allowed?

Keep your answer. By Chapter 4 we will have two short programs that disagree about precisely this case.

**Sources** · [Microsoft’s JavaScript lab, exercise 7](https://download.microsoft.com/download/1/6/1/161ABC6D-2CBB-4BFF-B9D8-D28B799FA8D8/Rx%20HOL%20JavaScript.pdf#page=26) · [Older RxJS](https://github.com/Reactive-Extensions/RxJS) · [Version 5 rewrite](https://github.com/ReactiveX/rxjs/blob/5.0.0/README.md) · [5.5 guide](https://github.com/ReactiveX/rxjs/blob/5.5.0/doc/lettable-operators.md) · [Release dates](https://github.com/ReactiveX/rxjs/blob/7.8.2/CHANGELOG.md)

## Historical references

Matthew Podwysocki’s ASP.NET blog records how developers used Rx in 2010. These 24 articles appear in publication order. We omit the recurring title prefix *Introduction to the Reactive Extensions for JavaScript*.

Compare *Wikipedia Lookup* with *Going Parallel with ForkJoin*. The search waits for 250 ms of quiet before switching to the next lookup. The traveller needs the status of every flight. Which replies might we lose if each new flight request cancelled the previous one?

| Date in 2010 | Article | What to look for |
| --- | --- | --- |
| 16 Feb | [Introduction to the Reactive Extensions to JavaScript](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-to-javascript/) | Comparing successive mouse positions |
| 23 Feb | [Creating Observables](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-creating-observables/) | Arrays and DOM events as sources |
| 27 Feb | [Creating Observers](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-creating-observers/) | Receiving values, errors and completion |
| 5 Mar | [jQuery Integration](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-jquery-integration/) | Listening for clicks across many elements |
| 11 Mar | [Composing Callbacks](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-composing-callbacks/) | Detecting a language before translating |
| 12 Mar | [From Blocking to Async](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-from-blocking-to-async/) | Scheduling a language lookup |
| 15 Mar | [Wikipedia Lookup](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-wikipedia-lookup/) | Waiting for quiet before switching |
| 17 Mar | [Composing deeper](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-composing-deeper/) | Excluding the original language |
| 18 Mar | [The Reactive Extensions for JavaScript Released](https://weblogs.asp.net/podwysocki/the-reactive-extensions-for-javascript-released/) | Plotting tweets on Bing Maps |
| 19 Mar | [Drag and Drop](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-drag-and-drop/) | Ending a drag on mouse release |
| 22 Mar | [jQuery Live Event Integration](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-jquery-live-event-integration/) | Handling clicks on newly added buttons |
| 2 Apr | [Extending jQuery AJAX](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-extending-jquery-ajax/) | Turning JSON requests into Observables |
| 9 Apr | [A Separation of Concerns](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-a-separation-of-concerns/) | Separating Rx from library adapters |
| 14 Apr | [Aggregation Part 1](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-aggregation-part-1/) | Testing whether any or all values match |
| 15 Apr | [Aggregation Part 2](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-aggregation-part-2/) | Counting, summing and averaging |
| 20 Apr | [New Release and Joins](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-new-release-and-joins/) | Matching pairs of key presses |
| 23 Apr | [Going Parallel with ForkJoin](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-going-parallel-with-forkjoin/) | Collecting the status of several flights |
| 4 May | [Refactoring a Game](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-refactoring-a-game/) | Moving a Pong paddle with the arrow keys |
| 11 May | [Async Method Chaining](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-async-method-chaining/) | Fetching a tweet and displaying it |
| 17 May | [Custom Schedulers](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-custom-schedulers/) | Controlling the pace of a sequence |
| 17 May | [The Final Countdown Timer](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-the-final-countdown-timer/) | Counting down to the next refresh |
| 29 May | [Wrapping the Dojo API](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-wrapping-the-dojo-api/) | Adapting Dojo events and AJAX calls |
| 5 Jun | [MooTools Integration](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-mootools-integration/) | Listening for events and making requests |
| 18 Jun | [Conditionals](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-conditionals/) | Choosing a source with If or Case |

---

[Run the request log](../README.md#run-the-station-search) · [Continue to LINQ](02-linq.md)
