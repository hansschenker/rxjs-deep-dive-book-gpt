# 1. RxJS history and evolution

[RxJS Deep Dive](../README.md) · Part I · [Next chapter](02-linq.md)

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

An insight can precede an implementation. A preview can precede a stable release. The 2010 dates refer to Podwysocki’s articles. On 15 March, three days before he reported the DevLabs release, he showed how to search Wikipedia as you type.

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

Our traveller needed every flight status. Back at the station finder, what should happen to the reply for `Ber` once the traveller has asked for `Bern`?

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
