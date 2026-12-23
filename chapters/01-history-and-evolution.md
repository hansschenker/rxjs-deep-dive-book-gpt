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
