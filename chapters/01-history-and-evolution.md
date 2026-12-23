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
| By April 2010 | Matthew Podwysocki is demonstrating Rx for JavaScript, including coordinating several independent results. |

The dates describe different events. An insight can precede an implementation. A preview can precede a stable release. The April article documents a JavaScript release already in circulation.

**Historical sources** · [Meijer’s foreword, pp. xiii–xiv](https://api.pageplace.de/preview/DT0400.9781491931622_A28389484/preview-9781491931622_A28389484.pdf#page=15) · [C# history](https://learn.microsoft.com/en-us/dotnet/csharp/whats-new/csharp-version-history#c-version-30) · [DevLabs announcement](https://devblogs.microsoft.com/dotnet/reactive-extensions-and-parallel-extensions/) · [Early JavaScript example](https://weblogs.asp.net/podwysocki/introduction-to-the-reactive-extensions-for-javascript-going-parallel-with-forkjoin/)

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

---

[Run the request log](../README.md#run-the-station-search) · [Continue to LINQ](02-linq.md)
