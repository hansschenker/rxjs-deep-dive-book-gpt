# 2. How LINQ influenced RxJS

[RxJS Deep Dive](../README.md) · [Previous chapter](01-history-and-evolution.md) · [Next chapter](03-rx-net.md)

## What does “the first two” count?

To reproduce the problem at the station, we save the edits in a log. We add a small complication. A pasted entry has a space at each end. Here are the four entries, with quotation marks to make the spaces visible.

| Position | Recorded text | After trimming | At least two characters? |
| --- | --- | --- | --- |
| 1 | `"B"` | `"B"` | No |
| 2 | `" Be "` | `"Be"` | Yes |
| 3 | `"Ber"` | `"Ber"` | Yes |
| 4 | `"Bern"` | `"Bern"` | Yes |

The team wants to inspect the first two useful queries. A colleague sends back one query, Be. You expected Be and Ber. Who made a mistake?

Read these two instructions aloud.

1. Keep useful entries. Take the first two of those.
2. Take the first two entries. Keep the useful ones among them.

The colleague counted edits. You counted matches. Both applied the same rule for usefulness. They disagreed about where in the computation counting should begin.

### A language for asking questions

LINQ stands for Language Integrated Query. One of its lasting contributions is the ability to describe a question in small operations whose results can be used by the next operation. Our question uses projection, selection and a limit. Rearranging two of those operations produces a different, perfectly sensible question.

This chapter uses **LINQ to Objects**, which works over enumerable .NET sequences. LINQ also supports query providers that translate expressions, for example into database queries. A database engine would introduce different questions about execution. An in-memory log is enough to see the idea we want to carry into RxJS.

## Read the query in both directions

Here is our first instruction in C#. You need only three words to read it. `Select` computes a replacement, `Where` keeps a match and `Take` limits how many matches can reach the reader.

```csharp
var edits = new[] { "B", " Be ", "Ber", "Bern" };

var useful = edits
    .Select(text => text.Trim())
    .Where(query => query.Length >= 2)
    .Take(2);

foreach (var query in useful)
    Console.WriteLine(query);
```

**Read down the page for meaning.** Each text becomes a trimmed query. Short queries disappear. The first two survivors reach the console.

**Read back up for demand.** The loop asks for its first item. The limit asks the filter for one match. The filter asks the projection for an item. B is too short, so the filter asks again. Be travels back to the loop. On the next request, Ber passes. The limit is now satisfied. This traversal has no reason to inspect Bern.

This is a useful kind of laziness. Building this query describes the work. Enumerating it performs the work. Even though our array already exists, its elements need not all be examined. Other LINQ operations have different contracts. Ordering an arbitrary sequence generally requires seeing all the input before emitting the first sorted item.

### A small experiment

Move `.Take(2)` above `.Where(...)`. The filter now has access to B and Be. When it asks for another item, the limit is exhausted. The only printed result is Be.

**Further reading** · [LINQ query operators](https://learn.microsoft.com/en-us/dotnet/csharp/linq/standard-query-operators/) · [Streaming, buffering and execution](https://learn.microsoft.com/en-us/dotnet/csharp/linq/get-started/introduction-to-linq-queries#classification-table)

## Carry the question into JavaScript

In [exercise 4 of Microsoft’s early JavaScript lab](https://download.microsoft.com/download/1/6/1/161ABC6D-2CBB-4BFF-B9D8-D28B799FA8D8/Rx%20HOL%20JavaScript.pdf), students used LINQ’s Select and Where to work with mouse positions. Today we call these operations map and filter.

For a controlled comparison we use an RxJS source that can deliver all four edits during subscription. We have removed the clock from the experiment for a moment.

```ts
import { filter, map, of, take } from 'rxjs'

const edits$ = of('B', ' Be ', 'Ber', 'Bern')
const trim = (text: string) => text.trim()
const longEnough = (query: string) => query.length >= 2

const useful$ = edits$.pipe(
  map(trim),
  filter(longEnough),
  take(2)
)

useful$.subscribe(query => console.log(query))
```

A trailing `$` is our naming convention for an Observable. The two small functions know about text. The operators know when to apply those functions and what to do with their results.

The difference from the C# loop appears when we follow the second match. Here `of` pushes values to its subscriber. After forwarding Ber, `take(2)` completes its output and the connection back to this source closes. The synchronous producer observes that closure and stops. Bern exists as an argument to `of`, yet it never crosses the source connection.

| Order after trimming | Entries observed at the source | Output |
| --- | --- | --- |
| `filter` then `take` | `"B"`, `" Be "`, `"Ber"` | Be, Ber |
| `take` then `filter` | `"B"`, `" Be "` | Be |

The [companion test](../test/station-search.test.mjs) records arrivals before the first operation as well as the values delivered to the consumer. A test of the output alone could miss a source that continued to do unnecessary work.

> The position of a limit tells you what it counts. The direction of communication tells you how the work stops.

### What does comprehension mean?

Suppose the station team wants the length of **every** useful query. We could hand them the list `[2, 3, 4]`. What could we give them that would still work with tomorrow’s log?

A **comprehension** defines a collection by a rule. Here the rule is “the length of each trimmed query that has at least two characters.” Read this Python list comprehension aloud, starting with the second line.

```python
queries = ["B", "Be", "Ber", "Bern"]
lengths = [len(q) for q in queries if len(q) >= 2]
```

The expression starts with the answer we want, `len(q)`. To follow the work, start in the middle. Take a query from `queries`, test it, then evaluate the output expression for a match. For `"B"` the test fails. For `"Be"` it succeeds and the first entry in the result is `2`.

With the original edits and functions from above, RxJS puts those operations in the order in which a value encounters them.

```ts
const lengths$ = edits$.pipe(
  map(trim),
  filter(longEnough),
  map(query => query.length)
)
```

Python builds a list. The RxJS expression describes an Observable. When we subscribe, we receive `2`, then `3`, then `4` as separate values. We left out `take(2)` because the question asks for every match.

**Try it** · Imagine the user deletes the last letter of Bern. The next query is Ber again. Do we see another `3`? Yes. Both the list and the Observable preserve repeated results here. A set of lengths would still contain only three distinct numbers.

**Further reading** · [Python list comprehensions](https://docs.python.org/3/tutorial/datastructures.html#list-comprehensions) · [RxJS 7.8.2 filter](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/filter.ts) · [RxJS 7.8.2 map](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/map.ts)

## RxJS as a language for composing reactive computations

Could we teach RxJS a new word? Suppose the station team often asks for the first two useful queries. We already know how to express that request. Give the three operations a name, then use it to ask a new question. **When can we print both matches on one receipt?**

Keep `edits$`, `trim` and `longEnough` from the example above. Add `pipe` and `toArray` to the imports from `rxjs`.

```ts
const firstTwoMatches = pipe(
  map(trim),
  filter(longEnough),
  take(2)
)

const report$ = edits$.pipe(firstTwoMatches, toArray())
```

Read the two uses of `pipe` separately.

- **`pipe(...)` combines operators.** We now have one reusable operator, `firstTwoMatches`. It can go anywhere an operator from a sequence of strings to a sequence of strings fits.
- **`edits$.pipe(...)` applies operators to a source.** The result, `report$`, is another Observable. We could send it through another operator or connect a reader with `subscribe`.

Now put the clock back. Imagine the four edits arrive at 0, 40, 90 and 230 ms. The reader connects before the first edit. The input stays open until 500 ms. When can the printer act?

**At 90 ms.** The second match, Ber, makes `take(2)` complete its output. That completion tells `toArray()` to send `['Be', 'Ber']`. It also ends this reader’s connection to the edits. The user can keep typing. If the reader disconnects at 70 ms instead, no receipt comes out.

This is what we mean by **RxJS is a DSL for composing reactive computations**. A domain-specific language gives us words for a particular kind of problem. Our domain is deciding how to react as values arrive over time. TypeScript supplies the syntax. Our functions define a useful query. RxJS supplies operations for transforming, selecting, stopping and collecting. We can combine those operations and use the result as a new word in the same language.

The [same idea appears in Pict](motion.md#one-picture-one-moment). Put two pictures together and you have a picture you can place inside a larger scene. Put compatible RxJS operators together and you have an operator you can use in a larger workflow.

**Try one change** · Move `take(2)` before `filter(longEnough)`. Predict both the contents of the receipt and the time it prints. Which of those two observations would you miss by testing only the values?

**Further reading** · [Martin Fowler on embedded languages](https://martinfowler.com/bliki/DomainSpecificLanguage.html) · [RxJS 7.8.2 operator type](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/types.ts#L26-L30) · [Standalone pipe](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/util/pipe.ts#L78-L95) · [Observable.pipe](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Observable.ts#L425-L428)

### How do higher-order functions give the station team new words?

Yesterday the team wanted the first two useful queries. Today they want the first two station queries starting with **Ber**. How much of the workflow should they have to write again?

```ts
const matches$ = edits$.pipe(
  stationQueries(startingWith('Ber')),
  take(2)
)
```

Read this from the inside out. `startingWith('Ber')` supplies a rule. `stationQueries` turns that rule into an operator that trims each edit and tests the result. The familiar `take(2)` tells us when to stop. Here are the two definitions to place before that expression.

```ts
const startingWith = (prefix: string) =>
  (query: string) => query.startsWith(prefix)

const stationQueries = (accept: (query: string) => boolean) =>
  pipe(
    map((text: string) => text.trim()),
    filter(accept)
  )
```

A **higher-order function** accepts a function, returns one, or does both. Here `startingWith` returns a predicate. `stationQueries` accepts that predicate and returns an operator. The team can give a business rule a name and use it alongside ordinary RxJS operators. That is how an **embedded domain-specific language** can grow inside TypeScript. TypeScript already supplies the syntax and type checking.

**Try one letter.** With the same recording and a separate subscription for each run, change `'Ber'` to `'Be'`. Which edit closes the connection?

| Prefix | First match | Second match and completion |
| --- | --- | --- |
| `'Ber'` | Ber at 90 ms | Bern at 230 ms |
| `'Be'` | Be at 40 ms | Ber at 90 ms |

In both runs, `matches$` emits strings. The functions are higher-order because they work with functions. A **higher-order Observable** would emit Observables. We can build this little language before we need a single Branch.

**Further reading** · [Making operators with pipe](https://github.com/ReactiveX/rxjs/blob/master/apps/rxjs.dev/content/guide/operators.md#use-the-pipe-function-to-make-new-operators) · [RxJS 7.8.2 implementation of pipe](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/util/pipe.ts)

### Is a combinator always a higher-order function?

The station display now needs a query and a language. Keep the recording above and import `combineLatest` from `rxjs`. Let `language$` supply the language selected by the traveller.

```ts
const firstTwo = pipe(stationQueries(startingWith('Ber')), take(2))
const display$ = combineLatest([edits$.pipe(firstTwo), language$])
```

Both lines combine something. Only the first uses a higher-order function to do the combining.

| Question | Standalone `pipe` | `combineLatest` in this example |
| --- | --- | --- |
| What goes in? | Two operators, both functions | An array of two Observables |
| What comes out? | One reusable operator | One Observable of pairs |
| Does the function accept or return a function? | Yes, both | No |

**Higher-order** describes the inputs or output of a function. In an embedded language, **combinator** often describes a job. It builds a larger expression from smaller ones. Here `pipe` combines operators in sequence, while `combineLatest` combines the latest values of two sources. We can use the resulting operator or Observable again in another expression.

**Two queries, three pairs.** Suppose we connect once at 0 ms. German (`de`) is selected immediately. Ber arrives at 90 ms and Bern at 230 ms. The query connection closes after Bern. At 240 ms the traveller switches to French (`fr`). Can the display change again?

Yes. It has already received `['Ber', 'de']` and `['Bern', 'de']`. It now receives `['Bern', 'fr']`. The combined sequence remembers the last query and stays connected to the language selection until that source completes at 300 ms. The placement of `take(2)` tells us what it counts.

**A different use of the word.** In lambda calculus, a combinator is a closed expression. Every variable it uses is bound inside it. The identity function `(x: number) => x` illustrates this meaning. It is first-order at this type, and it uses only its own parameter.

**Read further** · [Combinators in an embedded language, section 2](https://gup.ub.gu.se/file/207636#page=5) · [Combinators in lambda calculus, section 2.2](https://plato.stanford.edu/entries/lambda-calculus/) · [RxJS 7.8.2 pipe signatures](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/util/pipe.ts#L4-L7) · [RxJS 7.8.2 combineLatest signatures](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/combineLatest.ts#L26-L39)

## How far does the comparison carry?

We can translate a surprising number of questions by recognizing their purpose. The rightmost column marks a point where an RxJS programmer needs to ask something more.

| Question | LINQ to Objects | RxJS | Follow-up question |
| --- | --- | --- | --- |
| What does each item become? | `Select` | `map` | Could the result itself be an Observable? |
| Which items qualify? | `Where` | `filter` | Can a later item qualify after a failure? |
| How many may pass? | `Take` | `take` | Which connection closes at the limit? |
| What is the final total? | `Aggregate` | `reduce` | Will the source ever complete? |
| How many arrived? | `Count` | `count` | When is that number knowable? |
| How do we collect results from many sequences? | `SelectMany` | `mergeMap` or `concatMap` | May work overlap? Must order be preserved? |

A count exposes the limit of a word-for-word translation. Calling LINQ’s `Count()` returns a number when it finishes. Applying the RxJS operator `count()` gives a new Observable that can emit the number on normal completion. While a live input is merely quiet, one more edit is always possible. A running count calls for a different question and a different operation, `scan`.

The same distinction matters for `SelectMany`. A nested traversal of ordinary collections visits one sequence after another. A remote lookup can still be running when the next query arrives. We now have a policy to choose.

### What does a reactive comprehension look like?

Imagine the departure board shows **Berlin**. Which query produced it? If we keep the query alongside each station, we can answer that question even when replies arrive out of order.

In a saved log, each query can lead us to a different list of stations. Read the two `for` clauses in this Python comprehension. The first gives us a query. The second uses **that query** to find the stations to visit.

```python
pairs = [(q, station) for q in queries for station in lookup(q)]
```

Now let each query arrive over time. Our TypeScript function `lookup(query)` returns an on-demand Observable that emits station names one at a time. We call this a **reactive comprehension** as a teaching analogy. RxJS 7.8.2 expresses the rule with ordinary operators.

```ts
const pairsFor = (query: string) =>
  lookup(query).pipe(
    map(station => ({ query, station }))
  )

const ordered$ = queries$.pipe(concatMap(pairsFor))
```

Each call to `pairsFor` describes a Branch that remembers its own query. The `map` inside it can see both names. With `queries$.pipe(map(pairsFor))` the reader would receive the Branch Observables themselves. With `concatMap` the reader receives the pairs, finishing one Branch before starting the next. This preserves the order of the nested list traversal for these on-demand lookups.

A live display has a different requirement. As soon as a new query arrives, the previous query loses the right to update the board. Keep the same pair and change one operator.

```ts
const latest$ = queries$.pipe(switchMap(pairsFor))
```

**Predict the reply.** Ber arrives at 0 ms and needs 300 ms to return Berlin. Bern arrives at 100 ms and needs 50 ms to return Bern. Each lookup emits once and completes. Compare the two workflows in separate runs.

- `ordered$` emits the pair **Ber → Berlin** at 300 ms and **Bern → Bern** at 350 ms. The second lookup waited to start.
- `latest$` closes the Ber subscription at 100 ms and emits only **Bern → Bern** at 150 ms. Closing the subscription stops delivery. Whether it also stops work outside RxJS depends on the source.

The projection answers *what should each reply contain?* The policy answers *which searches may still reply?*

**Explore further** · [All four policies on the same clock](04-first-principles.md#level-2--reactive-experiments) · [Python list comprehensions](https://docs.python.org/3/tutorial/datastructures.html#list-comprehensions) · [RxJS 7.8.2 concatMap](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/concatMap.ts) · [RxJS 7.8.2 switchMap](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/switchMap.ts)

### What does a generator have to do with bind?

Suppose the board needs only the station names. Set the query labels aside for a moment. For each query, we want every station that the query finds. What happens if one query finds no stations?

Let `queries` be a list of queries, and let `stationsFor` take one query and return a list of stations. Here are three ways to ask the same question in Haskell.

```haskell
byComprehension = [s | q <- queries, s <- stationsFor q]

byDo = do
  q <- queries
  stationsFor q

byBind = queries >>= stationsFor
```

Read `q <- queries` in two ways. In the comprehension it is a **generator clause**. In the `do` block it is a **bind statement**. Both give the rest of the expression a name for the current query. The second generator in the comprehension names each station only to pass it straight on. The last line of the `do` block can supply the list directly.

Where is the function? It is `stationsFor`. Where is the operation that uses it? It is `>>=`, pronounced **bind**. For lists, `queries >>= stationsFor` means `concatMap stationsFor queries`. Each query can contribute zero, one or many stations. An empty list contributes nothing and we move to the next query.

**Try it with three departure days.** [Dependent Generators and Higher-Order Observables](dependent-generators.md) turns `y <- [x..3]` into a Branch. Can you tell which flattening policy produced the six pairs? Give each row a clock and look for `(2,2)`.

### How do two from clauses become one SelectMany?

Put the query label back on the board. Suppose `Ber` finds both Bern and Berlin. The reader should receive two pairs, **(Ber, Bern)** and **(Ber, Berlin)**. Where does the first name come from when the second one arrives?

In Haskell, give both values a name and use them together on the last line.

```haskell
pairs = do
  q <- queries
  s <- stationsFor q
  return (q, s)
```

For lists, `return (q, s)` puts the pair in a one-element list. We can also write `pure (q, s)` here. The next station still gets its turn. Binding each station and immediately returning one pair simplifies to a map over the stations.

Read the same three lines in C# using LINQ to Objects.

```csharp
var pairs =
    from q in queries
    from s in StationsFor(q)
    select (q, s);
```

The second `from` can use the query named by the first. The final `select` says what to produce for each match. If a C# method returns this whole query, write `return pairs;` after the assignment.

Here is the [C# translation for this query shape](https://learn.microsoft.com/en-us/dotnet/csharp/language-reference/language-specification/expressions#122335-from-let-where-join-and-orderby-clauses).

```csharp
var samePairs = queries.SelectMany(
    q => StationsFor(q),
    (q, s) => (q, s));
```

The first function chooses the stations to visit. The second receives **both** the query and a station, so it can build the pair. In the [RxJS example above](#what-does-a-reactive-comprehension-look-like), `pairsFor` remembers the query and the `map` inside each Branch supplies the same projection. The choice of `concatMap` adds the rule for when the next lookup may start.

### Does every Observable need bind?

A traveller types into a search box. `fromEvent` can already deliver each edit. Subscribing installs a listener, the browser supplies the events and closing the connection removes the listener. No station lookup or JavaScript generator function (`function*`) is involved.

Now let `queries$` supply the search text and let `lookup` return a Branch of station names. Compare the two descriptions.

```ts
const branches$ = queries$.pipe(map(lookup))
const stations$ = queries$.pipe(concatMap(lookup))
```

A reader of `branches$` receives Observables. A reader of `stations$` receives station names. The second workflow has the shape of list bind and adds a rule for time. It waits for each Branch to complete before starting the next. A Branch that completes without a match lets the next query proceed. A silent Branch that stays open keeps the next query waiting.

> The Observable describes how a reader can receive values. Bind describes how one value can lead to another computation whose results reach that reader.

**Read further** · [Haskell 2010, sections 3.11 and 3.14](https://www.haskell.org/onlinereport/haskell2010/haskellch3.html) · [List bind in the Standard Prelude](https://www.haskell.org/onlinereport/haskell2010/haskellch9.html) · [GHC’s generalisation to monad comprehensions](https://ghc.gitlab.haskell.org/ghc/doc/users_guide/exts/monad_comprehensions.html) · [RxJS 7.8.2 event subscription and teardown](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/fromEvent.ts#L291-L300) · [Branch admission and completion](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeInternals.ts#L52-L121)

### From a query to departures

A traveller enters **Ber**. For every station we find, show its next departure. We already have two functions. Can we make a third one from them?

| Function | Accepts | Returns |
| --- | --- | --- |
| `lookup` | Search text | `Observable<Station>` |
| `departuresFor` | One station | `Observable<Departure>` |
| `departuresForQuery` | Search text | `Observable<Departure>` |

Here we use `type Station = string` for a station name. Why does `departuresFor(lookup(q))` fail? The timetable needs one station. The search gives us a sequence of possible matches. **Bind** lets each match determine the next computation and brings its results into one output sequence.

```ts
const departuresForQuery = (q: string) =>
  lookup(q).pipe(mergeMap(departuresFor))
```

We can now hand `departuresForQuery` to another part of the program just as we handed it `lookup`. A saved search and a live search box can both use it. Neither caller needs to know how the station names were found.

This is the idea behind **Kleisli composition**. Two functions of the forms `A → M<B>` and `B → M<C>` give us another function of the form `A → M<C>`. The letter `M` stays the same. Here it stands for `Observable`. The next section asks which laws this way of combining functions should obey.

**Does dependency mean waiting in line?** In a simulated lookup, Bern arrives at 10 ms and Berlin at 20 ms. Bern’s departure lookup takes 40 ms. Berlin’s takes 5 ms. Each lookup emits one departure and completes. Predict which one the traveller sees first.

In our RxJS 7.8.2 virtual-time check, Berlin’s departure arrived at **25 ms**, then Bern’s at **50 ms**. Each lookup waited for its own station. We chose `mergeMap` to let the two Branches overlap. In a separate run, leaving at 30 ms released the pending Bern subscription. Each run used its own on-demand sources without sharing.

**Explore** · [Kleisli composition defined using bind](https://downloads.haskell.org/ghc/8.0-latest/docs/html/libraries/base-4.9.1.0/src/Control-Monad.html) · [RxJS 7.8.2 mergeMap](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeMap.ts) · [Rx.NET and the monad laws](https://introtorx.com/chapters/algebraic-underpinnings)

### Does having sequence operators make Observable a monad?

The station finder can filter queries, transform text and count replies. Which of those operations tells us whether we can regroup two dependent searches safely?

The question behind a **monad** is which rules we can rely on when we compose computations. Start with a type constructor such as `Observable<T>` and choose two operations.

- **Unit** puts one value into the computation. In RxJS we can use `x => of(x)`.
- **Bind** takes a computation and a function that creates a new computation for each value. In Rx.NET, `SelectMany` plays this role. Its closest RxJS counterpart for overlapping Branches is `mergeMap`.

The two identity laws say that putting a single value into the computation and then applying a function should give the same result as applying the function directly, and that binding a computation to unit should leave it unchanged. **Associativity** says we can regroup two binds without changing the result. LINQ’s wider set of standard query operators includes other capabilities such as sorting and grouping.

**Try a candidate for bind.** What would happen if we chose `switchMap`? A traveller types Ber at 0 ms, shortens it to B at 100 ms, then the recording ends at 101 ms. The lookup for Ber takes 300 ms and returns Berlin. A single letter produces no query. Can Berlin still appear?

```ts
const valid = (q: string) => q.length >= 2 ? of(q) : EMPTY

const separate$ = edits$.pipe(
  switchMap(valid),
  switchMap(lookup)
)

const nested$ = edits$.pipe(
  switchMap(q => valid(q).pipe(switchMap(lookup)))
)
```

With RxJS 7.8.2, we ran each version independently against the same recording. Each lookup started on subscription. No work was shared.

| Grouping | What happens when B arrives? | What reaches the reader? |
| --- | --- | --- |
| Separate | B produces no value for the second switch. The Berlin lookup stays connected. | Berlin and completion at 300 ms |
| Nested | B closes the entire Ber Branch, including its lookup, before the length check. | Completion at 101 ms, with no station |

The difference is visible even if we ignore the clock. One reader gets Berlin and the other gets no station. **Regrouping changed what B could cancel.** That single counterexample rules out `switchMap` as a general monadic bind. Other choices of bind need their own checks.

**Read further** · [Erik Meijer and Gavin Bierman on LINQ and monad comprehensions](https://gavinbierman.github.io/assets/pdf/cacm2011.pdf) · [The three monad laws](https://downloads.haskell.org/ghc/9.12.4-rc1/docs/libraries/base-4.21.2.0-747f/Control-Monad.html#t:Monad) · [Return and SelectMany in Rx.NET](https://blog.ploeh.dk/2025/03/03/reactive-monad/) · [How RxJS 7.8.2 switches Branches](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/switchMap.ts#L98-L123) · [What can the next operator tell apart?](algebra.md)

### Check your understanding

A source offers B, Be and then silence forever. Our first-two-matches query has produced Be. Does it complete? **No.** It still needs another match or a terminal notification. An explicit cancellation can close the connection silently.

**Historical comparison** · [LINQ families across three generations of Rx](https://github.com/hansschenker/rxjs-dna/blob/main/docs/linq-history.md) · [RxJS 7.8.2 take](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/take.ts)

---

[Run both orders](../README.md#run-the-station-search) · [Continue to Rx.NET](03-rx-net.md)
