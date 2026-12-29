# 4. RxJS from first principles

[RxJS Deep Dive](../README.md) · [Previous chapter](03-rx-net.md) · [The rest of the journey](../journey.md)

## What would make a reply correct?

Return to the traveller. The text in the box has said Bern since 230 ms. A reply for Ber arrives at 300 ms. The next lookup will start at 330.

Ask two people to finish the sentence “Show results for the latest …” One says **search we started**. The other says **text the traveller entered**. At 300 ms, the latest search is Ber and the latest text is Bern. Both people have used the word “latest” correctly.

A first-principles approach begins by identifying the things we can observe and the rule that connects them. We can observe an edit, the start of a lookup, a reply and the closing of a view. We can also observe that a particular amount of time has elapsed. We must decide which of those events changes permission to display a reply.

### A contract for this station finder

1. Every edit immediately invalidates every earlier lookup.
2. An edit can start a lookup after 100 ms without a newer edit.
3. Only a reply belonging to the current edit may reach the view.
4. Leaving the view closes its connection and releases any pending timer or lookup owned by that connection.

We set aside Chapter 2’s minimum length. Even B can start a lookup if the traveller pauses. The lookup is on demand and produces one reply. A lookup failure ends the result with an error. The test input ends normally at 500 ms. When it ends we let the current work finish. We will test leaving the view separately.

**One boundary matters.** This contract decides which *new* replies may reach the view. It does not clear a result that has already been painted. If the product also requires old suggestions to disappear on each keystroke, the view needs an explicit clear or loading action.

## Represent the smallest useful history

A list of strings records the order of the edits. To decide whether a pause lasted 100 ms, we need a little more information. Attach a time to each value.

| Time since connection | Value | Earliest lookup if undisturbed |
| --- | --- | --- |
| 0 ms | B | 100 ms |
| 40 ms | Be | 140 ms |
| 90 ms | Ber | 190 ms |
| 230 ms | Bern | 330 ms |

The sequence of pairs `(time, value)` is a useful record of one execution. The program also needs to know how that execution began, how it ends and which work each connection owns. Two identical lists of pairs can conceal different cancellations.

### How much must the program remember?

Imagine doing the job by hand with one index card. On each edit, put away the old card. Write the new query and its deadline. When the deadline comes, start the lookup and attach its receipt to that card. Accept an answer only for the card still on the desk.

There are three useful situations. The desk is empty, a card is waiting for its deadline, or a card has a lookup in progress. A new edit replaces either kind of card. Closing the desk releases everything on it. We have just described a small state machine.

Why a card for each edit? Suppose someone types Ber, then Bern, then Ber again. A late reply to the first Ber has the right spelling for the third edit. Text equality would let it through. Separate connections let us distinguish those two occurrences without understanding German or knowing anything about trains.

> A value tells us what arrived. Its connection tells us which occurrence of work delivered it.

## Build a rule that almost works

A lookup is a function from a query to an Observable of replies. We call each such Observable a **Branch**. The RxJS documentation also uses the term *inner Observable*. In our lab a reply contains the query it answers so we can see exactly which Branch delivered it.

Start with a tempting description. Wait until typing pauses, then switch to the lookup for the most recently admitted query.

```ts
const results$ = input$.pipe(
  debounceTime(100),
  switchMap(lookup)
)
```

At 190 ms Ber passes the quiet-period test. At 230 the next edit enters `debounceTime`. It cannot reach `switchMap` until 330. During that interval the Ber Branch is still connected.

In Chapter 1 this lookup took 240 ms. For this experiment make it faster. A reply now takes only 110 ms. Keep the Bern reply at 50 ms.

| Time | What reaches the switch | Consequence |
| --- | --- | --- |
| 190 ms | Ber | Start the Ber lookup. |
| 230 ms | Nothing | Bern is waiting for quiet. |
| 300 ms | A reply from the active Branch | Ber reaches the view. |
| 330 ms | Bern | Start the Bern lookup. |
| 380 ms | A reply from the active Branch | Bern reaches the view. |

The switch used the most recent query it received. We delayed the very signal it needed to retire the old lookup.

This workflow is a good answer to the first person’s requirement. Our chosen contract belongs to the second person.

**Check the implementation** · [switchMap in RxJS 7.8.2](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/switchMap.ts)

## Give each edit its own waiting time

Move the switch to the place where every edit arrives. Let the new Branch own both the wait and the lookup. Replacing that Branch releases whichever part is active.

```ts
const results$ = input$.pipe(
  switchMap(query =>
    timer(100).pipe(
      switchMap(() => lookup(query))
    )
  )
)
```

Read from the outside in. The outer switch sees every edit. Each timer emits once. Its one emission opens the lookup. The inner switch has no competing timer values to arbitrate in this example. The outer switch is the one enforcing freshness.

At 40 ms the timer for B closes. At 90 the timer for Be closes. Ber survives long enough to start a lookup at 190. At 230 the entire Ber Branch closes. The next timer starts immediately and opens the Bern lookup at 330. Its answer reaches the view at 380.

| Event | Switch after quiet | Switch on every edit |
| --- | --- | --- |
| Ber lookup starts | 190 ms | 190 ms |
| Ber connection ends | 300 ms, completed | 230 ms, cancelled |
| Replies delivered | Ber at 300, Bern at 380 | Bern at 380 |
| Result completes | 500 ms | 500 ms |

![Switching after quiet emits Ber at 300 ms. Switching on each edit cancels the Ber lookup at 230 ms. Both emit Bern at 380 ms.](../figures/when-ber-closes.svg)

### What did we actually cancel?

The lookup in the lab uses an RxJS timer. Unsubscribing releases the scheduled work. A real network adapter must connect its teardown to a cancellation facility if the transport is to stop. The server might have acted already. Closing a subscription cannot reverse a completed side effect.

That distinction is one reason we can switch freely between suggestions but should ask a different question before switching between payment instructions or edits that must all be saved.

## Test the connection as well as the answer

Set the Ber latency back to 240 ms. A reply would arrive at 430. This time **both** switching policies deliver only Bern at 380. Did they do the same work?

| Observation | Switch after quiet | Switch on every edit |
| --- | --- | --- |
| Ber connection opens | 190 ms | 190 ms |
| Ber connection closes | 330 ms | 230 ms |
| Time connected | 140 ms | 40 ms |

The display alone cannot reveal the extra 100 ms. A test that records the lifetime of the Branch can. Try these two experiments next.

**Leave at 350 ms.** In the immediate-switch version, the Bern lookup has been active for 20 ms. Unsubscribing closes it. The observer receives neither Bern nor a completion message.

**End the input at 100 ms.** Keep the first three edits and use the 110 ms lookup. Waiting before the switch releases Ber on completion, starts the lookup at 100 and delivers at 210. Switching first leaves the current timer alive. The lookup starts at 190 and delivers at 300. Each result completes with its reply. Ending the input and leaving the view are different instructions.

### Five questions for the next workflow

**Description.** Which edits and replies are related? **Composition.** Does the wait sit inside or outside the replaceable Branch? **Activation.** Who connects? In this lab each subscription runs its own workflow, with no sharing. **Execution.** Which event or deadline moves the work forward? **Termination.** Which connection ends, for what reason, and who observes it?

The word *latest* sounded precise at the beginning. We can now improve it. A new edit immediately retires the previous Branch. A quiet interval permits the next lookup to start. Two separate decisions needed two separate places in our program.

**Explore** · [Station search source](../src/station-search.ts) · [Independent expectations](../test/station-search.test.mjs) · [Five dimensions](https://github.com/hansschenker/rxjs-cf/blob/main/docs/CF-15.md)

## A two-level teaching model

A traveller sees five matches in the station list. A small badge beside the list also says **5**. The station finder received the matches in three pages. How many page requests did it make?

Try drawing the search twice. In the first drawing, follow a single result and predict what happens next. In the second, add every input and every display. Which connections can start work, keep it alive or bring it to an end?

### Level 1 — Computational movement

**Line · Branch · Loop**

Cover the list and watch just the badge. Start a fresh clock when the search supplies its first address, `/first`. Each request takes 10 ms, returns one page and completes. A to E stand for five station matches.

| Request | Reply time | Matches on this page | Next address |
| --- | --- | --- | --- |
| `/first` | 10 ms | A, B | `/middle` |
| `/middle` | 20 ms | C, D | `/last` |
| `/last` | 30 ms | E | `null` |

**Line.** Hand the badge the list `[A, B]`. It displays **2**. Computing the length moves the result along the Line. It opens no request.

**Branch.** Hand the search an address instead. Connecting to the request opens a Branch. Ten milliseconds later it delivers a page and closes.

**Loop.** Read the first page again. Its matches go into the list. Its next address tells us which request to make. Apply the same rule to each page that arrives.

**Pause at 20 ms.** What number can you write on the badge? What address can you write on the next request?

The badge shows **4**. The request for `/last` has started. At 30 ms, E brings the count to **5**. We keep E even though the page has no successor. An empty page with a next address gives us the opposite case. The count stays the same and the search continues.

A running total would be enough for the badge alone. The traveller also needs the full list, so we keep all the matches. The next request depends on just one link. In RxJS, `expand` follows the links and `scan` remembers the matches.

### Level 2 — Computational topology

**Line · Branch · Loop · Split · Join**

Uncover the list and add a Refresh button. Keep the first drawing. Mark where paths meet and where they separate. That arrangement of connections is the *topology* of this workflow.

```mermaid
flowchart TD
  S[Search] --> J[Join]
  R[Refresh] --> J
  J -->|first address| B[Latest search Branch]
  B --> P[Request a page]
  P -->|Loop via next address| P
  P -->|matches| A[Accumulate matches]
  A --> D[Split the shared snapshot]
  D --> L[List]
  D -->|Line| C[Count matches]
  C --> V[Badge]
```

**Join.** Either input can supply a first address. `merge` lets a search start without waiting for a refresh. A refresh and a page link both supply addresses. The refresh starts a new search. The page link continues the current one.

**Split.** The list takes the accumulated matches. The badge takes their length. Both can use one snapshot. A Branch starts work. At this Split, a second display can join work already under way.

Here is the part of [`createResults`](../src/pagination.ts) that makes those decisions visible. `loadPage` describes an on-demand request. `appendItems` adds the page’s matches to a fresh copy of the list. `countItems` reads its length.

```typescript
const loadNextPage = (page: Page) =>
  page.next === null ? EMPTY : loadPage(page.next)

const items$ = merge(searches$, refreshes$).pipe(
  switchMap(firstUrl => loadPage(firstUrl).pipe(
    expand(loadNextPage, 1),
    scan(appendItems, initialItems)
  )),
  shareReplay({ bufferSize: 1, refCount: true })
)

const count$ = items$.pipe(
  map(countItems)
)
```

`expand` passes each page forward and applies `loadNextPage` to it. The **1** allows one projected request at a time. `EMPTY` contributes no successor. If the inputs stay open, the Join can still receive a new search after the last page.

**Refresh at 15 ms.** Suppose Refresh supplies `/other` while `/middle` is pending. The Join admits the address. `switchMap` closes the old search Branch, including its pending request. The old search never asks for `/last`. Because `scan` lives inside the Branch, the new list at 25 ms is **[X]**. Until that reply arrives, the replay buffer still holds **[A, B]**. What would the list contain at 25 ms if we moved `scan` outside the Branch?

### Three requests or six?

Run `npm run demo:pagination` after `npm ci`. For the first two runs, leave Refresh alone and connect both displays at 0 ms. Each time the list grows from A and B to all five matches. Each time the badge shows **2, 4, 5** at **10, 20, 30 ms**. Now count the lines labelled `request`.

| How the views connect | Requests | What is shared? |
| --- | ---: | --- |
| Both use one call to `createResults` | 3 | One search and its accumulated list |
| Each uses its own call to `createResults` | 6 | Each view runs its own search |

Both versions contain `shareReplay`. It matters **which instance** the views connect to. Constructing the workflow starts no requests. The first subscription activates it.

**Move just the badge to 12 ms.** In the shared version, the list has already received A and B. The replay buffer holds that snapshot. When does the badge first show 2?

| Badge connection | Shows 2 | Shows 4 | Shows 5 |
| --- | ---: | ---: | ---: |
| Same workflow as the list | **12 ms** | 20 ms | 30 ms |
| Separate workflow | **22 ms** | 32 ms | 42 ms |

The separate badge waits 10 ms for its own first page. This works because `of('/first')` supplies the address to each new subscriber. A live search event at 0 ms could pass before the separate badge connects.

**Close the list at 15 ms.** If the list was the only observer, `refCount: true` releases the active connection and cancels page two. If the badge joined the same workflow at 12 ms, it keeps the request alive and reaches **5**. A network adapter must support cancellation for the underlying transfer to stop.

> **Follow one result to understand movement. Follow the connections to understand who shares the work.**

Run `npm test` to check the predictions. The [pagination tests](../test/pagination.test.mjs) record when each page request opens and closes as well as what each display receives. For the refresh exercise, moving `scan` outside `switchMap` would keep the first two matches and produce **[A, B, X]**.

**Explore** · [Virtual-time experiment](../src/pagination-demo.ts) · [CF-24 teaching model](https://github.com/hansschenker/rxjs-cf/blob/78b42f84a204729dd78b58f6717a8300a3774c11/docs/CF-24.md#two-level-teaching-model) · [RxJS 7.8.2 expansion](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/expand.ts) · [Sharing and replay](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/shareReplay.ts)

## A three-level teaching model

**Reactive Examples · Reactive Experiments · Reactive Applications**

Try [Drag and drop](https://github.com/hansschenker/rxjs-examples/blob/7f03671b43c2fe8985481342d33f9c407060ee6d/src/samples/dragndrop.ts) in our [collection of 25 RxJS examples](https://github.com/hansschenker/rxjs-examples/blob/7f03671b43c2fe8985481342d33f9c407060ee6d/README.md#three-levels-of-reactive-learning). Press the token, move it, release it and keep moving. The token stops. A second press starts another drag. You have just identified the lifetime of one gesture.

How far can we take that observation? In the [two-level model](#a-two-level-teaching-model) we followed a result and then its connections. We can use both ways of reading a workflow at every level of learning. What changes is the question we ask.

| Learning level | Question | Evidence |
| --- | --- | --- |
| Reactive Examples | What happens when I do this? | One observable behavior I can predict and reproduce |
| Reactive Experiments | Which decision accounts for the difference? | The same inputs under different rules, with replies and connection times recorded |
| Reactive Applications | Which rules must work together, and who owns the work? | Several views sharing state, recovering from failure and releasing work when they leave |

### Level 1 — Reactive Examples

**Observe one behavior.** A traveller changes **Ber** to **Bern**. Our rule says that only the latest request may supply a reply. Can Berlin still appear after Bern?

Reset the clock. Earlier we studied how long to wait after an edit. Here we start with requests already issued. There is no wait for quiet. A lookup begins when we connect to it and gives one reply before completing.

| Request | Arrival | Time from connection to reply |
| --- | ---: | ---: |
| A · Ber | 0 ms | 300 ms |
| B · Bern | 100 ms | 50 ms |

At 100 ms the new request closes A and starts B. **Bern arrives at 150 ms.** Nothing arrives at 300 ms.

Suppose a colleague shows you just the reply at 150 ms. Could you tell whether A ever started? Could you even tell whether A is still running? Leave the clock running and look at the connections.

### Level 2 — Reactive Experiments

**Keep the arrivals and durations fixed. Change one policy.** Give each run its own virtual clock. The input completes at 101 ms. A is still active when B arrives in every run.

Before reading the results, write down two decisions for each rule. *Does B start now, later or never? May A still reply?* These are the decisions a flattening operator makes when a new value could open another Branch.

![Four timelines show A and B overlapping, A closing early, B waiting until A finishes, and B never starting.](../figures/flattening-policies.svg)

| Policy | Operator | Decision at 100 ms | Replies in order | Result completes |
| --- | --- | --- | --- | ---: |
| Allow overlap | `mergeMap` | Start B alongside A | B at 150 ms, A at 300 ms | 300 ms |
| Only latest | `switchMap` | Close A, then start B | B at 150 ms | 150 ms |
| Queue | `concatMap` | Keep B waiting until A completes | A at 300 ms, B at 350 ms | 350 ms |
| Ignore while busy | `exhaustMap` | Let A continue and discard B | A at 300 ms | 300 ms |

The first two rows look identical at 150 ms if you watch only replies. Look back to 100 ms. In the first row A is still connected. In the second it has already closed. That single difference determines whether Berlin can come back.

**How can a 50 ms lookup finish at 350 ms?** B arrives at 100 ms, spends 200 ms in the queue and starts at 300 ms. Only then does its 50 ms clock begin. The input’s completion at 101 ms tells us that no more requests will arrive. Each result waits for the work its rule accepted.

**Try removing the overlap.** Move B to 400 ms and complete the input at 401 ms. Which rule did we use if A replies at 300 ms and B at 450 ms? All four produce that trace. To tell the rules apart, give them a decision to make while A is active.

#### Where did All go in mergeMap?

Read the first row again. At 100 ms the traveller has typed **Bern**, and the lookup for **Ber** is still running. Where does the second lookup come from? Who keeps the first one alive?

Hans proposes **`mergeMapAll`** to make the behavior explicit in the operator name. If you already understand `merge`, `map` and `All`, you can predict what the combination does. Read it aloud as *map each query to a Branch, then merge all the Branches*. Here is the first row written two ways with the standard RxJS names.

```typescript
const branches$ = requests$.pipe(map(lookup))
const replies$ = branches$.pipe(mergeAll())

const sameReplies$ = requests$.pipe(mergeMap(lookup))
```

Subscribe to each version in a separate run. What would you receive if you subscribed to `branches$` alone? Two lookup descriptions. `mergeAll()` connects to those Branches and delivers their replies in one sequence.

- **Map** answers *which Branch?* The function `lookup` describes a search for the query that just arrived.
- **Merge** answers *may they overlap?* Yes. When B starts, A stays connected. Bern arrives at 150 ms and Berlin at 300 ms.
- **All** in `mergeAll` tells us to *flatten one level*. With `merge(a$, b$)` we supply them up front. With `mergeAll()` one sequence supplies them over time. We can start A before we even know what the traveller will type next.

Hans keeps `All` visible in all four teaching names. Cover the first word in each one. What stays the same?

> **Policy + Map + All**  
> The **policy** decides whether and when to project an input and which Branches stay connected. **Map** projects each admitted input to a Branch. **All** flattens one level into a single output sequence.

Uncover the policy. B arrives at 100 ms while A is active. Put a log inside `lookup`. When will you see B in the log?

| Teaching name | RxJS 7.8.2 import | When does `lookup(B)` run? |
| --- | --- | --- |
| `mergeMapAll` | [`mergeMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeInternals.ts#L53-L71) | At 100 ms with the default limit. A stays connected. |
| `concatMapAll` | [`concatMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/concatMap.ts#L82) | At 300 ms, when A completes. B waits in the queue. |
| `switchMapAll` | [`switchMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/switchMap.ts#L102-L108) | At 100 ms, just after the connection to A closes. |
| `exhaustMapAll` | [`exhaustMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/exhaustMap.ts#L84-L91) | Never. B arrives while A is active. |

Now try `map(lookup), exhaustAll()`. The log shows B at 100 ms even though only A replies. The separate `map` has already called `lookup(B)` by the time `exhaustAll()` ignores the Branch. The three parts of a teaching name describe responsibilities. The policy determines when the projection runs.

**What decisions describe this behavior?** We use three questions to design the station search.

> **Behavior = Family + Policy + Parameterization**

In the teaching name `mergeMapAll`, the first word tells us the policy. The rest describes the job. The arguments tell us which search to run and how many may run at once.

| Part | Question | Our station search |
| --- | --- | --- |
| Family | What job needs doing? | **Flatten.** Map each admitted query to a Branch and deliver the replies in one sequence. |
| Policy | What if another query arrives? | **Merge.** Allow the new Branch to run alongside the first when there is room. |
| Parameterization | Which Branch and how much room? | **`lookup, 2`** gives us the search function and a limit of two active Branches. |

Try changing just the **2** in `mergeMap(lookup, 2)` to **1**. The name stays the same. Can Bern still arrive before Berlin? Now B must wait for A to finish.

Our [Operator Redesign example](https://github.com/hansschenker/rxjs-operator-redesign/blob/a07d74e9720cb25f4ef24a0fec6a5764825c5827/research/RD-07-RESPONSIBILITY-AREAS.md#five-levels-three-practical-examples) puts the family first. Write `flattenD('merge', lookup, 2)` there and [the implementation](https://github.com/hansschenker/rxjs-operator-redesign/blob/a07d74e9720cb25f4ef24a0fec6a5764825c5827/src/families/coordination.ts) calls `mergeMap(lookup, 2)` in RxJS 7.8.2.

#### Does the family have to come first?

Cover the word `merge` in the four names below. What does the rest of each name tell us about the work?

| RxJS name | Family in our project | What the ending tells us |
| --- | --- | --- |
| [`mergeWith`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeWith.ts) | Forward | Supply other sequences alongside the source. |
| [`mergeAll`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeAll.ts) | Flatten | The source already supplies Branches. |
| [`mergeMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeMap.ts) | Flatten | Supply a function that describes a Branch for each admitted value. |
| [`mergeScan`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeScan.ts) | Scan | Use the current state and input to describe a Branch. Its outputs update the state. |

Uncover `merge`. In every row it tells us that work may overlap. The same word appears in [three families](https://github.com/hansschenker/rxjs-operator-redesign/blob/a07d74e9720cb25f4ef24a0fec6a5764825c5827/research/family-candidates.tsv). Now hold `Map` fixed and change `merge` to `switch`. The family stays the same, but the previous search loses its connection when the next one arrives.

**Our first naming experiment.** For the [Flatten family](https://github.com/hansschenker/rxjs-operator-redesign/blob/a07d74e9720cb25f4ef24a0fec6a5764825c5827/research/RD-04-FUNDAMENTAL-FAMILIES.md#2-design--candidate-family-map), try putting the family first and changing one word at a time. Only the first column gives the names to import from RxJS. The last column shows the family-first names we tried.

| Original operator name | Family | Policy | Parameterization | Suggested name |
| --- | --- | --- | --- | --- |
| `mergeMap` | Flatten | Allow overlap | `lookup`, optional limit | `flattenMergeMap` |
| `concatMap` | Flatten | Queue | `lookup` | `flattenConcatMap` |
| `switchMap` | Flatten | Keep only the latest | `lookup` | `flattenSwitchMap` |
| `exhaustMap` | Flatten | Ignore while busy | `lookup` | `flattenExhaustMap` |

Read down the last column. The middle word predicts what happens when **Bern** arrives while **Ber** is active. The final word tells us to supply a function that describes a Branch. If the inputs are already Branches, we can drop that word. The proposed `flattenMerge(2)` reads as RxJS `mergeAll(2)`.

#### Practical RxJS Operator Naming Scheme

Cover `flatten` in the last column. Can you still predict what happens when **Bern** arrives? Now cover `merge`, `switch`, `concat` or `exhaust` instead. Which decision just disappeared?

A **family** groups operators that do a similar job. A **Behavioral Root** names the action or strategy we want the reader to recognize first. We kept the familiar roots from our [earlier naming plan](https://github.com/hansschenker/rxjs-operator-renaming-claude/blob/d75b5d4febe6debc7001a75810080960243bc264/README.md#2-the-suffix-grammar-closed-vocabulary) and gave the two optional parts different jobs.

> **Operator Name = Behavioral Root + [Explicit Behavioral Modifier] + [Explicit Input Form]**

The brackets mean optional. Keep a familiar name such as `map` when its meaning is already clear. Add a word when it answers a question the reader would otherwise have to ask. Some roots, such as `withLatestFrom`, are familiar phrases. Read endings in context too. In `takeUntil(stop$)`, `Until` points to a stopping signal. In `distinctUntilChanged()`, `UntilChanged` describes a comparison with the last accepted value. Our proposal `distinctConsecutive` makes that comparison easier to spot.

**Read one name from left to right.** The traveller types **Be**, **Ber**, **Bern**. We want to keep the final two edits. Try reading our proposed `takeLastCount(2)` one part at a time.

| Part | Question | What the name tells us |
| --- | --- | --- |
| [Behavioral Root](https://netxpert.ch/rxjs-operator-renaming/) | What do we do? | `take` keeps part of the sequence. |
| [Explicit Behavioral Modifier](https://netxpert.ch/rxjs-operator-renaming/#modifier) | Which part? | `Last` selects from the end. |
| [Explicit Input Form](https://netxpert.ch/rxjs-operator-renaming/#form) | What does the number measure? | `Count` asks for a number of values. |

> **Operator call = operator name(arguments)**

The **2** is our choice. Now imagine the traveller pauses after typing **Bern**. Have we received the last two edits yet?

Run the same recorded edits twice. Each run has its own connection. The recording sends **Be** at 0 ms, **Ber** at 100 ms and **Bern** at 200 ms. It completes at 300 ms.

| Teaching proposal | RxJS 7.8.2 call | What reaches the observer |
| --- | --- | --- |
| `takeCount(2)` | `take(2)` | **Be** at 0 ms, then **Ber** at 100 ms. The result completes and disconnects at 100 ms. |
| `takeLastCount(2)` | `takeLast(2)` | At 300 ms, **Ber** and **Bern** arrive as two separate values, followed by completion. |

A pause leaves room for another edit. Only completion establishes which edits were last. Disconnect at 250 ms and the second observer receives nothing, including no completion. That is why `takeLast(2)` on a search box that stays open cannot keep a live display of the two most recent edits.

**Who supplies the Control Source?** Suppose the traveller presses Save at 150 ms and again at 250 ms. Start the recording again and pause just after the second Save. Both versions below have delivered the same two Batches, `[Be, Ber]` and `[Bern]`. How could we tell them apart?

| Teaching name | RxJS 7.8.2 call | Connections to the live Save sequence so far |
| --- | --- | --- |
| `bufferSignal` | `buffer(save$)` | One. We supply the Control Source directly and stay connected. |
| `bufferWhen` | `bufferWhen(() => save$)` | Three in succession. The factory runs for the first Batch and again after each Save. |

Even when the factory returns the very same Observable, each new Batch makes a fresh connection. Let the recording finish at 300 ms and both versions deliver one final empty Batch before completion.

**Signal** means we supply a Control Source directly. **When** means we supply a factory or selector that returns one. For example, the proposed `auditWhen` calls a selector with the value that opens a waiting period. In RxJS we write `audit(selectDuration)`.

**How much can one word say?** In [`bufferCount`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/bufferCount.ts), *Count* tells us to measure a Batch in values. Feed it 1, 2, 3, 4, 5 and complete. With `bufferCount(3)` we get `[1, 2, 3]` and `[4, 5]`. With `bufferCount(3, 2)` we get `[1, 2, 3]`, `[3, 4, 5]` and `[5]`. Why does 3 appear twice? The second argument starts a new Batch every two values.

> **A name can tell us what to vary. The arguments tell us what we chose.**

**Try the [interactive teaching tool](https://netxpert.ch/rxjs-operator-renaming/).** Start with `map` and predict the result before revealing it. Then compare `mergeMap` and `mergeAll` in the [114-name Naming Test](https://netxpert.ch/rxjs-operator-renaming/#test). The test keeps both spellings. In `mergeMap`, the modifier `Map` tells us that a projection describes a Branch for each admitted query. In `mergeAll`, the input form `All` tells us that the source already supplies Branches. Both flatten. Saying `mergeMapAll` aloud helps us remember that shared step.

> **A well-designed operator name makes implicit behavior explicit, reveals the expected input form and enables the programmer to predict the behavior before consulting the documentation.**

[Essential Statement 210](https://github.com/hansschenker/rxjs-cse-glossary/blob/15e36b32c2ae84525101689b85827c84b50e07bd/ESSENTIAL-STATEMENTS.md#practical-rxjs-operator-naming-scheme) · [The two-column comparison](https://github.com/hansschenker/rxjs-operator-renaming/blob/1b3e90f9427d1eeeb25717a63cb9f26b285816a5/practical-naming.md#naming-test) · [Check the predictions in RxJS 7.8.2](https://github.com/hansschenker/rxjs-operator-renaming/blob/1b3e90f9427d1eeeb25717a63cb9f26b285816a5/scripts/predictions.test.mjs) · [Try the exercise in Lesson 4](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/04-first-principles.md#practical-rxjs-operator-naming-scheme)

#### Learning and combining base behaviors

Hans proposes a rule for the whole vocabulary.

> **An operator’s name should show every policy it applies. Give each base behavior a consistent name so readers can learn it once and combine it with others.**

Suppose the traveller types **Bern** while **Ber** is still loading. Only the latest search may answer. Which name would you build? First choose the policy. Then look at what the source supplies.

| Policy | The source supplies Branches | The source supplies queries that need a projection |
| --- | --- | --- |
| Allow overlap | `mergeAll` | `mergeMapAll` |
| Queue | `concatAll` | `concatMapAll` |
| Only latest | `switchAll` | `switchMapAll` |
| Ignore while busy | `exhaustAll` | `exhaustMapAll` |

**Read across to build a name.** Start with `switchAll`. If the source supplies queries, insert `Map` to describe the lookup. We get `switchMapAll`, written `switchMap(lookup)` in RxJS 7.8.2. Both versions flatten one level, so both keep `All`.

**Read down to change one decision.** Keep `MapAll`. Now every query must wait its turn. Replace `switch` with `concat`. A reader who knows the pieces can predict `concatMapAll` before seeing it run.

**Test the rule on another family.** Our [earlier proposal](https://github.com/hansschenker/rxjs-operator-renaming/blob/main/practical-naming.md#read-the-name) `takeLastCount(2)` leaves one question open. When may the two edits appear? Try `takeLastCountOnComplete(2)`. `Last` tells us which edits to keep. `OnComplete` tells us when to deliver them. The number stays in the argument list. In the recording above, [`takeLast(2)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/takeLast.ts) delivers both edits at 300 ms.

Some policies hide in defaults. Replay the same edits with [`throttleTime(250)`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/throttleTime.ts). Call that choice `throttleLeadingOnlyTime(250)` and we can predict **Be** at 0 ms. Turn on [trailing delivery](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/throttle.ts) as well. The teaching name changes to `throttleLeadingAndTrailingTime(250)`. Now **Bern** also arrives at 250 ms. The duration stayed the same. The delivery policy changed.

[Try the missing name in Composable Behaviors](composable-behaviors.md). Use the [value-based](composable-behaviors.md#value-based-operators) and [time-based](composable-behaviors.md#time-based-operators) tables to see where the same words recur. Then come back to the queue and count the calls to `lookup`.

#### Where does the queue sit?

Return to the two lookups for **Ber** and **Bern**. Allow just one active lookup. Put a log inside `lookup` and another where the search starts on subscription. Predict the two times for B.

| Workflow | Calls `lookup('Bern')` | Starts B | Receives Bern |
| --- | ---: | ---: | ---: |
| `mergeMap(lookup, 1)` | 300 ms | 300 ms | 350 ms |
| `map(lookup), mergeAll(1)` | 100 ms | 300 ms | 350 ms |

The first queue holds the query **Bern**. The second holds the **description of its lookup**. If we disconnect at 120 ms, neither starts B. Only the second has already called `lookup('Bern')`.

[RxJS 7.8.2 · mergeMap](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeMap.ts) · [mergeAll](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeAll.ts) · [Where RxJS queues a value](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeInternals.ts)

#### Can B finish before we connect to it?

The [Scala course worksheets](https://github.com/vasnake/Principles-of-Reactive-Programming/blob/66b432473a81342569394c331fc092b8f39505de/worksheets/src/main/scala/ws4.5RXOperators.sc#L103-L114) lead to a revealing experiment. The [course example](https://github.com/headinthebox/CourseraCodeSamplesReactiveProgramming/blob/312ae41b44f6c4519b8bb1a048a88ee05149c7d0/src/test/scala/coursera/rx/EarthQuakes.scala#L26-L41) takes a sequence of earthquake reports and looks up a place for each one. Each lookup has one eventual outcome, a Future. The reports form an Observable sequence. The function `withCountry` takes another function as an argument. The caller chooses how to combine the Branches, by merging or concatenating them.

Look closely at [where the lookup starts](https://github.com/headinthebox/CourseraCodeSamplesReactiveProgramming/blob/312ae41b44f6c4519b8bb1a048a88ee05149c7d0/src/test/scala/coursera/geocode/Geocode.scala#L20-L39). The code sends the request while mapping the report. Its [adapter](https://github.com/headinthebox/CourseraCodeSamplesReactiveProgramming/blob/312ae41b44f6c4519b8bb1a048a88ee05149c7d0/src/test/scala/coursera/rx/ToObservable.scala#L10-L26) uses an `AsyncSubject` to keep the completed result available to a later subscriber. The [interval example](https://github.com/headinthebox/CourseraCodeSamplesReactiveProgramming/blob/312ae41b44f6c4519b8bb1a048a88ee05149c7d0/src/test/scala/coursera/rx/Nested.scala#L37-L54) works differently. Each interval waits for a subscription before its clock starts.

**Try both timings with our station names.** Keep A at 0 ms and B at 100 ms. A takes 300 ms and B takes 50 ms. These are our RxJS 7.8.2 timings. Cover the last column. When can the reader see Bern?

| When the lookup starts | How we combine replies | B starts | B is ready | What the reader sees |
| --- | --- | ---: | ---: | --- |
| When the query arrives | `mergeAll()` | 100 ms | 150 ms | B at 150 ms, A at 300 ms |
| When the query arrives | `concatAll()` | 100 ms | 150 ms | A then B, both at 300 ms |
| When its Branch gets a subscriber | `concatAll()` | 300 ms | 350 ms | A at 300 ms, B at 350 ms |

In the middle row, **B finishes 150 ms before we connect to its result**. The subject remembers it. In the final row, `defer` places the start inside the Branch. Now the request itself waits. To check a concurrency limit, record when work starts as well as when the answers appear.

<details>
<summary>Verify the three timings with a virtual clock</summary>

After `npm ci`, run this in Bash from the book directory. Each run has a fresh clock and one reader. The scheduled jobs stand in for independent requests. Closing a subscription to a subject leaves its scheduled job running. For the final two checks, close the reader at 120 ms. In the middle row both requests still finish. In the bottom row B never starts because its factory is still waiting.

```bash
node --input-type=module <<'JS'
import assert from 'node:assert/strict'
import { AsyncSubject, concatAll, defer, map, mergeAll } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

const trace = (when, flatten, closeAt) => {
  const clock = new TestScheduler(() => {})
  const starts = [], ready = [], shown = []
  clock.run(({ cold }) => {
    const start = id => {
      starts.push([id, clock.now()])
      const answer = new AsyncSubject()
      clock.schedule(() => {
        ready.push([id, clock.now()])
        answer.next(id)
        answer.complete()
      }, id === 'A' ? 300 : 50)
      return answer
    }
    const branch = id => when === 'arrival' ? start(id) : defer(() => start(id))
    const reader = cold('a 99ms b|', { a: 'A', b: 'B' }).pipe(
      map(branch), flatten()
    ).subscribe(id => shown.push([id, clock.now()]))
    if (closeAt != null) clock.schedule(() => reader.unsubscribe(), closeAt)
  })
  return { starts, ready, shown }
}

const eager = trace('arrival', concatAll)
const delayed = trace('subscription', concatAll)
const merged = trace('arrival', mergeAll)
assert.deepEqual(eager.starts, [['A', 0], ['B', 100]])
assert.deepEqual(eager.ready, [['B', 150], ['A', 300]])
assert.deepEqual(eager.shown, [['A', 300], ['B', 300]])
assert.deepEqual(delayed.starts, [['A', 0], ['B', 300]])
assert.deepEqual(delayed.ready, [['A', 300], ['B', 350]])
assert.deepEqual(delayed.shown, delayed.ready)
assert.deepEqual(merged.starts, eager.starts)
assert.deepEqual(merged.shown, eager.ready)
const closedEarly = trace('arrival', concatAll, 120)
assert.deepEqual(closedEarly.ready, eager.ready)
assert.deepEqual(closedEarly.shown, [])
assert.deepEqual(trace('subscription', concatAll, 120).starts, [['A', 0]])
console.dir({ eager, delayed, merged }, { depth: null })
JS
```

</details>

**One outcome can contain many items.** In the [Wikipedia Suggestions assignment](https://github.com/vasnake/Principles-of-Reactive-Programming/blob/66b432473a81342569394c331fc092b8f39505de/w4/suggestions/src/main/scala/suggestions/gui/WikipediaApi.scala#L18-L32), the result of one successful search is a list. The [adapter](https://github.com/vasnake/Principles-of-Reactive-Programming/blob/66b432473a81342569394c331fc092b8f39505de/w4/suggestions/src/main/scala/suggestions/observablex/ObservableEx.scala#L14-L22) delivers that list as one value. A sequence of search terms gives us repeated opportunities to start a lookup. Compare [one reading and a sequence of readings in the course](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/a011f00f5c84cfadb6115cb7f0ba13c9ed9a977b/course-outline.md#level-2--reactive-programming).

### Level 3 — Reactive Applications

**Choose a policy and give the work an owner.** The traveller needs one current list and a count beside it. Choose the only-latest rule. Return B to 100 ms. This time a reply contains matching stations. Bern has two matches in our example, **Bern** and **Bern Wankdorf**.

The list and badge connect at 0 ms. Both read the same model. The idle model and each loading action give the list an empty array and the badge a zero. That explains the two zeros at 0 ms. A new search clears any earlier names immediately.

**Close the list at 120 ms.** B has been running for 20 ms. Who still needs its answer?

| What remains connected? | What happens to B? | What happens at 150 ms? |
| --- | --- | --- |
| The badge | Its subscription keeps the shared search alive. | The badge shows **2** and completes. |
| Neither view | Closing the last connection cancels B’s timer at 120 ms. | No reply reaches either view. |

The earlier search let a lookup error end the workflow. Here we want the traveller to be able to try again. A failed lookup produces a **failed** action within its own Branch. If the input is still open, the next request can start. The [recovery test](../test/flattening.test.mjs) lets Bern fail and then successfully finds Zürich HB.

The [examples gallery](https://github.com/hansschenker/rxjs-examples/blob/7f03671b43c2fe8985481342d33f9c407060ee6d/src/main.ts) makes a similar ownership decision. Switch an active timer from Demo to TypeScript. The demo closes. Return to Demo and you get a fresh model. Ask the same question in both domains. *Which connection still needs this work?*

### Verify the decisions

Run these commands in the book directory with Node.js 22 or later. The [demonstration](../src/flattening-demo.ts) uses virtual time and local replies.

```bash
npm ci
npm run demo:flattening
npm test
```

In runs 1–4, compare `arrive`, `start`, `cancel` and `reply`. Find the cancellation of A and the run in which B never starts. The [tests](../test/flattening.test.mjs) check the two Branch subscriptions separately from the replies. In runs 5 and 6, find the last connection to close at 120 ms. A timer can release its scheduled work. Stopping a real transfer depends on the network adapter, and closing a connection cannot undo work already done on a server.

Read the [four workflows](../src/flattening.ts) side by side. Each accepts the same request sequence and the same lookup function. Then find the rule we selected inside `createStationFinder`.

```typescript
const model$ = requests$.pipe(
  switchMap(load),
  scan(update, initialModel),
  startWith(initialModel),
  shareReplay({ bufferSize: 1, refCount: true })
)

const list$ = model$.pipe(map(readStations))
const count$ = model$.pipe(map(countStations))
```

In **Model–View–Update**, `load` supplies actions. The pure `update` function decides what each action means. `scan` remembers the resulting model. The first view activates the workflow. Sharing before the Split lets a second view read the latest model without starting another lookup.

**One last prediction.** Go back to the queue. The input completes at 101 ms. What if the only observer leaves at 120 ms? The active lookup closes, the waiting request never starts and the observer receives no completion. Compare that with the 350 ms finish when the observer stays.

> **The domain changes. The reactive computation model remains the same.**

**Explore** · [Original four-policy experiment](https://github.com/hansschenker/rxjs-examples/blob/7f03671b43c2fe8985481342d33f9c407060ee6d/tests/experiments.test.ts) · [Three levels of reactive learning](https://github.com/hansschenker/rxjs-examples/blob/7f03671b43c2fe8985481342d33f9c407060ee6d/README.md#three-levels-of-reactive-learning) · [Essential Statements 173–175](https://github.com/hansschenker/rxjs-cse-glossary/blob/143b1bcc39c8812b521f00579f1ac867d3ee1599/ESSENTIAL-STATEMENTS.md#what-the-rxjs-examples-teach)

*Hans Schenker, author · ChatGPT (OpenAI), AI co-author.*

---

[Run the experiments](../README.md#run-the-station-search) · [What comes next](../journey.md)
