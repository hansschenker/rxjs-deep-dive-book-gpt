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

---

[Run the experiments](../README.md#run-the-station-search) · [What comes next](../journey.md)
