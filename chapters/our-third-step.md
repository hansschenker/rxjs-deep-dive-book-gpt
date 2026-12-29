# Our Third Step — Discovering the Principles of Reactive Computation

[Our RxJS Journey](00-our-rxjs-journey.md#learning-to-solve-the-cube) · [Course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/our-third-step.md) · [Run the experiment](#verify-the-prediction) · [Essential Statements 241–243](https://github.com/hansschenker/rxjs-cse-glossary/blob/main/ESSENTIAL-STATEMENTS.md#our-third-step)

*Companion to the introduction · RxJS 7.8.2 · Hans Schenker and ChatGPT (OpenAI), AI co-author*

We know how to turn the faces of a Rubik’s Cube. We can recognize the pieces by their colors. Now someone hands us a fresh scramble and asks, **“Which move would you make next, and why?”**

That question marks the hardest step in our RxJS journey. We might know the name, parameters and implementation of every operator and still hesitate when a traveller asks for a better station search. Our third step is learning to **derive a reactive computation from an intention**, explain each choice and check it against the original request. The fourth step will be teaching someone else to do this for an unfamiliar problem.

## Intuition · Two decisions hidden in one sentence

> When a user enters a new search term, immediately invalidate the previous search and wait 300 milliseconds before starting the new search.

Cover the word *immediately*. Waiting for a pause and then switching to a new lookup sounds reasonable. Uncover it. What should happen to a reply that comes back **during** the pause?

The traveller types **Ber** at 0 ms. At 300 ms we start its lookup. At 400 ms the traveller adds **n**. We now have two decisions to make.

| Decision | Event that decides it | Time |
| --- | --- | --- |
| When does Ber lose permission to update the screen? | The edit that changes the text to Bern | 400 ms |
| When may the Bern lookup begin? | The end of 300 ms without a newer edit | 700 ms |

A reply for Ber is due at 500 ms. The box already says Bern. We can decide that the reply must stay off the screen before we know the name of a single operator.

> **The event that invalidates an ongoing computation determines where its cancellation policy must be applied.**

For this search, the part of the workflow that can close an old lookup must see every edit. If we make the edit wait first, we delay the very information needed to cancel the lookup.

## Specification · What must be true?

**Given** a lookup for Ber that started at 300 ms and would reply at 500 ms,  
**when** the traveller enters Bern at 400 ms and makes no further edits,  
**then** the connection to Ber closes at 400 ms, the Bern lookup starts at 700 ms and only its reply reaches the display, at 750 ms.

We use one reader and one on-demand lookup per admitted edit. The input recording finishes at 800 ms. Closing the view early releases the work that reader owns. In a real application an adapter must support cancellation to stop the underlying work. A server may already have acted. Clearing an answer already on the screen would be another requirement.

### Twelve principles to investigate

These are questions we use to construct and challenge a solution. The search shows how each question changes a decision.

| Principle | Question | Decision for this example |
| --- | --- | --- |
| Transformation | What changes and what must survive? | Extract the text while preserving every edit, even a repeated spelling. |
| Composition | Which steps belong together? | Give each edit its own wait followed by its lookup. |
| Algebra | Can we change the order and preserve the behavior? | Moving the wait before cancellation changes what can appear at 500 ms. |
| State | What must we remember? | Which edit owns the current wait or lookup. |
| Time | Which event starts the clock? | Measure the quiet period from the latest edit. |
| Concurrency | What may run at the same time? | Each reader follows at most one active search Branch. |
| Cancellation | Which event takes permission away? | A newer edit immediately retires the older Branch. |
| Lifetime | What starts and ends the work? | Connecting activates the workflow. Leaving releases the pending timer or lookup. |
| Topology | How are the parts connected? | The wait and the lookup sit inside the same replaceable Branch. |
| Distribution | Who shares the execution? | This example has one reader. A second independent connection would start its own work. |
| Parameterization | Which choices are fixed and which come from input? | The wait is 300 ms. Each edit supplies a new query and starts a new wait. |
| Verification | What evidence could disprove our design? | A stale reply, a late cancellation or a lookup that starts after the reader leaves. |

### Derive the composition

A browser adapter can use `fromEvent` to receive edits and `map` to extract the text. Our test starts with that sequence of strings, so we can substitute a virtual clock and a recorded set of edits.

| Intention | RxJS choice | Reason |
| --- | --- | --- |
| Retire earlier work on every edit | Outer `switchMap` | It sees the edit as soon as it arrives and disconnects the earlier Branch. |
| Wait before starting the new search | `timer(300)` inside that Branch | A newer edit can interrupt the wait itself. |
| Use the term that survived the wait | Inner `switchMap` to `search(term)` | The timer emits once and opens the lookup. The outer switch owns replacement. |

```ts
const results$ = searchTerms$.pipe(
  switchMap(term =>
    timer(300).pipe(
      switchMap(() => search(term))
    )
  )
)
```

Read the parentheses as a statement about lifetime. Everything inside the outer switch belongs to one edit. The same replacement rule works while the timer is running and while the lookup is running.

[Chapter 4](04-first-principles.md#give-each-edit-its-own-waiting-time) uses a 100 ms pause. The [same two TypeScript workflows](../src/station-search.ts) take 300 ms here. The parameter changes. The reason for putting the timer inside the Branch stays the same.

## Verify the prediction

Compare that composition with `debounceTime(300)` followed by `switchMap(search)`. Each run gets an identical input recording. Check the connection times as well as the replies.

| Observation | Switch after the pause | Switch on each edit |
| --- | --- | --- |
| Ber starts | 300 ms | 300 ms |
| Bern arrives at 400 ms | Ber stays connected | Ber closes immediately |
| Ber would reply at 500 ms | Ber reaches the screen | No reply |
| Bern starts and replies | 700 ms and 750 ms | 700 ms and 750 ms |

**Now make the first lookup slower.** If Ber would reply at 850 ms, both displays show only Bern at 750 ms. One workflow kept Ber connected until 700 ms. The other released it at 400 ms. Looking only at the display would hide the difference.

The [six checks](../test/our-third-step.test.mjs) include moving the Ber reply through every whole millisecond from 401 to 699. The 299 cases deliberately leave out simultaneous events at the boundaries. Another check replaces the timer before it fires. A final check closes the reader at 350 ms and verifies that both the input and the active lookup disconnect silently.

From a checkout of the book, run the following commands. The experiment uses the RxJS 7.8.2 virtual clock and makes no network requests.

```bash
npm ci
npm run build
node --test test/our-third-step.test.mjs
```

The [RxJS 7.8.2 implementation of switchMap](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/switchMap.ts#L98-L116) shows where the old connection closes. The [debounceTime implementation](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/debounceTime.ts) shows when the pending edit can reach the next step.

## From an experiment to a principle

We observed a stale reply, related it to the order of two events and proposed a cancellation rule. We derived a workflow and tried to break it by changing the reply time. When a prediction fails, we revisit the assumption that produced it. When it holds, we record what we tested and take the principle to another domain.

Consider a document editor. A new edit makes the previous **preview** obsolete. Cancelling the old preview follows the same reasoning as the station search. Now suppose the editor must **archive every accepted revision in order**. A new edit adds an obligation. It leaves the previous one intact. If each write completes successfully, `concatMap` can queue the writes. Failure handling and durable storage still need their own rules.

The transferable question is **what does the next event do to work already in progress?** The answer selects the policy.

### How our research contributes

| Research | What it helps us do |
| --- | --- |
| [Conceptual Foundations](https://github.com/hansschenker/rxjs-cf), [operator specifications](https://github.com/hansschenker/rxjs-operator-specs) and [operator themes](operator-themes.md) | Identify the parts, their responsibilities and their relationships. |
| [Algebra of Programming](https://github.com/hansschenker/rxjs-algebra-of-programming) and [the vocabulary](https://github.com/hansschenker/rxjs-vocabulary) | Investigate which changes preserve behavior. Explain a family, strategy, policy and parameters. |
| [Reactive Knowledge Units](https://github.com/hansschenker/rxjs-rku) and [machine-readable records](https://github.com/hansschenker/rxjs-rag) | Record reusable behavior for people and software. |
| [Reactive Intention Model](https://github.com/hansschenker/rxjs-rim) and [Reactive Intention Language](https://github.com/hansschenker/rxjs-ril) | Describe what the person wants before choosing an implementation. |
| [Reactive BDD](https://github.com/hansschenker/rxjs-bdd) and [Mealy machines to test cases](https://github.com/hansschenker/rxjs-mealy-to-testcase) | State the expected behavior and derive checks independently of the implementation. |
| [RxJS Construction Engine](https://github.com/hansschenker/rxjs-cse) | Our aim is to make this reasoning executable, with choices a person can inspect and results they can verify. |

## Can we solve a fresh scramble?

Give a learner a requirement they have never seen. Can they work through these seven steps?

1. Identify the reactive responsibilities. Who produces, decides and consumes?
2. Determine the transformations. What should change and what must survive?
3. Select strategies and policies. What may overlap, wait or be replaced?
4. Determine the parameters. Which are fixed and which come from control signals?
5. Derive the composition. Where must each decision see its input?
6. Justify each choice. What would change if two steps traded places?
7. Verify independently. Which values, times and connections would reveal a mistake?

[Try the course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/our-third-step.md) before reading its worked answers. Then revisit [the construction exercise in the book plan](../journey.md#21--construct-and-check-a-workflow).

## Essential Statements

> The first step teaches us how RxJS works. The second step teaches us what RxJS provides. The third step teaches us how to reason with RxJS.

> The objective of the third step is to discover the principles that transform reactive intentions into correct reactive computations.

> The ultimate test of understanding is the ability to derive a solution to a problem we have never encountered before.

[Read Statements 241–243 in the glossary](https://github.com/hansschenker/rxjs-cse-glossary/blob/main/ESSENTIAL-STATEMENTS.md#our-third-step) · [Return to the introduction](00-our-rxjs-journey.md#learning-to-solve-the-cube) · [Begin Chapter 1](01-history-and-evolution.md)
