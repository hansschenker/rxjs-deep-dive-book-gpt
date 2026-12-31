# RxJS Deep Dive

## From first principles to working reactive applications

**Hans Schenker** · Author and teaching direction  
**ChatGPT (OpenAI)** · AI co-author

[Start with Our RxJS Journey](chapters/00-our-rxjs-journey.md) · [Read Part I as a PDF](editions/RxJS-Deep-Dive-Part-I.pdf) · [Start Chapter 1](chapters/01-history-and-evolution.md) · [Book plan](journey.md) · [Video course](https://github.com/hansschenker/rxjs-deep-dive-course-gpt)

*First draft of Chapters 1–4 · 23 December 2026 · Examples use RxJS 7.8.2*

## Introduction · Our RxJS Journey

A snake is moving right. You press **Up**, then **Left**, before the clock ticks. Which way should it move? Now imagine typing another letter while a station search is running. Should the same rule decide what happens next?

[Read the introduction](chapters/00-our-rxjs-journey.md) · [Open the illustrated guide](editions/Our-RxJS-Journey.pdf) · [Download the PDF](https://github.com/hansschenker/rxjs-deep-dive-book-gpt/raw/refs/heads/main/editions/Our-RxJS-Journey.pdf)

The nine-page guide traces our early experiments through 26 December 2026. Its 60 links open the original explanations, code and labs. Use pages 1 and 8 for a quick overview, or try the train experiment on page 9. The introduction precedes Part I, whose page numbers stay the same.

[Our Third Step — Discovering the Principles of Reactive Computation](chapters/our-third-step.md) takes the cube analogy into a station search. Can a reply be too fast? Predict what happens at 500 ms, then check [six experiments](test/our-third-step.test.mjs) and try the [course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/our-third-step.md).

## To the reader

A traveller types **Bern**. The list shows Bern. Then Berlin appears. Two requests succeeded and the screen is wrong.

If you know a little JavaScript, you can already reason about that puzzle. What arrived? In which order? Which event should have taken away the first request’s right to change the display? You can answer those questions before you know a single RxJS operator.

That is how we will study RxJS. First we will describe a situation in ordinary language. Then we will make a promise precise enough to test. Only then will we choose the code and watch what happens. We call this sequence **intuition, specification and verification**.

We wrote this book for developers who want to make decisions about reactive programs and explain those decisions to another person. A few C# lines appear in the history of LINQ. We read them together. No .NET setup is needed.

## Part I · The origins of a reactive workflow

| Chapter | What we investigate |
| --- | --- |
| [1. RxJS history and evolution](chapters/01-history-and-evolution.md) | Why an early Microsoft search example still matters to JavaScript developers |
| [2. How LINQ influenced RxJS](chapters/02-linq.md) | How the order of two familiar operations changes both the answer and the work |
| [3. How Rx.NET influenced RxJS](chapters/03-rx-net.md) | How a common interface makes event sources, callbacks and asynchronous results composable |
| [4. RxJS from first principles](chapters/04-first-principles.md) | When to cancel a lookup, how four policies handle a competing request and who keeps the work alive |

[See the two search timelines side by side](figures/when-ber-closes.svg). The [proposed remaining chapters](journey.md) follow our RxJS Endeavour from functions and state through operator choice, verification, construction, debugging and application design. Each chapter introduces one problem. The research links are optional.

## Practical RxJS Operator Naming Scheme

The traveller types **Be**, **Ber**, **Bern** and pauses. Can we already deliver the last two edits? [Read the Chapter 4 example](chapters/04-first-principles.md#practical-rxjs-operator-naming-scheme), then [open the interactive teaching tool](https://netxpert.ch/rxjs-operator-renaming/). Start with a Behavioral Root, change one word and check your prediction in the [114-name Naming Test](https://netxpert.ch/rxjs-operator-renaming/#test).

## Composable Behaviors

Can you predict a fourth name from `mergeAll`, `mergeMapAll` and `switchAll`? [Try the missing cell](chapters/composable-behaviors.md), then check your prediction against the [61 value-based](chapters/composable-behaviors.md#value-based-operators) and [53 time-based](chapters/composable-behaviors.md#time-based-operators) names. The tables show the original RxJS 7.8.2 names alongside our teaching proposals.

## What Happens Next?

[Read the illustrated guide (PDF)](editions/RxJS-What-Happens-Next.pdf) · [Download the interactive RxJS Trace Lab](https://github.com/hansschenker/rxjs-deep-dive-book-gpt/raw/refs/heads/main/labs/CF-26-29/RxJS-Trace-Lab.html)

Two printers issue identical receipts. Half a second into the run, only one has read ticket C. **Which observation would tell you the difference?** This 11-page companion brings together CF-26 through CF-29 on CSP, continuations and reactive computation. Pages 10–11 collect Essential Statements 183–207.

Open the downloaded [RxJS-Trace-Lab.html](labs/CF-26-29/RxJS-Trace-Lab.html) in a browser. The four simulations work offline without installation. Use the slider to freeze a trace, change one setting and compare the same moment.

| Trace Lab scene | Predict before switching | Read alongside |
| --- | --- | --- |
| 01 · Queue or pace | If you disconnect during B, can another clerk still read C? | [Chapter 12 companion](chapters/readiness.md#two-rxjs-workflows-with-identical-receipts) · p. 2 |
| 02 · Who gets A? | If Hall registers first, does Desk still receive A? | [The handoff](chapters/readiness.md#who-resumes-after-the-handoff) · p. 3 |
| 03 · Reader lifetime | Desk sees A at 30 ms either way. What changes for Hall? | [Chapter 17 companion](chapters/algebra.md#3-a-lifetime-can-become-someone-elses-value) · p. 7 |
| 04 · Apple Conveyor | Why does `map` connect first when `filter` sees the first weight? | [The continuation in pipe()](chapters/readiness.md#where-is-the-continuation-in-pipe) · pp. 8–9 |

## Run the station search

Use Node.js 22 or later with npm. From a checkout of this repository, run the following commands.

```bash
npm ci
npm run demo
npm test
```

The demonstration runs locally with a virtual clock. No station service or API key is involved. Each reply is labelled with the query it answers. Chapter 2 uses a synchronous sequence. The other chapters replay the same four edits. In Chapter 4 the first reply is deliberately faster, which exposes a flaw that slow responses hide.

Open [the workflows](src/station-search.ts), [the demonstration](src/demo.ts) and [the tests](test/station-search.test.mjs) side by side. Try changing the duration of the Ber lookup in the demonstration. Keep the expectations in the tests independent of the program you are testing.

### Three replies and two batches in Chapter 1

[From the Task Parallel Library to RxJS](chapters/01-history-and-evolution.md#from-the-task-parallel-library-to-rxjs) follows three flight lookups through four coordination policies. Run `npm run demo:coordination` to compare their start and reply times. Then watch seven users in two batches. When may the sixth request start? The [workflows](src/coordination.ts) and [tests](test/coordination.test.mjs) use the same RxJS version as the station finder.

### Mouse Drag and Dictionary Suggest in Chapter 1

[Matthew Podwysocki on early Rx.NET and RxJS](chapters/01-history-and-evolution.md#matthew-podwysocki-on-early-rxnet-and-rxjs) revisits .NET Rocks! episode 558. Run `npm run demo:podcast` to see why the pencil draws B, C and E. Then watch what happens when the dictionary answers a little sooner. The [two workflows](src/podcast.ts) and [tests](test/podcast.test.mjs) run on a virtual clock without a mouse or a network connection.

### Dependent Generators and Higher-Order Observables · A companion to Chapter 2

[Where did (2,1) go?](chapters/dependent-generators.md) A passenger who leaves on day 2 can return on day 2 or 3. Turn a Haskell comprehension into three Branches and six pairs. Run `npm run demo:generators` to see which pairs survive when departures overlap. [TypeScript](src/dependent-generators.ts) · [Seven checks](test/dependent-generators.test.mjs) · [Course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/dependent-generators.md#worksheet)

### A second experiment in Chapter 3

[One unifying interface for event sources](chapters/03-rx-net.md#one-unifying-interface-for-event-sources) compares Rx.NET and RxJS. Try `npm run demo:sources` after installing the dependencies. A button, a speech callback and a ticket reader’s Promise compete to supply the first nonblank station. The [source adapters](src/station-sources.ts) are separate from the rule that chooses the station. The [tests](test/station-sources.test.mjs) cover independent subscriptions, cleanup, errors and late replies.

### Two levels of reactive computation in Chapter 4

[Follow one result, then follow the connections](chapters/04-first-principles.md#a-two-level-teaching-model). The list and the badge agree on five matches. Did the station finder request three pages or six? Run `npm run demo:pagination` to compare the two arrangements. Then move the badge to 12 ms, close the list at 15 ms or refresh during page two. The [workflow](src/pagination.ts), [virtual clock](src/pagination-demo.ts) and [tests](test/pagination.test.mjs) run locally.

### Three levels of reactive learning in Chapter 4

[Reactive Examples, Reactive Experiments and Reactive Applications](chapters/04-first-principles.md#a-three-level-teaching-model) take one station search from a prediction to a working model with two views. Run `npm run demo:flattening`. First compare [four policies on one clock](figures/flattening-policies.svg). Which one makes a 50 ms lookup finish at 350 ms? Then close the list while Bern is loading. Does the badge keep the search alive?

[Pages 33–35 of the reading edition](editions/RxJS-Deep-Dive-Part-I.pdf) · [Typed workflows](src/flattening.ts) · [Six runs](src/flattening-demo.ts) · [Tests](test/flattening.test.mjs)

### Richard Bird and the theory of lists · A companion to Chapter 5

[How far did the bike count fall?](chapters/bird-lists.md) A station opens with eight bikes and closes with ten. How did it lose seven along the way? Derive two `scan` operations from Bird’s minimum segment problem, then decide when to use `reduce`. [TypeScript](src/minimum-segment.ts) · [Tests](test/minimum-segment.test.mjs)

### From FP101x to RxJS · A companion to Chapter 5

[What Erik Meijer’s course teaches us about RxJS](chapters/fp101.md) starts with five numbers and two readers looking for 2. A gate can open at 3 ms. An auditor waits until 11 ms. Try `npm run demo:fp101` and interrupt both at 6 ms. Which requirement would a test of the final Boolean miss? [TypeScript](src/fp101.ts) · [Seven tests](test/fp101.test.mjs) · [Course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/fp101.md#worksheet)

### Fold — Abstracted Recursion

[When is 15 km final?](chapters/fold-abstracted-recursion.md) Derive a list fold, then give the same five laps to a running display and a receipt printer. Run `npm run demo:fold` and move the stop signal to find out who receives a partial total. [TypeScript](src/fold-abstracted-recursion.ts) · [Tests](test/fold-abstracted-recursion.test.mjs) · [Course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/fold-abstracted-recursion.md#worksheet)

### Fold as Abstracted Recursion and Function Composition

[Why do the same two rules give 8 and 7?](chapters/fold-composition.md) Follow a list from `foldr (+) 0` to `foldr (.) id`. Let an Observable deliver the rules one at a time. Run `npm run demo:fold-composition` to see what each reader keeps and when it can publish. [TypeScript](src/fold-composition.ts) · [Tests](test/fold-composition.test.mjs) · [Course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/fold-composition.md#worksheet)

### Curried RxJS OperatorFunctions · A companion to Chapter 6

[What can we decide before we know the opening balance?](chapters/curried-operator-functions.md) Reuse one update with two seeds. Run `npm run demo:curried` and ask why a late reader sees two messages in one pipeline and only one in the other. [TypeScript](src/curried-operator-functions.ts) · [Tests](test/curried-operator-functions.test.mjs) · [Course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/curried-operator-functions.md#worksheet)

### Configuration Composition and Operator Composition · A companion to Chapters 6 and 7

[Why does the station still send d?](chapters/configuration-composition.md) Configure one replay buffer, then chain two replay operators. The late display can show the same values in both designs even when the source runs longer. Run `npm run demo:configuration` to see the difference. [TypeScript](src/configuration-composition.ts) · [Tests](test/configuration-composition.test.mjs) · [Course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/configuration-composition.md#worksheet)

### Functional JavaScript · A companion to Chapter 6

[Why did the second reader start at four?](chapters/fizz-buzz.md) Anna saves her first FizzBuzz answer. Ben plays three rounds. How can Anna’s saved result now contain six answers? Run `npm run demo:fizz-buzz` and change how each reader keeps history. [TypeScript](src/fizz-buzz.ts) · [Six tests](test/fizz-buzz.test.mjs)

### From Promises to Subjects · A companion to Chapter 7

[Who sees 4711?](chapters/subjects.md) Apple leaves after 42. Cranberry joins after completion. Repeat Erik Meijer’s Scala exercise in RxJS, then move Cranberry one step earlier to distinguish the latest value from the final one. Run `npm run demo:subjects`. [TypeScript](src/subjects.ts) · [Ten tests](test/subjects.test.mjs)

### Functional Reactive Programming · A companion to Chapter 8

[Can the group ride together?](chapters/frp-principles.md) Follow two accounts from the Scala worksheets into RxJS. Then predict why a bike station changes its answer even though no bike moved. Follow Erik Meijer’s [five lessons on effects and Futures](chapters/frp-principles.md#experiment-3--where-do-failure-and-latency-go) through a failed lookup and a change of station. Run `npm run demo:frp`. [TypeScript](src/frp.ts) · [30 tests](test/frp.test.mjs)

[Future, Promise and Observable — Latency, Failure and Multiplicity](chapters/frp-principles.md#latency-failure-and-multiplicity) · Bern reports two bikes, then the refresh fails. Can one reader get a count while another gets an error? Compare the first count, the final count and the full sequence in the last two runs of the demo.

[The symmetry of success and failure](chapters/frp-principles.md#the-symmetry-of-success-and-failure) · Four routes to the same two bikes. What distinguishes Scala’s `map` and `flatMap` from `recover` and `recoverWith`? Then [make both lookups fail](chapters/frp-principles.md#which-error-should-the-reader-see) to see why `fallbackTo` preserves the primary error. [Try the course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/future-promise-observable.md#the-symmetry-of-success-and-failure).

### Pattern Matching in TypeScript · A companion to Chapter 8

[Why do two ticks disappear?](chapters/pattern-matching.md) Compare the Haskell equations with four TypeScript patterns. Run `npm run demo:pattern-matching` and follow the ticks at 50 and 70 ms. Only one reaches the counter. [Transition function](src/pattern-matching.ts) · [Seven tests](test/pattern-matching.test.mjs) · [Course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/pattern-matching.md#worksheet)

### Functional RxJS Programming · A companion to Chapters 9 and 16

[Which decisions belong in an operator name?](chapters/functional-rxjs-programming.md) Follow five levels of construction from a pure station rule to shared state, session history and a cancellable search. Run `npm run demo:functional` to see how Bern can still appear after the user types Basel. [TypeScript](src/functional-rxjs-programming.ts) · [Tests](test/functional-rxjs-programming.test.mjs) · [Course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/functional-rxjs-programming.md#worksheet)

### TSDoc for Functional RxJS Operators · A companion to Chapter 9

[Which message appears when the display reopens?](chapters/tsdoc-for-functional-rxjs-operators.md) Two operators have the same type and buffer size. Hover over the names, predict the first value and run `npm run demo:tsdoc`. Then find the completion time that reverses the order of two timed outputs. [Demo](src/tsdoc-for-functional-rxjs-operators-demo.ts) · [Tests](test/tsdoc-for-functional-rxjs-operators.test.mjs) · [Course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/tsdoc-for-functional-rxjs-operators.md#worksheet)

### Currying as a Design Strategy · A companion to Chapters 9 and 12

[What should the dashboard developer have to decide?](chapters/currying-as-a-design-strategy.md) Save `mergeMap(load)` once, then use `loadThreeAtOnce` or choose a custom limit. Run `npm run demo:currying-design` to find two policies with different first results and the same finish time. [Demo](src/currying-as-a-design-strategy-demo.ts) · [Tests](test/currying-as-a-design-strategy.test.mjs) · [Course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/currying-as-a-design-strategy.md#worksheet)

### Choosing by theme · A companion to Chapter 9

[What is the main theme of an RxJS operator?](chapters/operator-themes.md) A single search box can raise questions about projection, state and concurrency. Find the learner’s question in a map of 21 themes covering 114 operator names. Then test the difference between filtering values and closing a connection.

[RxJS operators as transformations](chapters/operator-transformations.md) follows four bike counts through five calculations. A second display missed the reading of 11. How can it show “Down two” when 9 arrives? Move `share()` past `pairwise()` and compare [what both displays see](test/operator-transformations.test.mjs).

### Time as an input · A companion to Chapter 10

[What survives a change of plan?](chapters/motion.md) follows a train symbol, a vehicle and a remote monitor. Run `npm run demo:motion`. Why can a train jump from 40 to 100 when both workflows cancel the same Branch? Release an accelerator between frames, then find out why five position reports produce just two gauge updates. [TypeScript](src/motion.ts) · [Tests](test/motion.test.mjs)

### Pict and RxJS as functional DSLs · Chapter 10

[Read the illustrated companion](chapters/pict-and-rxjs.md). At one second, two fish face left. Are they turning at the same speed? Compare five snapshots, then see how one picture description and one RxJS clock work together.

**Open an experiment** · [Replacement](https://netxpert.ch/rxjs-animations/#replacement) · [Reversal](https://netxpert.ch/rxjs-animations/#reversal) · [Magic Move](https://netxpert.ch/rxjs-animations/#magic-move) · [Recursion](https://netxpert.ch/rxjs-animations/#recursion) · [Evaluation](https://netxpert.ch/rxjs-animations/#evaluation)

### Combining sources · A companion to Chapter 11

[Who asked for the extra receipt?](chapters/receipts.md) Run `npm run demo:receipts` and add a press before the first total. All three rules print B for CHF 18 at 30 ms. Only one leaves the printer silent the rest of the time. [TypeScript](src/receipts.ts) · [Six runs](src/receipts-demo.ts) · [Tests](test/receipts.test.mjs)

### When another job arrives · A companion to Chapter 12

[Who decides when the next ticket can be read?](chapters/readiness.md) revisits Vincenzo Chianese’s slow consumer. Two printers finish at the same times. Disconnect them halfway through and only one has read the last ticket. Run `npm run demo:readiness`, then move `share()` across the print operation and count the copies. [TypeScript](src/readiness.ts) · [Tests](test/readiness.test.mjs)

### Which commands share a queue? · A companion to Chapter 12

[Why did Bern come back?](chapters/saved-stations.md) Every write takes 100 ms. Bern disappears at 120 ms and returns at 200 ms. Run `npm run demo:saved-stations` and change which commands wait for one another. Can Basel start at 30 ms while Bern stays in order? [TypeScript](src/saved-stations.ts) · [Seven tests](test/saved-stations.test.mjs)

### Who owns the work? · A companion to Chapter 13

[The algebra of subscriptions](chapters/subscriptions.md) · The map closes and the list still receives earthquake reports. Did the two displays share a feed? Run `npm run demo:subscriptions` to count the connections, try Erik Meijer’s three ways of managing subscriptions and see how cleanup can arrive after a connection closes. [TypeScript](src/subscriptions.ts) · [Ten tests](test/subscriptions.test.mjs)

### What can we change safely? · A companion to Chapter 17

[What can the next operator tell apart?](chapters/algebra.md) The desk display shows A at 30 ms in both runs. How can moving `take(1)` past a delay change what a second display sees? Run `npm run demo:algebra` to test a lesson from CSP about safe substitution. [TypeScript](src/algebra.ts) · [Four runs](src/algebra-demo.ts) · [Tests](test/algebra.test.mjs)

### Turn a sentence into a test · A companion to Chapter 18

**[Advanced Acceptance Test 01 — Reactive Messaging](chapters/message-order.md#advanced-acceptance-test-01--reactive-messaging)** · [Open the interactive WhatsApp simulation](https://netxpert.ch/rxjs-whatsapp/)

[Can all 100 messages arrive and the conversation still be wrong?](chapters/message-order.md) At 52 ms, Ali has sent “Take the second one.” Ayşe has seen only the first train option. Compare **Chat order** with **Arrival order**, then step forward one millisecond. Both screens now count 43 direct messages. Which one makes sense?

[TypeScript](src/message-order.ts) · [Book tests](test/message-order.test.mjs) · [Course exercise](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/AAT-01.md)

### CF-30 · The Structure of Reactive Values

[Read the Chapter 18 companion](chapters/message-order.md#the-structure-of-reactive-values) · [Open the illustrated timeline](figures/CF-30-timeline.svg) · [Follow the course lesson](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/CF-30.md)

Ayşe’s history request fails at 52 ms. Can she read the next group message before the retry even starts? Run `npm run demo:cf30` to compare [six WhatsApp-style experiments](chapters/message-order.md#run-the-six-experiments), each with 100 unique texts. Give the phone a cached copy of message 42, then try a second failed read. Which run completes with only 80 texts visible?

[Scenario](src/message-order-scenario.ts) · [Demo](src/message-order-demo.ts) · [21 checks](test/message-order.test.mjs) · [Download the offline Inbox Lab](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/raw/refs/heads/main/labs/CF-30/Inbox-Lab.html)

## How the book and course fit together

The book holds the explanations, evidence, figures and executable examples. The [video course](https://github.com/hansschenker/rxjs-deep-dive-course-gpt) turns those examples into spoken questions, screen demonstrations and pauses for predictions. The [Operator Toolbox](https://github.com/hansschenker/rxjs-operator-toolbox) provides a place to explore alternative operators independently.

Hans Schenker set the direction of the project, developed the teaching questions and chose the opening sequence. ChatGPT (OpenAI), as AI co-author, contributed research, prose, worked examples, figures and verification. The earlier teaching text *From folds to RxJS* credits **GPT-6.3 Astra** as AI co-author. The current chapters are drafts for editorial review.

The historical accounts and technical sources are linked where they are used. The station finder is our teaching example. Its times are illustrative. The [research network](https://github.com/hansschenker/rxjs-gpt-network) and [Knowledge Web](https://github.com/hansschenker/rxjs-knowledge-web) provide a path into the underlying investigations.
