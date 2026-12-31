# Where RxJS Deep Dive goes next

[Book](README.md) · [Video course](https://github.com/hansschenker/rxjs-deep-dive-course-gpt) · [Research map](https://github.com/hansschenker/rxjs-gpt-network)

## Before Chapter 1

[Our RxJS Journey](chapters/00-our-rxjs-journey.md) follows two arrow keys from a game of Snake to a question about what a program should remember. The [illustrated introduction](editions/Our-RxJS-Journey.pdf) includes 60 links for readers who want to explore an example in depth. The plan below begins with the station search in [Chapter 1](chapters/01-history-and-evolution.md).

[Our Third Step — Discovering the Principles of Reactive Computation](chapters/our-third-step.md) follows one intention through twelve questions and a test. Use its [seven steps](chapters/our-third-step.md#can-we-solve-a-fresh-scramble) again when you reach Chapter 21.

## How to read the plan

Chapters 1–4 are available as a first draft. Chapters 5–24 below are a proposed route through the RxJS Endeavour. Each starts from an observable problem and ends with something the reader can check. The linked research gives the longer argument. Readers can follow the book without learning the notation of every research project.

One example carries the opening part. A traveller typing Bern sometimes gets Berlin back. The next parts deliberately change the domain. A rule that works for station suggestions can lose a payment, while a rule that protects payments can leave a search box several replies behind.

## Part I · Where RxJS came from

| Chapter | Question | Evidence |
| --- | --- | --- |
| [1 · History and evolution](chapters/01-history-and-evolution.md) | How can two successful requests produce the wrong screen? | A request log and a historical search example |
| [2 · The influence of LINQ](chapters/02-linq.md) | What does a limit count? | Reverse two operations and inspect which inputs were read. |
| [3 · The influence of Rx.NET](chapters/03-rx-net.md) | How can very different event sources be composed? | Choose one station from three sources, then compare two timing rules on four edits. |
| [4 · From first principles](chapters/04-first-principles.md) | Which event makes a result stale? Who keeps a request alive? | [Count page requests across two displays](chapters/04-first-principles.md#a-two-level-teaching-model), then [compare four policies and build a shared station finder](chapters/04-first-principles.md#a-three-level-teaching-model). |

[Chapter 2 companion · Dependent Generators and Higher-Order Observables](chapters/dependent-generators.md) follows a return ticket through a Haskell list comprehension and four RxJS policies. Which row is still active when the next departure arrives?

[Chapter 4 companion · Composable Behaviors](chapters/composable-behaviors.md) asks how much of a lookup’s behavior you can predict from its name. Compare the two naming tables and test what happens before the lookup starts.

## Part II · From familiar JavaScript to reactive computation

### 5 · From folds to RxJS

A bicycle station starts with eight bikes. The changes are +3, −2 and +1. The dispatcher needs 11, 9 and 10 as they happen. The accountant needs 10 at closing. Use one update function with `scan` and `reduce`. Ask what happens if the station never closes. This is our entry into functional abstractions of iteration.

[How far did the bike count fall?](chapters/bird-lists.md) follows Richard Bird’s *An Introduction to the Theory of Lists*. Two histories show the same record. One more departure reveals why the dispatcher needs to remember a second number.

[From FP101x to RxJS](chapters/fp101.md) uses Erik Meijer’s membership exercise to derive two ways to search the same input. When is one match enough? Change the ending of a run to test both the answer and the lifetime of the connection.

[Fold — Abstracted Recursion](chapters/fold-abstracted-recursion.md) starts with a runner's distance and a lap count. Extract the recursive pattern, then use one addition rule to drive a display and a receipt printer. Why can the display already show 15 km when the printer still has nothing to send?

[Fold as Abstracted Recursion and Function Composition](chapters/fold-composition.md) connects Chapters 5 and 6. A fold can remember a score or a rule that works on any starting score. Send the same two functions to four readers. Predict which answers survive a failure and which wait for completion.

### 6 · Functions, operators and composition

Start with a temperature conversion. Move it from a single value to an array and then to an Observable. Distinguish calling a function, configuring `map` and composing a pipeline. Predict which function runs at construction and which runs for each arrival. Read the type of the whole composition from its pieces.

[Curried RxJS OperatorFunctions](chapters/curried-operator-functions.md) follows a deposit from an update rule to a configured operator. Reuse the rule for two accounts. Then give a shared stream to two readers. Who owns the count when the second reader joins?

[Why did the second reader start at four?](chapters/fizz-buzz.md) follows one FizzBuzz rule from JavaScript into RxJS. Give each reader a fresh game, then check whether a result saved in the first round still tells the truth.

### 7 · From event sources to connections

Compare a saved list, an interval and a button. Describe what exists before subscription, what subscribing starts and what is already happening outside the program. Follow `next`, `error` and `complete` downstream. Follow subscription and teardown towards the producer. Remove a listener and confirm what keeps running.

[Configuration Composition and Operator Composition](chapters/configuration-composition.md) connects Chapters 6 and 7. Two displays leave at 6 ms. Why can the source still be running at 7 ms? Compare the replay seen by a late reader and the lifetime of the source.

[From Promises to Subjects](chapters/subjects.md) follows three readers through Erik Meijer’s example. What can a reader learn by connecting one step before completion instead of one step after it?

### 8 · State remembers a history

Turn button clicks into actions. Merge additions and removals, then use a pure update function and `scan` to obtain a stream of models. Show exactly when the initial model becomes visible. Introduce feedback by asking which later action a full station should cause.

[Principles of Functional Reactive Programming in RxJS](chapters/frp-principles.md) compares the Scala course’s account signals with an RxJS total. Then two displays share a bicycle count. What should change when one rider decides to walk?

[Pattern Matching in TypeScript](chapters/pattern-matching.md) turns a counter’s four decisions into a transition function. Add a reset button to expose two missing decisions, then follow a tick through two displays to learn which connection is still open.

**Explore further** · [First Principles](https://github.com/hansschenker/rxjs-from-first-principles) · [Functional programming](https://github.com/hansschenker/rxjs-fp) · [State machines](https://github.com/hansschenker/rxjs-statemachine) · [Communication](https://github.com/hansschenker/rxjs-cf/blob/main/docs/CF-16.md)

## Part III · Decide what should flow, when and to whom

### 9 · Find an operator by intention

Begin with “stop adjacent repeats” and “show each station once”. Compare `distinctUntilChanged` and `distinct` on A, A, B, A. Use the 42 Essential Computations as a navigation aid. The 13 value, 14 time and 15 concurrency entries tell readers where to look. One API can serve several intentions.

[Functional RxJS Programming](chapters/functional-rxjs-programming.md) uses five levels of construction to turn a policy into a reusable operator. Work out which decisions are fixed by `replayWhileObserved(1)` and which can still change. Then compare the station count, message history and search workflows.

[TSDoc for Functional RxJS Operators](chapters/tsdoc-for-functional-rxjs-operators.md) asks which parts of a policy you can predict from a name, a type and a hover. Keep the capacity fixed and close the last display. What does the next reader receive?

[Currying as a Design Strategy](chapters/currying-as-a-design-strategy.md) asks who should decide the concurrency limit. Keep a loader as `mergeMapLoad`, name the three-load policy and check which report reaches a dashboard first.

[Choose by theme](chapters/operator-themes.md). Ask what needs to change, what must be remembered and which work can overlap. The 21 teaching themes group the 114 names in our operator catalog by the question each helps answer.

[RxJS operators as transformations](chapters/operator-transformations.md) asks what changes and what stays the same for one reading, a whole sequence and two overlapping readers. Predict who remembers the previous bike count.

### 10 · Time as an input

Give four operators the same burst of pointer movements. Predict the first value, last value, silence and completion for each rule. Change the clock or replace a fixed delay with a control source. Distinguish scheduling the connection from scheduling the delivery of notifications.

[What survives a change of plan?](chapters/motion.md) is a working companion to this chapter. Redirect a moving train symbol, release the accelerator between frames and give two views of a vehicle different update rates.

[Pict and RxJS as functional DSLs](chapters/pict-and-rxjs.md) follows the motion experiments. Compare two fish at the same instant. Decide what a picture must remember, when a clock should run and what a new playback command should cancel. [Try all five experiments](chapters/pict-and-rxjs.md#five-experiments).

### 11 · Combining sources

A shopping basket has quantity, price and a print button. Which change should recalculate a total, and which should print a receipt? Compare `combineLatest`, `withLatestFrom`, `zip` and `forkJoin`. Change the first arrival and completion of one input to expose hidden assumptions.

[Who asked for the extra receipt?](chapters/receipts.md) is a working companion to this chapter. Add a press before the first total. Three operators now agree at the next press. Which ones printed while nobody touched the button?

### 12 · When another job arrives

Return to [Chapter 4’s four-policy experiment](chapters/04-first-principles.md#a-three-level-teaching-model). A file upload can overlap, a save must queue, a search can replace a Branch and a second submit may be ignored. Choose among `mergeMap`, `concatMap`, `switchMap` and `exhaustMap` for each case. Limit active uploads and count what remains queued.

[Who decides when the next ticket can be read?](chapters/readiness.md) compares a CSP handoff with two RxJS workflows. Locate a waiting ticket, then find out why two displays can make a printer run twice.

The [What Happens Next? guide and Trace Lab](README.md#what-happens-next) connect this experiment to sharing in Chapter 13 and safe rewrites in Chapter 17. Start at 500 ms and change only the rule for reading the next ticket.

[Why did Bern come back?](chapters/saved-stations.md) compares one queue per command kind, one for everything and one per station. Two runs leave the same stations on screen. The time Basel starts tells them apart.

### 13 · Who owns the work?

Put two displays beside an apple conveyor. Connect the second display late. Move `share` from before to after `scan`, then try a one-value replay with explicit reference counting. Track producer starts, shared state, what a late arrival sees and when the last consumer leaves.

[The algebra of subscriptions](chapters/subscriptions.md) follows two earthquake displays. Predict which connection closes first, then use Meijer’s three arrangements to decide what happens to A when B arrives.

### 14 · Stopping, failing and trying again

A lookup fails while the user is still typing. Place recovery inside a Branch, then outside the switch. Predict which future edits are still accepted. Move a stop signal across the same boundary. Distinguish completion, failure, explicit unsubscription and resubscription.

**Explore further** · [Operator Toolbox](https://github.com/hansschenker/rxjs-operator-toolbox) · [Decision tree](https://github.com/hansschenker/rxjs-decision-tree) · [Time families](https://github.com/hansschenker/rxjs-tof) · [Reactive lifetime](https://github.com/hansschenker/rxjs-cf/blob/main/docs/CF-07.md)

## Part IV · Describe and verify behavior

### 15 · Read the entire workflow

Draw one workflow from five perspectives. What is described? How does it compose? Who connects? What executes? How does each connection end? Use a diamond-shaped dependency to explain how a view can briefly combine values from two different changes.

### 16 · Separate strategy, policy and parameters

Compare the structure of four operators that each create a Branch. The type signatures alone leave important choices open. State the strategy, choose a rule for competing work, set a capacity or duration and predict the observable consequences. Separate these levels from the five perspectives in Chapter 15.

### 17 · What can we change safely?

Fuse two pure, value-only projections and check the result. Repeat with an index-aware function across a filter. Compare the values, order, time and resources. Introduce algebra and parametricity through the assumptions required to justify a refactoring.

[What can the next operator tell apart?](chapters/algebra.md) moves a delay across a selection. Watch a second display reveal a change of lifetime, then test when a projection can move across a batch boundary.

### 18 · Turn a sentence into a test

Take the sentence “a new edit invalidates a search immediately”. Write a Given–When–Then example before choosing code. Draw a short state table and record an expected subscription interval. Learn what a marble diagram can show and what an output-only assertion misses.

[Advanced Acceptance Test 01 — Reactive Messaging](chapters/message-order.md#advanced-acceptance-test-01--reactive-messaging) · [Interactive WhatsApp simulation](https://netxpert.ch/rxjs-whatsapp/)

Predict what Ayşe can read after a reconnect. Change one display rule and find the first instant when the two conversations differ, even though both finish with the same 100 message IDs.

[CF-30 · The Structure of Reactive Values](chapters/message-order.md#the-structure-of-reactive-values) returns to the two chats. Use the [illustrated timeline](figures/CF-30-timeline.svg) to predict who sees the next group text during a failure. Run [six experiments](chapters/message-order.md#run-the-six-experiments) and decide what each one tells us about responsiveness, resilience and changing a design.

### 19 · Read and build an operator

Follow one operator through its contract, source and tests. Trace what it remembers and when it releases resources. Give a commonly repeated composition a domain name. Compare a standard implementation and a functional teaching implementation against the same expectations.

**Explore further** · [Sixteen foundations](https://github.com/hansschenker/rxjs-cf/blob/main/docs/CF-01-16-INSIGHTS.md) · [Five levels](https://github.com/hansschenker/rxjs-5-levels) · [Algebra](https://github.com/hansschenker/rxjs-algebra-of-operations) · [Behavior specification](https://github.com/hansschenker/rob-sn) · [Marble-driven design](https://github.com/hansschenker/rxjs-mdd) · [Clean Code](https://github.com/hansschenker/rxjs-clean-code)

## Part V · From intention to a working application

### 20 · Ask the missing question

A product owner asks us to “keep the latest”. Revisit the two meanings in Chapter 4. Record the source, trigger, value, cardinality, time, concurrency, cancellation and termination decisions in plain language. Translate them into a small structured description and mark any unanswered question.

### 21 · Construct and check a workflow

Use the description to choose candidate operators. Explain why a candidate satisfies each rule. Compare the generated or handwritten workflow with examples specified independently. Introduce the Intention Model, Intention Language and Construction Engine through that one task.

Return to [AAT-01](chapters/message-order.md#try-it-with-the-construction-engine). Submit the same rule separately as free text and Reactive BDD. Which observation would disqualify a generated inbox that displays every ID exactly once?

### 22 · Observe a running workflow

Record connection, notification and teardown events. Relate a reply to its Branch. Show how a diagnostic subscription can accidentally duplicate work. Distinguish observation, replay and interpretation. Test that adding a trace preserves the behavior being investigated.

### 23 · Make the application reactive

Build a small interface from typed DOM events, actions, model updates, effects and rendering. Put an animation under the same lifetime as its view. Make sharing an explicit architectural decision. Disconnect the view and account for every resource.

### 24 · The station finder revisited

Bring the traveller back. Clear outdated suggestions, recover from one failed lookup, connect two views to the same state and close them at different times. Deliver a working station finder with tests covering the visible result and the work the user never sees.

**Explore further** · [Intention Model](https://github.com/hansschenker/rxjs-rim) · [Intention Language](https://github.com/hansschenker/rxjs-ril) · [Construction Engine](https://github.com/hansschenker/rxjs-cse) · [Observation](https://github.com/hansschenker/rxjs-fiddle) · [Debugger](https://github.com/hansschenker/rxjs-debugger-782) · [SPA](https://github.com/hansschenker/rxjs-spa)

## Where the deeper investigations belong

The [Knowledge Web](https://github.com/hansschenker/rxjs-knowledge-web) connects the research projects. The [network plan](https://github.com/hansschenker/rxjs-gpt-network) explains their dependencies. This book follows those ideas in teaching order. It introduces a concrete operator before its general theory where that gives the reader a useful example to think with.

A reader can understand a state transition without first learning Mealy tuples. A reader can test a deadline before studying temporal logic. The formal models, complete operator catalogue, semantic retrieval and implementation reviews belong in linked investigations. The [research workplan](https://github.com/hansschenker/rxjs-gpt-workplan) tracks their own progress separately.
