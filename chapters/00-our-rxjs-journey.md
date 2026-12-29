# Our RxJS Journey

[Book](../README.md) · [Illustrated introduction](../editions/Our-RxJS-Journey.pdf) · [Download the PDF](https://github.com/hansschenker/rxjs-deep-dive-book-gpt/raw/refs/heads/main/editions/Our-RxJS-Journey.pdf) · [Chapter 1](01-history-and-evolution.md)

**Hans Schenker** · Author and teaching direction  
**ChatGPT (OpenAI)** · AI co-author

*Introduction to RxJS Deep Dive · 26 December 2026 · RxJS 7.8.2*

The snake is moving right. You press **Up**, then **Left**, before it moves again. Which way should it go?

Keep your answer. A few pages from now, we’ll come back to those two keys. They explain why we spent years collecting examples, turning them into lessons and finding ways to check that a program does what someone asked.

You can follow the story here or in the nine-page illustrated guide. Both include the same 60 links to the original explanations, experiments and code. Follow one whenever you want to stay with an idea a little longer.

## The key and the clock

*2020 to 2024 · Guide page 2*

Take your hands off the keyboard. In [Hans’s 2020 version of Snake](https://github.com/hansschenker/frp-snake-original-me/blob/08edbbc4df7bb7d9d6d9f5f839db4ef285e7b78c/src/index.ts#L53-L101), the snake keeps moving. Each clock tick moves it one square. A key changes the direction it will take. Between the key and the tick, the game has to remember something.

We can describe both inputs as [values arriving over time](https://github.com/hansschenker/rxjs-insights/blob/master/rxjs-insight-02.md#the-formal-model). A direction tells the game **which way**. A tick tells it **when**. A form works much the same way. The address tells us where to send the parcel. A click tells us when to send it. A single click can even [do two jobs](https://github.com/hansschenker/rxjs-cf/blob/main/docs/CF-19.md#one-click-two-receivers) for different parts of the program.

RxJS is a JavaScript library for describing how a program responds as things happen. An [Observable](https://github.com/hansschenker/rxjs-cf/blob/main/docs/CF-16.md#the-communication-protocol) describes how to receive a sequence of values. A subscription connects a listener. Connecting can start a timer or let us listen to a keyboard that is already active. The sequence can finish or fail. A listener can also [leave early](https://github.com/hansschenker/rxjs-deep-dive-book-gpt/blob/main/chapters/03-rx-net.md#one-connection-several-possible-endings).

[Our collaboration began in late 2023](https://github.com/hansschenker/rxjs-cse/blob/main/README.md#why-this-project-exists). In 2024 we [returned to Snake](https://github.com/hansschenker/rxjs-snake-chatgpt/blob/main/src/observables.ts#L7-L37) and began keeping examples in [RxJS with ChatGPT](https://github.com/hansschenker/rxjs-with-chatgpt/blob/master/readme.md). The prospect of writing a book together gave us a useful question. What could someone learn from a game and carry into an ordinary application?

## Three clicks, two items

*2025 to mid-2026 · Guide page 3*

In 2025 we compared RxJS with familiar ways to work through a list. Later we traced that resemblance to [LINQ](https://github.com/hansschenker/rxjs-deep-dive-book-gpt/blob/main/chapters/02-linq.md#a-language-for-asking-questions), a way of asking questions about data. [Rx.NET](https://github.com/hansschenker/rxjs-deep-dive-book-gpt/blob/main/chapters/03-rx-net.md#one-unifying-interface-for-event-sources) brought the same kind of thinking to events. How do you count items if the next one might arrive tomorrow?

Our examples grew to include to-do lists, animations and [a contact form](https://github.com/hansschenker/rxjs-spa/blob/main/docs/api/forms.md#full-example). Try this [shopping basket](https://github.com/hansschenker/rxjs-from-first-principles/blob/main/docs/guide/04-state.md#state-transition-is-not-state-change) to see what they have in common. Start with an empty basket that holds two items. Press **Add** three times.

| What happened | What the basket remembers |
| --- | --- |
| First click | One item |
| Second click | Two items |
| Third click | Still two items |

The program heard all three clicks. **An event can leave the state unchanged.** State is simply what the application remembers.

The person designing the basket supplies [the rule](https://github.com/hansschenker/rxjs-from-first-principles/blob/main/docs/guide/03-functions.md#state-transformation) for what fits. RxJS can [carry the count forward](https://github.com/hansschenker/rxjs-rku/blob/main/cards/scan.md) from one click to the next. Put those pieces together and we can describe a whole screen. Keep a model of the current state, update it when an action arrives, then [show the result](https://github.com/hansschenker/rxjs-cf/blob/main/docs/CF-22.md#1-intuition). That is the idea behind Model, Update and View.

## What if a second job arrives?

*Autumn 2026 · Guide page 4*

In September we drew [timelines](https://github.com/hansschenker/rxjs-dfd/blob/main/README.md#what-rxjs-dfd-makes-visible) to see when work began and ended. By November we had [cards explaining each step](https://github.com/hansschenker/rxjs-operator-cards/blob/main/README.md#what-a-card-contains). RxJS calls a reusable step an **operator**. We found it easier to choose one by starting with [the job we wanted done](https://github.com/hansschenker/rxjs-cf/blob/main/docs/CF-20.md#eight-questions-for-choosing-an-operator).

Imagine clicking again while a job is running. Which response would you expect?

| What the person wants | What the program does | RxJS name |
| --- | --- | --- |
| Load two independent photos | Let both run at once. | [mergeMap](https://github.com/hansschenker/rxjs-rku/blob/main/cards/mergeMap.md) |
| Show the newest search | Stop listening to the earlier search. | [switchMap](https://github.com/hansschenker/rxjs-rku/blob/main/cards/switchMap.md) |
| Save every edit in order | Wait until the current save finishes. | [concatMap](https://github.com/hansschenker/rxjs-rku/blob/main/cards/concatMap.md) |
| Avoid a double submission | Ignore extra clicks while the request is running. | [exhaustMap](https://github.com/hansschenker/rxjs-rku/blob/main/cards/exhaustMap.md) |

In our [four-way experiment](https://github.com/hansschenker/rxjs-deep-dive-book-gpt/blob/main/chapters/04-first-principles.md#level-2--reactive-experiments) the second job takes less time. Let both run and it finishes first. Make it wait its turn and it finishes last. The jobs stayed the same. We changed one rule.

Our [vocabulary](https://github.com/hansschenker/rxjs-vocabulary/blob/main/README.md#family--strategy--parameter) grew out of choices like these. A family names a job, such as controlling when a search begins. A strategy says how to do it, such as waiting for a pause in typing. A parameter says how long a pause counts.

## Why did Berlin come back?

*December 2026 · Guide page 5*

In [the opening of Chapter 1](https://github.com/hansschenker/rxjs-deep-dive-book-gpt/blob/main/chapters/01-history-and-evolution.md#how-did-berlin-get-back-on-the-screen), a traveller in Zürich types **Bern**. Bern appears. Then Berlin replaces it. The search for **Ber** took longer and answered last. Both requests succeeded. The screen was wrong.

“Show the latest result” sounds clear until you ask whether *latest* means the last search we started or the last text the traveller typed. For [a second experiment](https://github.com/hansschenker/rxjs-deep-dive-book-gpt/blob/main/chapters/04-first-principles.md#build-a-rule-that-almost-works) we made the old reply arrive sooner.

| Time | What happens |
| --- | --- |
| 190 ms | The search for Ber starts. |
| 230 ms | The traveller adds the final n. The box says Bern. |
| 300 ms | The old reply is due. Would you show it? |
| 330 ms | The pause has lasted 100 ms. The search for Bern starts. |
| 380 ms | The reply for Bern arrives. |

At 300 ms, the latest search is still Ber. The latest text is Bern. We chose to [stop listening on every edit](https://github.com/hansschenker/rxjs-deep-dive-book-gpt/blob/main/chapters/04-first-principles.md#give-each-edit-its-own-waiting-time), at 230 ms in this case. A [scheduler](https://github.com/hansschenker/rxjs-deep-dive-book-gpt/blob/main/chapters/03-rx-net.md#who-supplies-the-clock) lets us arrange the next lookup for 330 ms. **We can stop listening now and start the next search later.**

[What did we cancel?](https://github.com/hansschenker/rxjs-deep-dive-book-gpt/blob/main/chapters/04-first-principles.md#what-did-we-actually-cancel) We stopped the old reply from reaching the display. Stopping work on a server depends on what the connection supports.

## Did we ask three times or six?

*Guide page 6*

A question about loading one page after another came up in 2024. We came back to it to explain a [loop](https://github.com/hansschenker/rxjs-cf/blob/main/docs/CF-24.md#two-level-teaching-model). The first page gives the reader A and B and tells the program where to find C and D. The third page supplies E and has no next address. We keep E and stop asking.

The list now shows A through E. A small counter beside it shows 5. If each display runs its own search, the program asks for six pages. If both displays [share one search](https://github.com/hansschenker/rxjs-deep-dive-book-gpt/blob/main/chapters/04-first-principles.md#three-requests-or-six), it asks for three. The traveller sees the same result.

A counter that joins late can [receive the latest list](https://github.com/hansschenker/rxjs-rku/blob/main/cards/shareReplay.md) right away. Close the list while page two is loading and the counter still needs the result. In this example the search stops when [the last listener leaves](https://github.com/hansschenker/rxjs-scope/blob/main/README.md#the-idea).

We call the [way the parts connect](https://github.com/hansschenker/rxjs-cf/blob/main/docs/CF-24.md#five-structures) the **topology**. A line carries a result forward. A branch starts a job. A loop follows the next address. A split feeds both displays. A join lets either Search or Refresh start the process.

## Back to the two arrow keys

*Guide page 7*

We wanted the snake to move without ever reversing direction. We already had [a test for direct reversals](https://github.com/hansschenker/snake-game-mbt/blob/main/src/tests/model-based.test.ts#L141-L186) in 2025. The two quick keys exposed a choice the sentence left open.

The last move was Right. Up followed by Left sounds fine, but the snake has yet to move Up. If the last key wins, the next move is Left, straight back into its body.

In [our version](https://github.com/hansschenker/rxjs-operator-redesign/blob/main/research/RD-08-OPERATOR-COMPOSITION.md#uc-01--snake-game) the **first legal turn** reserves the next move. Up takes that place. The early Left is ignored. The clock ticks and the snake moves Up. Now a fresh Left is legal. In the station finder, we wanted the **latest edit**. Can you explain why those two programs need different rules?

The game reads one key at a time. A [separate test](https://github.com/hansschenker/rxjs-operator-redesign/blob/main/tests/rd-08/properties.test.ts#L15-L65) looks at the whole group of keys between ticks and predicts the move independently. If the answers differ, we have a case worth investigating.

This is why we started the [Construction Engine](https://github.com/hansschenker/rxjs-cse/blob/main/README.md#the-ultimate-idea). We want a tool that helps clarify a request, explains its choices and checks the result against that request. A person still gets to decide whether the game should save two turns for two future moves. That choice changes what a correct program would do.

## Where we stand

*26 December 2026 · Guide page 8*

We call our approach [learning from first principles](https://github.com/hansschenker/rxjs-from-first-principles/blob/main/README.md#teaching-philosophy). Begin with a situation you understand, change one rule and check what happens.

- **Read and try.** The [first four book chapters](https://github.com/hansschenker/rxjs-deep-dive-book-gpt/blob/main/README.md#part-i--the-origins-of-a-reactive-workflow) are drafts. The [course](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/README.md) has lesson notes and working experiments. We have yet to record the videos. Try the [gallery of 25 examples](https://github.com/hansschenker/rxjs-examples/blob/main/README.md#three-experiments-to-start-with) or tell the [Operator Toolbox](https://github.com/hansschenker/rxjs-operator-toolbox/blob/main/README.md#find-by-intention) you want to save edits in order.
- **Look up an idea.** The [Conceptual Foundations](https://github.com/hansschenker/rxjs-cf/blob/main/README.md#cf-01-to-cf-29-at-a-glance) explore questions such as who can stop a search. The first six studies have completed their original review. Some [later proposals](https://github.com/hansschenker/rxjs-cf/blob/main/README.md#proposals-awaiting-review) still await review. Use the [glossary](https://github.com/hansschenker/rxjs-cse-glossary/blob/main/README.md#find-your-way-through-the-research) for a term and the [Essential Statements](https://github.com/hansschenker/rxjs-cse-glossary/blob/main/ESSENTIAL-STATEMENTS.md#understanding-parameters-through-observation) to recall an idea after trying it.
- **See what we checked.** We matched [130 teaching cards](https://github.com/hansschenker/rxjs-rku/blob/main/cards/README.md) to [130 records software can read](https://github.com/hansschenker/rxjs-rag/blob/main/docs/SRC-04.md#verified-delivery). The [two-sensor experiment](https://github.com/hansschenker/rxjs-rag/blob/main/docs/SRC-04.md#two-inputs-five-results) shows why a live display needs the latest pair of readings while a final report waits for both sensors to finish. We have covered [20 of 33 planned ways to create or combine sequences](https://github.com/hansschenker/rxjs-rag/blob/main/README.md#current-coverage).
- **Follow the research.** A [prototype](https://github.com/hansschenker/rxjs-so/blob/main/docs/SO-07.md#5-doublenumbers-vertical-slice) can build a small program to double numbers and keep the first five answers. On a list of eight, it checks that the program read only five inputs. Handling open-ended requests remains a goal. The [redesign study](https://github.com/hansschenker/rxjs-operator-redesign/blob/main/README.md#why-redesign) asks whether fewer basic choices could make RxJS easier to learn.

## One experiment at a time

*Guide page 9*

We use three words for our [teaching method](https://github.com/hansschenker/rxjs-deep-dive-book-gpt/blob/main/README.md#to-the-reader). Try them on a train moving across a screen.

1. **Intuition.** The train was heading for 100. You last saw it at 40. You send it to 20. Where should its new movement begin?
2. **Specification.** To avoid a jump, start the new movement at the last position the traveller saw.
3. **Verification.** Open [Redirect in the Motion Lab](https://netxpert.ch/rxjs-deep-dive-course-gpt/#redirect) or [download the offline lab](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/raw/refs/heads/main/labs/CF-25/Motion-Lab.html). Press **Next**. One train jumps to 100 because it remembers the old goal. The other [remembers the displayed position](https://github.com/hansschenker/rxjs-cf/blob/main/docs/CF-25.md#1--redirect) and starts from 40.

For another day, choose a question that interests you.

- How did early Rx work? Try [Matthew Podwysocki’s mouse example](https://github.com/hansschenker/rxjs-deep-dive-book-gpt/blob/main/chapters/01-history-and-evolution.md#mouse-drag).
- How does a chain of steps start? Follow [one apple along the conveyor](https://github.com/hansschenker/rxjs-cf/blob/main/docs/CF-29.md#three-phases-of-reactive-computation).
- Can the same result hide different work? Compare [two printers with identical receipts](https://github.com/hansschenker/rxjs-deep-dive-book-gpt/blob/main/chapters/readiness.md#two-rxjs-workflows-with-identical-receipts).

## Learning to solve the cube

Sometimes it feels as though Erik Meijer handed us a Rubik’s Cube.

**First**, we learned how to turn the faces. That was the easy part.  
**Then**, we learned to recognize each piece by its colors.  
**Now** comes the hardest part. We’re discovering the principles that let us solve the cube.  
**Ultimately**, we want to teach others how to solve the cube for themselves.

A turn that puts one piece in place can dislodge another. Can we find a sequence of moves that puts the new piece where it belongs and restores the pieces we had already solved?

We faced a similar puzzle in Snake and the station finder. Two inputs arrive close together. **What has the first input decided, and can the second one change it?** In Snake, the first legal turn reserves the next move. In the station finder, the next edit immediately takes away the earlier reply’s right to change the screen. The question carries over to a new problem even when the answer changes.

How will we know we’ve taught it well? Scramble the cube again and ask the learner, “Which move would you make next, and why?”

[Our Third Step — Discovering the Principles of Reactive Computation](our-third-step.md) gives you a fresh scramble. A traveller asks us to cancel immediately and wait 300 ms. Which part of the search has to wait?

In Snake, we asked which turn still counts. In the station finder, we’ll ask which reply still counts. The first clue is a single letter.

**[Begin Chapter 1 · How did Berlin get back on the screen?](01-history-and-evolution.md#how-did-berlin-get-back-on-the-screen)**
