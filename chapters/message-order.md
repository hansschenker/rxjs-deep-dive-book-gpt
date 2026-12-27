# Can all 100 messages arrive and the conversation still be wrong?

[Book](../README.md) · [Chapter 18 plan](../journey.md#18--turn-a-sentence-into-a-test) · [Interactive WhatsApp simulation](https://netxpert.ch/rxjs-whatsapp/) · [CF-30](#the-structure-of-reactive-values) · [Illustrated timeline](#when-can-ayşe-see-43) · [Run the experiments](#run-the-six-experiments) · [Operators and the four traits](#which-rxjs-operators-support-the-four-traits) · [Odersky’s diagram](#what-do-the-arrows-mean) · [TypeScript](../src/message-order.ts) · [Tests](../test/message-order.test.mjs)

*Companion to Chapter 18 · RxJS 7.8.2 · Hans Schenker and ChatGPT (OpenAI), AI co-author*

Ayşe opens her phone and sees a message from Ali.

> 43 · Take the second one.

She has missed two messages.

> 41 · The 08:15 train goes via Basel.
>
> 42 · The 08:30 goes straight to Zürich.

Her phone eventually displays all three messages exactly once. When was it safe to show **43**?

## Intuition

Hüseyin Babal’s [system design interview](https://www.youtube.com/watch?v=-Whkh6WJeTI&t=75s) asks how to design a chat application like WhatsApp. The discussion separates [retries and unique IDs](https://www.youtube.com/watch?v=-Whkh6WJeTI&t=269s), [catching up after being offline](https://www.youtube.com/watch?v=-Whkh6WJeTI&t=286s) and [a server-assigned position in each conversation](https://www.youtube.com/watch?v=-Whkh6WJeTI&t=567s). The Turkish chapter title [*Mesaj sırası*](https://www.youtube.com/watch?v=-Whkh6WJeTI&t=417s) means *message order*. A queue can faithfully preserve the order in which the phone received messages and still show 43 first.

An **ID** answers “Have I seen this message before?” A **position** answers “Which messages must come before it in this chat?” We need both answers in our example.

## Specification

Here is our proposed rule in everyday language.

> When I come back online, combine my missed messages with new ones. In each chat, show each message once, as soon as every earlier message in that chat is visible. Keep my other chats moving while I wait.

We chose to hold later messages until a gap closes. Another product might show a placeholder. Resolve that choice before building the workflow.

```gherkin
Scenario: A live message overtakes two missed messages
  Given Ayşe has seen direct messages 1 through 40
  And she missed 41 and 42 while offline
  When she reconnects and receives direct message 43
  Then the direct chat still ends at 40
  When group message 1 arrives
  Then show it immediately in the group
  When history supplies direct message 41
  Then show 41 and keep 43 waiting
  When history supplies direct message 42
  Then show 42 followed immediately by 43
  When history repeats 43
  Then show nothing new
```

## Advanced Acceptance Test 01 — Reactive Messaging

[Open the interactive WhatsApp simulation](https://netxpert.ch/rxjs-whatsapp/) · [Follow the course exercise](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/AAT-01.md)

Ali sends 60 direct texts to Ayşe and 40 texts to a group with Ayşe and Cem. That makes **100 unique messages per run**. We check what each recipient sees. Ayşe should see all 100 messages and Cem should see the 40 group messages. A replay adds one arrival on Ayşe’s phone. In the [large-group calculation](https://www.youtube.com/watch?v=-Whkh6WJeTI&t=445s), the speaker uses 100 messages **per second**. Our test uses 100 messages **per run** and a virtual clock.

The simulation opens at **52 ms**. Leave **Direct chat** and **Chat order** selected. Ali’s screen says **43 sent**. Ayşe’s says **41 shown**. The event log already counts **42** for Ayşe. Where did that extra message come from?

<details>
<summary>Account for the extra message</summary>

The direct chat ends at D41. The group has its own sequence. At 51 ms, both Ayşe and Cem saw its first message, G1. The event log counts both chats, so Ayşe has 41 + 1 and Cem has 1. Ali has sent 43 + 1.

</details>

Switch to **Arrival order** without moving the clock. Find “Take the second one” on Ayşe’s screen. Which train options had she seen when that reply appeared at 50 ms?

Switch back to **Chat order**. History is about to supply one message, D42. Predict how many new bubbles Ayşe will see. Press **Next millisecond** (→) once, then once more. What changed on the second step?

## Verification

Ayşe disconnects at 45 ms. She misses messages 41 and 42 at 46 and 47 ms. At 49 ms she reconnects and requests the missed texts. Read the arrival column first. Cover the last two columns and reconstruct the updates, including the instants when the screen must stay still.

| Virtual time | Arrives on the phone | Show each ID on first arrival | Show in chat order |
| ---: | --- | --- | --- |
| 50 ms | Live direct 43 | 43 | Wait |
| 51 ms | Live group 1 | Group 1 | Group 1 |
| 52 ms | Saved direct 41 | 41 | 41 |
| 53 ms | Saved direct 42 | 42 | 42, then 43 |
| 54 ms | Saved direct 43 | No change | No change |

**Both display rules pass a check for exactly the right 100 IDs.** Arrival order breaks the promise at 50 ms. At 53 ms both policies show 43 direct messages. Read the last three from top to bottom. Arrival order gives **43, 41, 42**. Chat order gives **41, 42, 43** because 42 fills the gap and immediately releases 43. A single waiting list for the whole phone could make a different mistake by delaying the group at 51 ms.

Select **111 ms Finish**. The event log counts 100 original messages sent, 100 shown to Ayşe and 40 to Cem. Ayşe received **101 arrivals** because the copy of D43 at 54 ms repeated a known ID. To watch from zero, choose **Scenario guide → Play all 100 messages**. The simulation slows the replay around the reconnect. The times on the messages stay fixed.

> A message can arrive twice, appear once, and still appear too early. Reactive correctness requires the right values, in the right order, at the right time.

[Essential Statement · Reactive messaging](https://github.com/hansschenker/rxjs-cse-glossary/blob/main/ESSENTIAL-STATEMENTS.md#reactive-messaging)

Keep those five moments in mind. In [the six experiments](#run-the-six-experiments) we will change one assumption at a time and follow both readers to the end of each run.

## What survives a reconnect?

In the [workflow](../src/message-order.ts), each reader connects once to their own inbox. The [scenario](../src/message-order-scenario.ts) supplies a shared live feed filtered for each reader and a separate history input. A new connection replaces both previous inputs with `switchMap`. An explicit disconnect closes them. Within a connection, `merge` accepts live and saved messages together. The reader’s `distinct` and `scan` sit **outside** that changing connection, so remembered IDs, waiting messages and the next position in each chat survive a reconnect. Closing the reader’s subscription releases that state.

The server supplies stable, globally unique IDs and consecutive positions starting at 1 in each chat. In the successful run, every gap eventually closes. The example keeps IDs and waiting messages in memory. If a gap persists, later messages wait and can be lost when the reader closes or the inputs finish. A real product needs a recovery rule and a durable place to resume.

## What makes the whole system reactive?

The online AAT-01 simulation compares two display rules with a successful history request. The [six CF-30 runs](#run-the-six-experiments) start with those two rules, then change what the history input supplies. Try them in the book’s TypeScript demo or the offline Inbox Lab.

At 51 ms, both Ayşe and Cem see group message 1. Now change one thing. At 52 ms, instead of returning direct message 41, the history service fails. When group message 2 arrives at 72 ms, **who sees it?**

Only Cem. In our [RxJS 7.8.2 workflow](../src/message-order.ts), Ayşe’s live input and history input meet at [`merge`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/merge.ts). An unhandled error from either input ends her subscription to both. Cem has his own subscription to the shared live feed. He still sees all 40 group messages.

A gap in the direct chat leaves the group chat free to move. A failed history request can stop both chats for one reader. **We separated the ordering rules by chat. We still share the risk of failure across that reader’s chats.**

The [Reactive Manifesto](https://www.reactivemanifesto.org/) describes four properties of a system. Here is how we would test them in this application.

| Property | Question for the chat application |
| --- | --- |
| Responsive | How soon does Ayşe see the group message while her direct chat waits? Our virtual clock checks when the workflow emits. We still need to measure when the phone displays it. |
| Resilient | If history fails, can Ayşe continue reading live group messages while the application recovers the missing direct messages? The failure experiment exposes a gap here. |
| Elastic | As traffic rises and falls, does the system automatically add and release processing capacity while keeping response times within the agreed limit? A fixed run of 100 messages cannot answer that. |
| Message-driven | Can the inbox ask the history service for messages 41 and 42 and continue handling live messages until the service replies? Trace the asynchronous request to its recipient and the reply back to the inbox. |

Two distinctions matter here. [RxJS can deliver values synchronously](https://github.com/ReactiveX/rxjs/blob/7.8.2/docs_app/content/guide/observable.md), so receiving a value alone tells us little about communication between components. A [concurrency limit](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeInternals.ts) can make excess work wait. Who adds capacity when the queue grows and releases it when demand falls? The Manifesto’s [glossary](https://www.reactivemanifesto.org/glossary) explains both distinctions.

## The Structure of Reactive Values

[CF-30 — The Structure of Reactive Values](https://github.com/hansschenker/rxjs-cf/blob/39783dcddd016f76ffef7d701bdf76e37bb33079/docs/CF-30.md) asks what should keep working when a request for missing messages fails. Ayşe wants to keep reading her group chat. The developer wants to fix the history request without changing how either conversation is ordered.

In [*Reactive Design Patterns*](https://www.manning.com/books/reactive-design-patterns), Roland Kuhn, Brian Hanafee and Jamie Allen group the four properties we just explored into three levels. They add two benefits of modular design, maintainability and extensibility. See [Chapter 1, Figure 1.1, page 4](https://manning-content.s3.amazonaws.com/download/a/5fd88a7-bdec-499b-91d4-b4706d0b7fb7/SampleCh01.pdf#page=5). Here is how we read those levels in our inbox.

| Level | Properties | Question for the team |
| --- | --- | --- |
| Value | Responsive, maintainable, extensible | Can Ayşe read her messages promptly? Can we fix a fault or add a feature without disturbing the parts that already work? |
| Means | Elastic, resilient | How do we adapt capacity as traffic changes and keep a failure in one service from interrupting the others? |
| Form | Message-driven | Which component receives a request for missing messages? What can the inbox do while it waits for the reply? |

Read the table from the bottom up. The inbox can ask for missing texts and continue to receive live messages. If it can also contain a failed request, Ayşe can still read the group. Here *value* means a benefit to a person. In the RxJS workflow a *value* can be a single text.

### When can Ayşe see 43?

In the timeline, D means direct and G means group. Give Ayşe’s phone one extra piece of information. A local cache has retained D42 with its original ID and position. The cache supplies it at 49 ms, before D43 arrives. At 51 ms the group is already moving. Cover the timeline and predict what Ayşe can read at 52 ms.

![Four of the six runs. The phone receives D43 at 50 ms. Ayşe sees it at 53 ms in order, at 52 ms with a cache, never after an unhandled history error, or at 81 ms after retrying only history.](../figures/CF-30-timeline.svg)

[Open the full-size timeline](../figures/CF-30-timeline.svg). The columns mark selected instants on a virtual clock. Follow the open circle for arrival and the filled one for display.

**The cache changes what the inbox knows.** When history supplies D41 at 52 ms, D42 and D43 are already waiting. The reader sees all three in order. History repeats D42 and D43 at 53 and 54 ms. Neither copy appears again. The phone received 102 arrivals and displayed 100 texts. We added a source without changing the ordering rule. That is a concrete example of extensibility.

### Can the group continue before the retry starts?

Remove the cache. Let the history request fail again at 52 ms. This time the inbox reports the failure and schedules one more read after 25 ms. The live connection stays open. Write down which reader you expect to see G2 at 72 ms.

**Both readers see it.** The second request has yet to start. It begins at 77 ms, five milliseconds after G2. Isolating the failure kept the group responsive. The later success of the retry answers a different question about the missing direct texts.

| Virtual time | History | What changes for Ayşe? |
| ---: | --- | --- |
| 52 ms | First read fails | Her live feed stays connected. |
| 55–71 ms | Waiting to retry | D44 through D60 join D43 behind the gap. |
| 72 ms | Still waiting | She sees G2 at the same time as Cem. |
| 77 ms | A second read starts | She can still receive live group texts. |
| 80 ms | D41 arrives | She sees the first train option. |
| 81 ms | D42 arrives | She sees D42 through D60 in order, 19 texts together. |
| 82 ms | D43 returns again | No new direct text appears. |

Now let the second read fail at 80 ms. The application reports that history is unavailable and ends only that input. All 40 group texts still reach Ayşe. Her direct chat ends at D40. Two direct texts never arrived and 18 were waiting behind them. At 111 ms her inbox completes normally with **80 visible texts**.

**Completion tells us the input has ended.** To know whether the conversation is complete, we also need evidence that every position was filled. What should the application tell Ayşe about the missing 20 texts? When the reader closes, the waiting list in this example disappears. A real inbox needs a durable way to resume.

### Run the six experiments

Use Node.js 22 or later from the book repository root. The [demo](../src/message-order-demo.ts) and [tests](../test/message-order.test.mjs) run locally with RxJS 7.8.2. For the browser version, [download the course Inbox Lab](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/raw/refs/heads/main/labs/CF-30/Inbox-Lab.html) and open it offline.

```bash
npm ci
npm run demo:cf30
npm run test:cf30
```

Read each row as a fresh run of **100 unique messages**. The table counts what reached Ayşe’s inbox and what that inbox displayed. Cem sees G2 at 72 ms and all 40 group texts in every run.

| Run | Arrivals | Visible | D43 | G2 | End |
| --- | ---: | ---: | --- | --- | --- |
| First arrival | 101 | 100 | 50 ms, too early | 72 ms | Complete at 111 ms |
| Ordered | 101 | 100 | 53 ms | 72 ms | Complete at 111 ms |
| Cache | 102 | 100 | 52 ms | 72 ms | Complete at 111 ms |
| Unhandled error | 42 | 41 | Never | Never | Error at 52 ms |
| Retry history | 101 | 100 | 81 ms | 72 ms | Complete at 111 ms |
| Retry fails | 98 | 80 | Never | 72 ms | Complete at 111 ms |

The [scenario](../src/message-order-scenario.ts) chooses how to supply history. The [inbox](../src/message-order.ts) can keep using the same function to decide which messages are ready.

```ts
const historyFor = (run: Run) => {
  if (run === 'cache') return merge(of(direct(42)), request$)
  if (run === 'recovery' || run === 'exhausted') return recoverHistory(request$, waitMs, clock, report)
  return request$
}
```

The retry belongs to the history Branch. The timer uses the same virtual scheduler as the live texts. Replacing a connection or closing the reader cancels a pending timer or a read in progress. The shared live source continues to serve Cem.

**Try a maintenance change.** Set the retry delay to 5 ms instead of 25 ms. Would you have to edit the ordering function? Find `replay('recovery', 5)` in the tests. The retry starts at 57 ms and D43 appears at 61 ms. G2 keeps its place at 72 ms. We can change the delay and verify its effect independently.

The 21 inbox checks also cover every order of three messages and 100 rotations of the full set of texts. For each message, find the latest first arrival among that message and all earlier positions in its chat. That is the first instant the reader can release it. The tests use this independent calculation to check the ordering function.

### Which RxJS operators support the four traits?

Ayşe sees G2 at 72 ms. The history retry starts at 77 ms. **What kept the group responsive during those five milliseconds?** The inbox could handle live messages independently while history waited. A successful retry explains how Ayşe got the missing texts back later.

The [Reactive Manifesto](https://www.reactivemanifesto.org/) describes properties of a whole system. Here is our teaching map for RxJS 7.8.2. An operator can help with several properties. Its position tells us which work it affects.

| Trait | Operators to explore | What to check |
| --- | --- | --- |
| Responsive | `startWith`, [`timeout`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/timeout.ts), `switchMap` | Show “Loading” on subscription, offer a fallback when history is late, or close the previous search when the query changes. How long does the reader wait for useful feedback? |
| Resilient | [`retry`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/retry.ts), [`catchError`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/catchError.ts) | In [our inbox](../src/message-order.ts), retry only history. If the second read fails, report it and end that Branch with `EMPTY`. Does the group still receive all 40 texts? |
| Elastic | [`mergeMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeMap.ts) with a limit, `bufferCount`, `bufferTime` | Limit active sends or batch acknowledgements. Which component measures the backlog and automatically adds or releases workers as demand changes? |
| Message Driven | [`mergeWith`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeWith.ts), `filter`, `map`, `share` | Combine live and history messages, select a chat, translate a reply into an action and share one live connection among current readers. Where does the request cross an asynchronous boundary to reach its recipient? |

**Try moving the recovery step.** Compare `merge(live$, history$.pipe(catchError(() => EMPTY)))` with `merge(live$, history$).pipe(catchError(() => EMPTY))`. For this comparison, omit retries and reporting. When history fails, the first expression keeps listening to live messages. In the second, the combined subscription closes on failure, so the fallback replaces both inputs. The same operator protects a different part of the workflow.

#### When does the clock start?

Try a separate outbox experiment. All 100 messages enter at once. Each send takes 200 ms to acknowledge and then completes. We allow four active sends. Each send has a one-second timeout for its first acknowledgement. Predict how many acknowledgements reach the sender within one second of pressing Send.

| Messages | Wait in queue | Time sending | Total wait |
| --- | ---: | ---: | ---: |
| 1–4 | 0 ms | 200 ms | 200 ms |
| 17–20 | 800 ms | 200 ms | 1,000 ms |
| 21–24 | 1,000 ms | 200 ms | 1,200 ms |
| 97–100 | 4,800 ms | 200 ms | 5,000 ms |

**Every send meets its own timeout. Only 20 acknowledgements arrive within the sender’s first second.** [RxJS queues excess inputs](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeInternals.ts#L52-L71) before starting their Branches. The timeout inside a Branch starts when that Branch opens. To measure the sender’s wait, record arrival before `mergeMap`.

At time zero, four sends started and 96 messages waited. A [back-pressure](https://www.reactivemanifesto.org/glossary#Back-Pressure) protocol would let the receiver ask the sender to slow down. [Elasticity](https://www.reactivemanifesto.org/glossary#Elasticity) would require capacity to adjust automatically. The fixed limit does neither.

<details>
<summary>Verify the outbox timing with RxJS 7.8.2 and a virtual clock</summary>

Run this in Bash from the book repository root after `npm ci`. One subscription owns the queue. Each timer represents a fresh send. Closing the subscription cancels the active timers and abandons queued work in this simulation.

```bash
node --input-type=module <<'JS'
import assert from 'node:assert/strict'
import { map, mergeMap, range, timeout, timer } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

const clock = new TestScheduler(() => {})
const receipts = []

clock.run(() => {
  range(1, 100).pipe(
    map(id => ({ id, arrived: clock.now() })),
    mergeMap(({ id, arrived }) => {
      const started = clock.now()
      return timer(200, clock).pipe(
        timeout({ first: 1000, scheduler: clock }),
        map(() => ({ id, queued: started - arrived, total: clock.now() - arrived }))
      )
    }, 4)
  ).subscribe(receipt => receipts.push(receipt))
})

assert.equal(receipts.length, 100)
assert.equal(receipts.filter(r => r.total > 1000).length, 80)
assert.deepEqual(receipts.at(-1), { id: 100, queued: 4800, total: 5000 })
console.table(receipts.filter(r => [1, 20, 21, 100].includes(r.id)))
JS
```

</details>

### What do the arrows mean?

At [3:23 in the opening lecture](https://www.youtube.com/watch?v=fy_QYnoq9XQ&t=203s) of [*Principles of Reactive Programming*](https://www.youtube.com/playlist?list=PLMhMDErmC1TdBMxd3KnRfYiBV2ELvLyxN), Martin Odersky explains how to read the arrows. Handling events helps an application cope with load and failures. All three capabilities help it respond to its users. At [6:33](https://www.youtube.com/watch?v=fy_QYnoq9XQ&t=393s) he adds a qualification. The user may still wait too long. Algorithms and back-pressure matter too.

Compare the two published diagrams. The [September 2013 Manifesto, v1.1, page 2](https://www.reactivemanifesto.org/pdf/the-reactive-manifesto-1.1.pdf#page=2) uses the four terms from the lecture. The [September 2014 Manifesto, v2.0, page 2](https://www.reactivemanifesto.org/pdf/the-reactive-manifesto-2.0.pdf#page=2) puts *Message Driven* at the base and *Elastic* in place of *Scalable*. The [glossary](https://www.reactivemanifesto.org/glossary) helps us ask two more precise questions about our inbox.

- **From event-driven to message-driven.** The phone reports “Back online.” Which source do we observe? Now the inbox asks “History service, send me the texts after D40.” Which recipient can handle that request asynchronously while live texts keep arriving?
- **From scalable to elastic.** Can additional history workers serve more readers? Who automatically adds those workers when demand rises and releases them when it falls?

#### From one counter to a whole inbox

In [Odersky’s button example](https://www.youtube.com/watch?v=fy_QYnoq9XQ&t=419s), each press changes a counter. At [9:08](https://www.youtube.com/watch?v=fy_QYnoq9XQ&t=548s) he asks how we might compose more complex reactions from simple ones. His proposal gives both events and their handlers first-class status.

Here is our RxJS reading. Give each click a place in a sequence. Give the counting rule a name and pass it to `scan`. Now the counts themselves form a sequence. We can count only accepted clicks by filtering **before** counting, or announce every tenth count by filtering **after** counting. The counting rule stays the same.

Our [inbox](../src/message-order.ts) uses the same idea. Before `scan`, `distinct` removes repeated IDs. Inside `scan`, the function `accept` remembers the gaps in each chat. After `scan`, `concatMap` releases the ready messages in order. **We compose the steps by passing the result of one step to the next.**

The [course outline at 10:23](https://www.youtube.com/watch?v=fy_QYnoq9XQ&t=623s) takes us from Odersky’s functional foundations to Erik Meijer’s Futures and Observables, then to Roland Kuhn’s actors, supervision and distribution. In our inbox, Meijer’s part helps us ask which Branch to retry. Kuhn’s part raises another question. Who looks after the history service when it fails? See [Odersky’s course announcement](https://www.scala-lang.org/blog/2013/08/27/coursera-announcements.html) and [Bonér and Klang on reactive programming and reactive systems](https://www.oreilly.com/radar/reactive-programming-vs-reactive-systems/).

#### What if 100 readers retry together?

The 2014 diagram connects *Elastic* and *Resilient* in both directions. A failed worker leaves fewer workers to serve the same readers. Meanwhile, every reader who retries adds another request. How much extra work arrives at once?

In a separate experiment, give **100 readers** independent copies of Ayşe’s [100-message recovery run](#can-the-group-continue-before-the-retry-starts). Align their virtual clocks. Everyone’s history read fails at 52 ms. Each reader retries once. First give everyone the same 25 ms delay. Then assign ten readers to each delay from 25 through 34 ms.

| Recovery policy | Retry starts | Peak starts in one millisecond | Last reader gets D43 | Everyone gets G2 |
| --- | --- | ---: | ---: | ---: |
| Same delay | 77 ms | 100 | 81 ms | 72 ms |
| Staggered delays | 77–86 ms | 10 | 90 ms | 72 ms |

**The same 100 retries create two very different peaks.** Spreading the starts costs the last reader 9 ms in this model. All readers keep receiving the live group chat while history waits. The simulation fixes the service time for each read and combines independent traces. It measures the demand those readers would generate. To test elasticity, we would also need a service that adjusts capacity and measurements of how long readers wait as load changes.

<details>
<summary>Reproduce the 100-reader comparison with RxJS 7.8.2</summary>

Run `npm ci` and `npm run build` in the book repository, then paste this into Bash. Each replay has its own virtual clock, its own retry timer and one live source shared by Ayşe and Cem. Closing Ayşe’s connection cancels her pending retry. The comparison keeps all readers connected after the failure.

```bash
node --input-type=module <<'JS'
import assert from 'node:assert/strict'
import { replay } from './dist/message-order-scenario.js'

const cohort = delayFor => {
  const starts = new Map()
  const directTimes = []

  for (let reader = 0; reader < 100; reader++) {
    const { attempts, ayse } = replay('recovery', delayFor(reader))
    const [, retryAt] = attempts
    starts.set(retryAt, (starts.get(retryAt) ?? 0) + 1)

    const shownAt = id => ayse.shown.find(([, name]) => name === id)[0]
    assert.equal(shownAt('G2'), 72)
    directTimes.push(shownAt('D43'))
  }

  return {
    peakStartsPerMs: Math.max(...starts.values()),
    firstRetry: Math.min(...starts.keys()),
    lastRetry: Math.max(...starts.keys()),
    lastD43: Math.max(...directTimes)
  }
}

const together = cohort(() => 25)
const staggered = cohort(reader => 25 + reader % 10)
assert.deepEqual(together, { peakStartsPerMs: 100, firstRetry: 77, lastRetry: 77, lastD43: 81 })
assert.deepEqual(staggered, { peakStartsPerMs: 10, firstRetry: 77, lastRetry: 86, lastD43: 90 })
console.table({ together, staggered })
JS
```

</details>

### Essential Statements

> **Reactive Computation determines how a system reacts. Reactive Architecture determines whether it remains responsive when circumstances change. RxJS provides the language for expressing these reactions.**

> **Message-driven communication gives a Reactive System its form. Elasticity and resilience provide the means to preserve responsiveness. Responsiveness creates value for users. Maintainability and extensibility create value for developers.**

[Statements 213–214 in the glossary](https://github.com/hansschenker/rxjs-cse-glossary/blob/9b0ba2da31ef85688eb5388a3a4c7fdffb2d0bfd/ESSENTIAL-STATEMENTS.md#the-structure-of-reactive-values) · [CF-30 course lesson](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/CF-30.md) · [Original 100-message WhatsApp exercise](https://github.com/hansschenker/rxjs-whatsapp/tree/e2052219895676797215e34a7810d9fc363d4479)

## Try it with the Construction Engine

The [full AAT-01 specification](https://github.com/hansschenker/rxjs-cse/blob/main/acceptance/AAT-01.md) also asks what survives a disconnect, when a stored message becomes delivered or read and how the last heartbeat determines last seen. A push notification alone leaves delivery unconfirmed. Reading the same group message can happen at different times for the two recipients.

Give the [Construction Engine](https://github.com/hansschenker/rxjs-cse/blob/main/GOAL.md#definition-of-achieved) the [free-form request](https://github.com/hansschenker/rxjs-whatsapp/blob/main/scenarios/intention.txt) and the [Reactive BDD](https://github.com/hansschenker/rxjs-whatsapp/blob/main/scenarios/AAT-01.feature) in separate runs. Keep the [expected displays](https://github.com/hansschenker/rxjs-whatsapp/blob/main/test/verify-messaging.mjs) out of both inputs. Can the engine generate the ordered inbox from either description, explain why the group keeps moving and reject the early display of 43? Then leave the gap policy unspecified and see whether it asks what the reader should see. The [acceptance plan](https://github.com/hansschenker/rxjs-cse-plan/blob/main/acceptance/AAT-01.md#evidence-for-the-six-checks) describes the evidence needed for each decision.

This is a hand-written reference experiment. Automated construction remains an open test. Our train conversation, timing and display policy are teaching choices. The interview describes a proposed design, and the experiment makes no claim about WhatsApp’s production infrastructure.
