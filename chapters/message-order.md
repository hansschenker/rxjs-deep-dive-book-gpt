# Can all 100 messages arrive and the conversation still be wrong?

[Book](../README.md) · [Chapter 18 plan](../journey.md#18--turn-a-sentence-into-a-test) · [TypeScript](../src/message-order.ts) · [Tests](../test/message-order.test.mjs)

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

## Verification

Ali sends 60 direct texts to Ayşe and 40 texts to a group with Ayşe and Cem. We count 100 original texts. We exclude the sender’s own view. Ayşe should see 100 messages and Cem should see 40. A replay adds one arrival on Ayşe’s phone. In the [large-group calculation](https://www.youtube.com/watch?v=-Whkh6WJeTI&t=445s), the speaker uses 100 messages **per second**. Our test uses 100 messages **per run** and a virtual clock.

Before running the code, cover the last two columns. Predict every change to Ayşe’s screen, including when it should stay still.

| Virtual time | Arrives on the phone | Show each ID on first arrival | Show in chat order |
| ---: | --- | --- | --- |
| 50 ms | Live direct 43 | 43 | Wait |
| 51 ms | Live group 1 | Group 1 | Group 1 |
| 52 ms | Saved direct 41 | 41 | 41 |
| 53 ms | Saved direct 42 | 42 | 42, then 43 |
| 54 ms | Saved direct 43 | No change | No change |

**Both screens pass a check for exactly the right 100 IDs.** The first screen breaks the promise at 50 ms. The second releases 43 at 53 ms, the instant 42 fills the gap. A single waiting list for the whole phone could make a different mistake by delaying the group at 51 ms.

Run `npm ci` once, then `npm test`. For just this experiment, run `npm run build` followed by `node --test test/message-order.test.mjs`. The tests compare the complete timed displays, try all six arrival orders of three messages and check when a replacement connection releases both old inputs.

## What survives a reconnect?

In the [workflow](../src/message-order.ts), each reader connects once to their own inbox. The test supplies a shared live feed filtered for each reader and a separate history input. A new connection replaces both previous inputs with `switchMap`. An explicit disconnect closes them. Within a connection, `merge` accepts live and saved messages together. The reader’s `distinct` and `scan` sit **outside** that changing connection, so remembered IDs, waiting messages and the next position in each chat survive a reconnect. Closing the reader’s subscription releases that state.

The server supplies stable, globally unique IDs and consecutive positions starting at 1 in each chat. Every gap in this exercise eventually closes. The example keeps IDs and waiting messages in memory. If a gap persists, later messages wait and can be lost when the reader closes or the inputs finish. A real product needs a recovery rule and a durable place to resume.

## Try it with the Construction Engine

Give the [Construction Engine](https://github.com/hansschenker/rxjs-gpt-workplan/blob/main/GOAL.md#definition-of-achieved) the prose and the Reactive BDD separately. Keep the timed expectations aside for independent checking. Can it generate both workflows, explain why the group keeps moving and reject the early display of 43? Then leave the gap policy unspecified and see whether it asks what the reader should see.

This is a hand-written reference experiment. Automated construction remains an open test. Our train conversation, timing and display policy are teaching choices. The interview describes a proposed design, and the experiment makes no claim about WhatsApp’s production infrastructure.
