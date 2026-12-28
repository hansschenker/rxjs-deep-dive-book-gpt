# Why did Bern come back?

[Book](../README.md) · [Chapter 12](../journey.md#12--when-another-job-arrives) · [TypeScript](../src/saved-stations.ts) · [Demo](../src/saved-stations-demo.ts) · [Tests](../test/saved-stations.test.mjs)

*Companion to Chapter 12 · RxJS 7.8.2 · Hans Schenker and ChatGPT (OpenAI), AI co-author*

You remove Bern from your saved stations. It disappears. Eighty milliseconds later, it returns with the label **Office**. Every write succeeded. Every write took exactly 100 ms.

Where would you look first?

## Intuition

Bern starts with the label **Home**. You change your mind twice, remove the station, then save a different one.

| Time | Command |
| ---: | --- |
| 0 ms | Save Bern as **Work** |
| 10 ms | Save Bern as **Office** |
| 20 ms | Remove Bern |
| 30 ms | Save Basel as **Gym** |

Imagine two clerks. One handles saves in order. The other handles removals in order. At 20 ms the first clerk still has **Office** waiting. The second clerk is free.

**When can the removal start?** Now ask a different question. **Should Basel have to wait for Bern?**

## Specification

For each station, start its next write only after its previous write completes. Let a different station start immediately when it has no work in progress. Each write starts when we connect to it. In this experiment it replies once and completes at the same instant.

The display applies replies as they arrive. A save adds or replaces a label, even if the station is absent. A removal drops the station. We keep those two rules fixed in every run.

## Verification

Read the middle columns as **start times in milliseconds**. Add 100 ms to each one to get the reply time.

| Which commands wait for one another? | Bern · Work | Bern · Office | Remove Bern | Basel · Gym | Final display |
| --- | ---: | ---: | ---: | ---: | --- |
| Same kind of command | 0 | 100 | 20 | 200 | Bern · Office, Basel · Gym |
| All commands | 0 | 100 | 200 | 300 | Basel · Gym |
| Same station | 0 | 100 | 200 | 30 | Basel · Gym |

In the first run, removal starts at 20 ms and takes effect at 120 ms. The earlier **Office** command waits until 100 ms to start. Its reply restores Bern at 200 ms. The display faithfully remembers the replies it received.

One queue for everything keeps Bern removed. But Basel waits 270 ms just to start. The final two displays look identical. **The start time of the Basel write tells us which workflow meets both requirements.**

> A queue preserves order among the commands that enter it. Which commands must wait for one another?

## Choose the queue

Here is the part of the [workflow](../src/saved-stations.ts) that makes the decision. The input already contains both kinds of command.

```ts
const queueBy = (key: (command: Command) => string) =>
  (commands$: Observable<Command>, write: Write) => commands$.pipe(
    groupBy(key),
    mergeMap(group$ => group$.pipe(concatMap(write)))
  )

export const byKind = queueBy(command => command.kind)
export const byStation = queueBy(command => command.station)
```

`groupBy` sends each command to the group chosen by our function. `mergeMap` lets the groups work at the same time. Each group has its own `concatMap` to queue writes. Changing only the key changes who waits. For one queue across all stations, use `commands$.pipe(concatMap(write))`.

After the writes, `scan` applies the replies to the saved labels. The reducer sees each reply after its write has started. It cannot change the order in which those writes began. If your goal is to order work, locate the queue **before** that work starts.

### Change one condition

- **Reply early.** A write replies at 10 ms and completes at 40 ms. The next waiting write for that station starts at 40 ms. If the first Branch stays open, later commands can accumulate in its queue.
- **Leave at 50 ms.** In the run grouped by station, both active simulated writes close and the two waiting commands never start. A real server may already have acted on a request.
- **Fail at 50 ms.** An unhandled Bern error closes the merged workflow, including Basel. Separate queues alone give no failure isolation.
- **Open a second view.** The demo has one connection. In a separate test, we put `shareReplay({ bufferSize: 1, refCount: true })` after `scan`. A second view joins at 120 ms, gets the latest labels and starts no second write. The still-open input closes when the last view leaves at 180 ms.

The three runs use a finite recording and two station IDs. A long-lived application with many IDs needs a plan for releasing groups safely and limiting concurrent work. Retiring a group while its writes are still pending can give the same station two queues.

## Run it

With Node.js 22 or later, run these commands from the book repository.

```bash
npm ci
npm run demo:saved-stations
npm test
```

The [seven checks](../test/saved-stations.test.mjs) use a virtual clock. In the run grouped by station, change only the last command from Basel to Bern. At what time should it start now? Should Bern appear in the final display?

## Where the question came from

Angular at Work offers both a [course menu](https://github.com/AngularAtWork/aaw-rxjs/blob/a54d4c50b6c0559f711b562966a74d94a496b372/src/app/home/home.component.html) and a [scenario index](https://github.com/AngularAtWork/aaw-rxjs/blob/a54d4c50b6c0559f711b562966a74d94a496b372/src/app/scenarios/scenarios.component.html). Its [customer example](https://github.com/AngularAtWork/aaw-rxjs/blob/a54d4c50b6c0559f711b562966a74d94a496b372/src/app/scan/scan.service.ts#L72-L123) queues creates, edits and deletions separately, merges the replies and applies them with `scan`. Its [lockfile](https://github.com/AngularAtWork/aaw-rxjs/blob/a54d4c50b6c0559f711b562966a74d94a496b372/package-lock.json#L7637-L7640) specifies RxJS 7.5.7.

We designed the station commands, timing and three runs for this book. They demonstrate a consequence of the queue arrangement under our stated rules. The traces come from our RxJS 7.8.2 simulation. The Angular application has its own [request behavior](https://github.com/AngularAtWork/aaw-rxjs/blob/a54d4c50b6c0559f711b562966a74d94a496b372/src/app/api.service.ts#L178-L194).

Follow [`concatMap`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/concatMap.ts#L78-L83) to the [waiting inputs and completion logic](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/mergeInternals.ts#L47-L121). See how [`groupBy` creates and releases groups](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/groupBy.ts#L185-L244). Then revisit [message order in Chapter 18](message-order.md). What can a queue guarantee if the commands themselves arrive out of order?
