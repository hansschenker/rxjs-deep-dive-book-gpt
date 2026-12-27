# How far did the bike count fall?

[Book](../README.md) · [Chapter 5](../journey.md#5--from-folds-to-rxjs) · [TypeScript](../src/minimum-segment.ts) · [Tests](../test/minimum-segment.test.mjs)

*Companion to Chapter 5 · RxJS 7.8.2 · Hans Schenker and ChatGPT (OpenAI), AI co-author*

The station opens with eight bikes. Five reports arrive during the day. A positive number means returns and a negative number means departures.

| Report | Opening | +3 | −4 | +2 | −5 | +6 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Bikes available | 8 | 11 | 7 | 9 | 4 | 10 |

The accountant sees two more bikes at closing. The dispatcher remembers an almost empty station. **What was the biggest drop from an earlier count to a later count?**

The count fell from 11 to 4. That drop of seven spans three reports, including a return of two bikes. Picking the largest departure misses it. Adding only the departures misses it too.

## Start with the question

Richard S. Bird calls a consecutive part of a list a *segment*. Take every segment, add up its changes and choose the smallest sum. Allow an empty segment worth zero so a day of returns alone records no drop. We keep the sign, so a drop of seven appears as **−7**.

That sentence gives us a way to check an answer. For a long day it also gives us a lot of work. For n reports, there are n(n + 1)/2 nonempty segments. Adding each one from scratch takes O(n³) time.

## What has to survive the next report?

When a report arrives, every new nonempty segment ends at that report. Remove its last change and what remains is a segment ending at the previous report, possibly the empty one. That shorter segment is a *suffix* of the previous list of reports.

Here is the useful law. **Adding the same change to two sums preserves their order.** If one ending had a smaller sum, it still has the smaller sum after we extend both. We can keep just the smallest ending sum.

1. **Ending here.** Add the new change to the previous smallest ending sum. Compare it with zero, since we can always choose the empty segment.
2. **Record so far.** Compare the new ending sum with the previous record. An earlier segment may still hold the record.

| Report | Opening | +3 | −4 | +2 | −5 | +6 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Smallest sum ending here | 0 | 0 | −4 | −2 | −7 | −1 |
| Smallest sum seen anywhere | 0 | 0 | −4 | −4 | −7 | −7 |

Cover the first row of results. Just before and just after the **+2**, the display reads **−4**. If **−5** came next in each case, the first history would give **−9** and the second **−7**. The same display can hide two different futures.

> The display tells us what happened. The state must also let us calculate what happens next.

Both rows start at zero. The first rule covers every possible ending. The second covers every segment, since each one either ended earlier or ends now. That is why the rules still work after any number of reports. With exact, constant-cost integer arithmetic, we need one pass and two numbers of state.

## When should the answer appear?

Bird’s accumulation includes the starting value. In RxJS 7.8.2, a seeded `scan` uses the seed internally and first emits when a change arrives. The dispatcher wants a visible zero at opening, then an update for every report, even if the record stays the same. The accountant wants just one value on successful completion.

```ts
import { reduce, scan, startWith, type Observable } from 'rxjs'

const extend = (endingHere: number, change: number) =>
  Math.min(0, endingHere + change)

const smaller = (record: number, endingHere: number) =>
  Math.min(record, endingHere)

export const minimumSoFar = (changes$: Observable<number>) =>
  changes$.pipe(
    scan(extend, 0),
    scan(smaller, 0),
    startWith(0)
  )

export const minimumAtClose = (changes$: Observable<number>) =>
  changes$.pipe(
    scan(extend, 0),
    reduce(smaller, 0)
  )
```

The source supplies the timing. Each subscription owns its state. The tests give each reader an independent replay of the same reports. No sharing is implicit. If the day stays open, the dispatcher keeps receiving updates and the accountant waits. An error propagates to either reader. Unsubscribing ends that reader’s calculation silently.

**Try a day with no reports.** The dispatcher gets zero on connection. The accountant gets zero at closing. Now put `take(1)` after the dispatcher’s workflow. The opening zero satisfies the entire request before `startWith` even subscribes to the source.

## Check the calculation

Run `npm ci` and `npm test` from the repository root. The [independent check](../test/minimum-segment.test.mjs) sums each segment directly. It checks the display after every prefix and the closing result on all 3,906 lists of length zero through five over {−2, −1, 0, 1, 2}. Separate tests use a virtual clock to check the notification times, errors and disconnections. Keep all changes and intermediate sums within JavaScript’s safe integer range.

## Read Bird alongside the experiment

Richard S. Bird’s [*An Introduction to the Theory of Lists*](https://www.cs.ox.ac.uk/files/3378/PRG56.pdf) appeared as Oxford report PRG-56 in October 1986. In [the Utrecht lectures](https://podcasts.ox.ac.uk/introduction-theory-lists) of 16–17 December 1986, Bird presents the approach behind these calculations.

- **Sections 2.3 and 2.6** explain how operations on a whole list can move inside its parts. Compare the [two ticket batches in Chapter 17](algebra.md) to see how an RxJS index can expose the boundary.
- **Section 3.5** builds an accumulation from the results for successively longer prefixes.
- **Section 4.2** derives the linear solution for the minimum segment sum, a problem Bird credits to Gries. The bike station and the two observation times are our RxJS adaptation.

The implementation links for RxJS 7.8.2 show how [scan](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/scan.ts) and [reduce](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/reduce.ts) choose when to emit in [their shared implementation](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/scanInternals.ts). See also [startWith](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/startWith.ts) for the order of connection.
