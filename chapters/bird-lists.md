# How far did the bike count fall?

[Book](../README.md) · [Chapter 5](../journey.md#5--from-folds-to-rxjs) · [TypeScript](../src/minimum-segment.ts) · [Tests](../test/minimum-segment.test.mjs)

*Companion to Chapter 5 · RxJS 7.8.2 · Hans Schenker and ChatGPT (OpenAI), AI co-author*

The station opens with eight bikes. Five reports arrive during the day. A positive number means returns and a negative number means departures.

| Report | Opening | +3 | −4 | +2 | −5 | +6 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Bikes available | 8 | 11 | 7 | 9 | 4 | 10 |

The accountant sees two more bikes at closing. The dispatcher remembers an almost empty station. **What was the biggest drop from an earlier count to a later count?**

The count fell from 11 to 4. That drop of seven spans three reports, including a return of two bikes. Picking the largest departure misses it. Adding only the departures misses it too.

## Four closing reports from one rule

Before solving the biggest drop, try an easier question. How many changes did the station report? Start at zero, add one per report and give the answer only when the day closes. That is how `reduce` can implement `count`.

Keep the same five changes and the same closing time. Change only what the reader remembers.

| What should the reader remember? | Answer at closing | Operator |
| --- | --- | --- |
| Number of changes | 5 | `count` |
| Smallest single change | −5 | `min` |
| Largest single change | +6 | `max` |
| Every change in order | [+3, −4, +2, −5, +6] | `toArray` |

All four use `reduce` in RxJS 7.8.2. Read [the implementation table in ALG-10](https://github.com/hansschenker/rxjs-algebra-of-programming/blob/fe5064da70fcf994f58aaa9022e2815978f887a1/chapters/ALG-10.md#1-the-algebra-already-implemented-in-rxjs) from the middle column back to the first to discover a teaching order.

Now cover the readings and look at the second row. It reports −5, yet the dispatcher saw a fall of seven. What does a single reading leave out?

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

## Can we derive the closing report from the display?

Bird gives a useful equation in [§3.5 of the original report](https://www.cs.ox.ac.uk/files/3378/PRG56.pdf#page=30). A left reduction gives the last value of an accumulation. Our dispatcher already sees an accumulation. Could the accountant simply take its last value?

| Day | Dispatcher’s display | Last display value at closing | Direct closing report |
| --- | --- | ---: | ---: |
| Five reports | 0, 0, −4, −4, −7, −7 | −7 | −7 |
| No reports | 0 | 0 | 0 |

Try erasing the opening zero. The first day still works. On the second day, [`last()`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/last.ts#L80-L91) has no value to select and signals `EmptyError`. The empty list shows why Bird included the initial state.

The [RxJS documentation for `reduce`](https://rxjs.dev/api/operators/reduce) describes the connection with `scan` followed by `last`. We can make the seeded case precise. For a pure, total update and an explicit seed that `startWith` treats as data, compare the notifications from these two descriptions, one independent run at a time.

```ts
source$.pipe(reduce(step, seed))
source$.pipe(scan(step, seed), startWith(seed), last())
```

Place `startWith(seed)` **after** `scan` in this expression. Putting `startWith(seed)` before `scan` would feed the starting state to the update as an extra input. In the bike example, `minimumSoFar(changes$).pipe(last())` already has the opening zero in the right place.

The numeric seed here is safe. In RxJS 7.8.2, `startWith` treats an object with a callable `schedule` property as a scheduler. If the state itself has that shape, use `scan(step, seed), last(undefined, seed)` to provide the default directly. [ALG-10 tests this exception](https://github.com/hansschenker/rxjs-algebra-of-programming/blob/fe5064da70fcf994f58aaa9022e2815978f887a1/chapters/ALG-10.md#a-version-specific-exception).

Both descriptions wait for normal completion. If the source errors, both forward the error. If the reader leaves before closing, neither delivers a closing value. In the tests, each reader receives the same independent replay on a virtual clock. We compare the notifications and the time the source stays connected. Connecting late to an already shared display is a different experiment. A reader could miss the opening zero.

**How does RxJS implement the relationship?** In 7.8.2, [`scan`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/scan.ts#L88-L95) and [`reduce`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/reduce.ts#L59-L61) call the same [`scanInternals`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/scanInternals.ts#L37-L58) function. Both update the state on each value. One releases it after each update, the other at successful completion. Bird’s law lets us *derive* an equivalent workflow. The source code shows how RxJS *implements* it.

## Check the calculation

Run `npm ci` and `npm test` from the repository root. The [independent check](../test/minimum-segment.test.mjs) sums each segment directly. It checks the display after every prefix and both ways of obtaining the closing result on all 3,906 lists of length zero through five over {−2, −1, 0, 1, 2}. Separate tests use a virtual clock to check the notification times, errors and disconnections. Keep all changes and intermediate sums within JavaScript’s safe integer range.

## Read Bird alongside the experiment

Richard S. Bird’s [*An Introduction to the Theory of Lists*](https://www.cs.ox.ac.uk/files/3378/PRG56.pdf) appeared as Oxford report PRG-56 in October 1986. In [the Utrecht lectures](https://podcasts.ox.ac.uk/introduction-theory-lists) of 16–17 December 1986, Bird presents the approach behind these calculations.

- **Sections 2.3 and 2.6** explain how operations on a whole list can move inside its parts. Compare the [two ticket batches in Chapter 17](algebra.md) to see how an RxJS index can expose the boundary.
- **Section 3.5** builds an accumulation from the results for successively longer prefixes.
- **Section 4.2** derives the linear solution for the minimum segment sum, a problem Bird credits to Gries. The bike station and the two observation times are our RxJS adaptation.

See the RxJS 7.8.2 [`startWith` implementation](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/startWith.ts) for the order of connection. [ALG-09](https://github.com/hansschenker/rxjs-algebra-of-programming/blob/6d7a943879fdb596ac586a963d27cd34184a8a95/chapters/ALG-09.md#deriving-the-minimum-segment-sum) gives the equations behind both rows of state.
