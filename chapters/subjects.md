# From Promises to Subjects

[Book](../README.md) · [From event sources to connections](../journey.md#7--from-event-sources-to-connections) · [TypeScript](../src/subjects.ts) · [Demo](../src/subjects-demo.ts) · [Tests](../test/subjects.test.mjs)

*Companion to Chapter 7 · RxJS 7.8.2 · Hans Schenker, author and teaching direction · ChatGPT (OpenAI), AI co-author*

The station reports 42 bikes. A display connects just in time to see a correction to 41. A second display wants the final count for the day. **Can it use 41 yet?**

We know the latest count. Another correction could still arrive. What tells the second display that the count is final?

## Who can supply an answer?

[Erik Meijer opens his lecture](https://www.youtube.com/watch?v=MkBbb9xQq2E&list=PLMhMDErmC1TdBMxd3KnRfYiBV2ELvLyxN&index=31&t=43s) by building `map` for a Scala Future. The implementation needs somewhere to put the transformed answer, or the failure if the transformation throws. It creates a Promise, keeps the power to complete it and hands the caller its Future.

At [2:13](https://www.youtube.com/watch?v=MkBbb9xQq2E&t=133s) he changes the question. What plays the same role when the producer has a whole sequence to send?

| System | What the producer uses | What we can give a reader |
| --- | --- | --- |
| Scala | A `Promise[A]` that succeeds or fails once | Its `Future[A]` |
| JavaScript | The `resolve` and `reject` functions | The corresponding `Promise<A>` in TypeScript |
| RxJS | The Observer side of a `Subject<A>` with `next`, `error` and `complete` | An `Observable<A>` from `subject.asObservable()` |

A Scala Promise **has** a Future. A Subject **is** both an Observer and an Observable. Passing the whole Subject to a display gives that display the power to end the sequence for every other display. The Observable view leaves those operations out of the display’s public API.

There is a second difference. A successful Scala Promise supplies its answer and settles the Future in one step. In RxJS, **supplying a value and announcing the end are separate decisions**. A producer can send another value, fail after sending a value or complete without ever sending one.

[Scala Futures and Promises](https://docs.scala-lang.org/overviews/core/futures.html#promises) · [JavaScript Promise.withResolvers](https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Global_Objects/Promise/withResolvers) · [RxJS Subject.asObservable](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Subject.ts#L137-L156) · [Latency, failure and multiplicity](frp-principles.md#latency-failure-and-multiplicity)

## Experiment 1 · Who sees 4711?

In [the Scala course exercise](https://github.com/headinthebox/CourseraCodeSamplesReactiveProgramming/blob/312ae41b44f6c4519b8bb1a048a88ee05149c7d0/src/test/scala/coursera/rx/Subjects.scala#L20-L119), Apple, Banana and Cranberry are readers. Put the bike example aside and keep the original numbers.

1. Apple and Banana connect to the same channel.
2. Send 42. Apple disconnects.
3. Send 4711. Complete the channel.
4. Cranberry connects. Try sending 13.

Predict Cranberry’s first notification. In the RxJS run, **✓** means the reader received `complete`. A dash means the reader received nothing. Each cell shows one reader’s notifications in order.

| Channel | Apple | Banana | Cranberry |
| --- | --- | --- | --- |
| `Subject` | 42 | 42 → 4711 → ✓ | ✓ |
| `BehaviorSubject(2013)` | 2013 → 42 | 2013 → 42 → 4711 → ✓ | ✓ |
| `ReplaySubject(2)` | 42 | 42 → 4711 → ✓ | 42 → 4711 → ✓ |
| `ReplaySubject(1)` | 42 | 42 → 4711 → ✓ | 4711 → ✓ |
| `AsyncSubject` | — | 4711 → ✓ | 4711 → ✓ |

The course’s `PublishSubject` corresponds to a plain RxJS `Subject`. We bounded replay to two values because that covers the entire example. The one-value buffer is our extra comparison. On a long-lived feed, [choose a count or time limit](https://www.youtube.com/watch?v=MkBbb9xQq2E&t=364s) deliberately. An unrestricted replay buffer can grow indefinitely.

Apple’s departure is silent. Banana keeps listening. Nobody receives 13. A [plain Subject](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Subject.ts#L59-L143) remembers how it ended, even though it keeps no earlier values for Cranberry. Calling `unsubscribe()` on Apple’s subscription affects only Apple. Calling it on the Subject itself disposes of the channel and can make a later `next` throw in RxJS 7.8.2.

[Meijer’s warning about completing twice](https://www.youtube.com/watch?v=MkBbb9xQq2E&t=184s) concerns Scala. A second [`Promise.complete`](https://www.scala-lang.org/api/2.13.16/scala/concurrent/Promise.html) throws, while `tryComplete` returns `false`. With a [JavaScript Promise](https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Global_Objects/Promise/Promise), later attempts to resolve or reject have no effect.

## Experiment 2 · Move Cranberry one step earlier

Look at the last two rows. Cranberry saw exactly the same thing. How can we tell the two channels apart?

Connect Cranberry just **after 4711 and before completion**. Pause before sending the terminal notification. Then run the experiment twice, once with completion and once with failure. Read each row from left to right, choosing one ending.

| Channel | At connection | Added by `complete()` | Added by `error(e)` |
| --- | --- | --- | --- |
| [Subject](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/Subject.ts#L116-L144) | — | ✓ | error |
| [BehaviorSubject(2013)](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/BehaviorSubject.ts#L19-L23) | 4711 | ✓ | error |
| [ReplaySubject(2)](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/ReplaySubject.ts#L69-L86) | 42 → 4711 | ✓ | error |
| [ReplaySubject(1)](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/ReplaySubject.ts#L69-L86) | 4711 | ✓ | error |
| [AsyncSubject](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/AsyncSubject.ts#L14-L39) | — | 4711 → ✓ | error |

The first table separates **current state** from **saved history**. A new reader of a completed `BehaviorSubject` gets only completion. A `ReplaySubject(1)` still delivers its retained value. The second table separates **saved history** from **a final answer**. An `AsyncSubject` can still replace 4711. If the producer fails, readers never see that candidate.

### How close is an AsyncSubject to a Future?

The Scala exercise calls its last test [AsyncSubjectIsAFuture](https://github.com/headinthebox/CourseraCodeSamplesReactiveProgramming/blob/312ae41b44f6c4519b8bb1a048a88ee05149c7d0/src/test/scala/coursera/rx/Subjects.scala#L103-L119). Our [JavaScript comparison](../test/subjects.test.mjs) tries the same two numbers on both sides.

| What the writer does | Answer | When the reader sees it |
| --- | --- | --- |
| Resolve the same JavaScript Promise with 42, then 4711 | 42 | In a [later Promise reaction](https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Global_Objects/Promise/then) |
| Send 42 and 4711 to an `AsyncSubject`, then complete | 4711 | During the call to `complete()` in this run |

The first resolution wins for the Promise. The last candidate wins on successful completion for the Subject. Complete an empty `AsyncSubject` and the reader gets only ✓. Leave it open and the reader can wait forever. The word *Async* here gives no guarantee of a scheduling delay.

Back at the bike station, 41 becomes the final count only if the producer uses completion to mark the end of the day and sends no more corrections first. If the feed runs all year, a daily total needs its own boundary.

## Experiment 3 · Who needs the power to write?

At [7:38](https://www.youtube.com/watch?v=MkBbb9xQq2E&t=458s) Meijer cautions against scattering mutable Subjects through a program. A writer can push whenever it likes. Readers have no built-in way to request just the next two values upstream. He recommends the selector form of `publish` for sharing an existing source. RxJS 7.8.2 calls that operation [`connect`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/publish.ts#L22-L35).

Suppose one Branch needs the first reading and another needs the last. The source sends both immediately. Can we get both answers from one run?

```ts
import { connect, merge, of, take, takeLast } from 'rxjs'

const readings$ = of(42, 4711)
const answers$ = readings$.pipe(
  connect(shared$ => merge(
    shared$.pipe(take(1)),
    shared$.pipe(takeLast(1))
  ))
)
```

[`connect`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/connect.ts#L97-L109) lets both Branches subscribe before it starts the source. The first leaves after 42. The second stays for completion. Each subscription to `answers$` gets its own shared run.

Our [demo](../src/subjects.ts) also tries passing a default `share()` result to the same two Branches. Both arrangements deliver 42 and 4711. The counter records **two starts with `share()` and one with `connect`**. With this synchronous source, the first Branch can receive 42 and leave before the second Branch subscribes. The reader count drops to zero and [`share()` resets](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/share.ts). Overlapping readers can share a single run.

## Essential Statements

1. **A Scala Promise completes one Future. An RxJS Subject lets a producer supply a sequence that many readers can observe.**
2. **The latest value can change. Successful completion makes the last value final, if there was one.**
3. **To discover what a channel remembers, connect a reader immediately before the end and another immediately after it.**

## Verify it

Run the following commands from the book directory with Node.js 22 or later.

```bash
npm ci
npm run demo:subjects
node --test test/subjects.test.mjs
```

**Try one change.** Move Cranberry’s arrival to just after 42. Which channels deliver 42 immediately? Which one waits and delivers only 4711? Then return to [the earthquake adapter](subscriptions.md#a-detail-worth-checking-in-the-scala-example). What would a late map lose if the adapter used a plain Subject?
