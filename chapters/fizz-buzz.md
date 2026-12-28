# Why did the second reader start at four?

[Book](../README.md) · [Chapter 6](../journey.md#6--functions-operators-and-composition) · [TypeScript](../src/fizz-buzz.ts) · [Demo](../src/fizz-buzz-demo.ts) · [Tests](../test/fizz-buzz.test.mjs)

*Companion to Chapter 6 · RxJS 7.8.2 · Hans Schenker and ChatGPT (OpenAI), AI co-author*

Anna plays three rounds of FizzBuzz. She saves the first result so that she can show it to Ben. After her game ends, Ben starts a fresh game with the same three numbers.

**Ben’s first result contains four answers.** Anna looks again at her first result. It now contains six.

Both games started with 3. Neither reader subscribed to the other’s game. How did their answers get mixed up?

## Intuition · Solve one round

In [*Haskell for JavaScript programmers*](https://www.youtube.com/watch?v=pUN3algpvMs), Tsoding asks us to solve FizzBuzz without printing anything. That small restriction changes the question. Given one number, what answer should we return?

| Number | 1 | 3 | 5 | 15 |
| --- | --- | --- | --- | --- |
| Answer | 1 | Fizz | Buzz | FizzBuzz |

We can check all four cases without a console, a clock or RxJS. Now suppose the numbers arrive one at a time. For 15, does it matter whether the previous number was 3 or 5? No. For a display of **all answers so far**, it matters very much.

One decision belongs to the current value. The other depends on history. That is how we choose between `map` and `scan`.

## Specification · What may change?

For the experiment, each reader receives 3, 5 and 15 in order. The source runs synchronously on each subscription. Anna finishes before Ben connects. Neither game uses `share` or `shareReplay`.

| Arrival | Answer | History delivered to this reader |
| --- | --- | --- |
| 3 | Fizz | Fizz |
| 5 | Buzz | Fizz, Buzz |
| 15 | FizzBuzz | Fizz, Buzz, FizzBuzz |

We want two guarantees.

1. **A fresh start.** Each reader sees one answer on the first delivery.
2. **A stable past.** A reader who keeps the first result still sees only Fizz after both games finish.

Before reading the next table, decide whether giving each player a separate sheet of paper guarantees both. What if Anna keeps writing on the sheet she saved?

## Verification · Ask twice

At each delivery we write down the length as a number. We also keep the actual array we received. After Ben finishes, we inspect Anna’s first array again.

| How we keep history | Anna’s lengths | Ben’s lengths | Size of Anna’s first array at the end |
| --- | --- | --- | ---: |
| Both games write on one array | 1, 2, 3 | 4, 5, 6 | 6 |
| Each game writes on its own array | 1, 2, 3 | 1, 2, 3 | 3 |
| Each update returns a new array | 1, 2, 3 | 1, 2, 3 | 1 |

The middle row is the interesting one. A test that checks only the lengths at delivery would pass. The saved result reveals the mistake.

> A new subscription can give us a fresh execution. A pure update lets us keep the past.

### One function, three ways to use it

Here is our rule for positive integers. We use an early return to make the overlap at 15 easy to see.

```ts
import { map, of, range } from 'rxjs'

type Answer = number | 'Fizz' | 'Buzz' | 'FizzBuzz'

const fizzBuzz = (n: number): Answer => {
  if (n % 15 === 0) return 'FizzBuzz'
  if (n % 3 === 0) return 'Fizz'
  if (n % 5 === 0) return 'Buzz'
  return n
}

const labelNumbers = map(fizzBuzz)
const answers$ = of(3, 5, 15).pipe(labelNumbers)
```

- `fizzBuzz(15)` computes one answer immediately.
- `map(fizzBuzz)` configures a reusable operator. Its input will be a sequence.
- `of(3, 5, 15).pipe(labelNumbers)` describes a game. No number has been labelled yet.
- Connecting a reader starts this source. The operator calls the rule for each number. A reader can print, render or test each answer.

The same rule works in `[3, 5, 15].map(fizzBuzz)`. The array gives us all three answers immediately. With RxJS we can keep the operator and replace the source with a timed sequence. Only the arrival times change if we send the same numbers in the same order and stay connected.

Try `range(1, 100).pipe(labelNumbers)` for the full game. RxJS takes a starting number and a **count**. Try starting at 14 with a count of 3 to see the difference from an inclusive upper bound.

### How the games came to share an array

The following reducer deliberately changes the array it receives.

```ts
const overwrite = (previous: Answer[], answer: Answer) => {
  previous.push(answer)
  return previous
}
```

The table comes from changing just the way we keep the answers.

```ts
import { defer, scan } from 'rxjs'

// 1. The array is created once when this expression runs.
const both$ = answers$.pipe(scan<Answer, Answer[]>(overwrite, []))

// 2. Each subscription constructs a new scan with a fresh array.
const separate$ = defer(() => answers$.pipe(scan<Answer, Answer[]>(overwrite, [])))

// 3. Each update leaves the previous result intact.
type History = readonly Answer[]
const append = (previous: History, answer: Answer): History =>
  [...previous, answer]

const snapshots$ = answers$.pipe(scan<Answer, History>(append, []))
```

In the first version, each subscription gets a local variable for the current state. Both variables initially point to the same array. Anna’s three calls to `push` change the starting value that Ben will receive. The two source executions remain independent.

In the second version, `defer` gives Ben a fresh array. Anna still has three references to the same sheet of paper. In the third version, both readers can safely start from the same empty array because the update leaves it alone. Each answer here is a number or a string. For nested objects we must also protect the parts inside that we change.

Copying a growing history on every update is expensive. We keep only three answers here. If the display needs only a count, use `scan(count => count + 1, 0)`. If it needs only the last ten answers, keep a bounded history.

### What happens when a reader leaves?

The last test gives the game a clock. Both readers connect at 0 ms. Numbers arrive at 1, 3 and 5 ms. Anna uses `take(1)`. Her connection closes at 1 ms. Ben sees all three updates and his source completes at 7 ms. The test checks both connection lifetimes as well as the answers.

If two displays should follow **one** game, decide where to share the execution and what a late reader should see. Sharing a mutable array by accident answers neither question.

## Which restrictions help us write RxJS?

Tsoding introduces the restrictions as a [JavaScript exercise at 1:41](https://www.youtube.com/watch?v=pUN3algpvMs&t=101s). Here is how we use them in this book.

| Exercise | Practice we carry into a workflow |
| --- | --- |
| [Compose pure functions](https://www.youtube.com/watch?v=pUN3algpvMs&t=39s) | Write the rule for one value first. Supply every changing input, including the time if the decision needs it. |
| [Avoid side effects](https://www.youtube.com/watch?v=pUN3algpvMs&t=217s) | Return the answer. Let an explicit adapter or reader perform the write. Keep logging out of the calculation. |
| [Avoid assignments and arrays](https://www.youtube.com/watch?v=pUN3algpvMs&t=268s) | Protect inputs, previous results and shared objects. A function may build a fresh local array. |
| [Take one argument at a time](https://www.youtube.com/watch?v=pUN3algpvMs&t=309s) | Configure a reusable function when one input is known early. Keep `(previous, answer)` together when both arrive at the same decision. |
| [Build a list and bridge to JavaScript](https://www.youtube.com/watch?v=pUN3algpvMs&t=501s) | Put conversions at the boundary. Keep arrays when they fit. A sequence can deliver useful answers before it completes. |
| [Solve FizzBuzz one number at a time](https://www.youtube.com/watch?v=pUN3algpvMs&t=830s) | Try the same rule on a number, an array and an Observable. Test the order and lifetime separately. |

**When does currying help?** The video rewrites addition so that it accepts one argument at a time. Try the same idea with divisibility. The rule `divisibleBy = divisor => n => n % divisor === 0` lets us name `divisibleBy(3)` once and use the resulting predicate each time a number arrives. We do something similar in the [station workflow](../src/saved-stations.ts). We choose the queue key first and supply the commands and the write operation later.

**What does a syntax rule miss?** The one-line function `n => ({ n, at: Date.now() })` can give two different answers for 15. Pass the time in as data and `(n, at) => ({ n, at })` becomes easy to test. The extra argument has made the dependency visible.

An `if` can return a perfectly predictable answer. Even the synchronous implementation of [RxJS `range`](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/range.ts#L84-L91) uses a loop and checks whether the reader has closed the connection.

Look at [the inbox in CF-30](https://github.com/hansschenker/rxjs-cf/blob/main/examples/CF-30.mts#L31-L51). Message 43 is waiting when 42 arrives. A loop releases 42 and 43 in order. It works on a copy of the waiting map and a fresh array, so the old inbox still tells us that 43 was waiting. Then revisit [Why did Bern come back?](saved-stations.md) The same pure update receives replies in different orders. Which part of the workflow chooses that order?

## Run the experiment

From the book repository with Node.js 22 or later, run the following commands.

```bash
npm ci
npm run demo:fizz-buzz
node --test test/fizz-buzz.test.mjs
```

The video supplies the JavaScript constraints and the FizzBuzz problem. The two readers, the three history experiments and the recommendations above are our extension. For the implementation details in RxJS 7.8.2, follow [how `map` invokes the rule](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/map.ts#L47-L60), [where `scan` captures the seed](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/scan.ts#L88-L95), [where each subscription initializes its state](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/scanInternals.ts#L21-L50) and [when `defer` calls the factory](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/defer.ts#L50-L56).
