# Who asked for the extra receipt?

[Book](../README.md) · [Chapter 11 plan](../journey.md#11--combining-sources) · [TypeScript](../src/receipts.ts) · [Demo](../src/receipts-demo.ts) · [Tests](../test/receipts.test.mjs)

*Companion to Chapter 11 · RxJS 7.8.2 · Hans Schenker and ChatGPT (OpenAI), AI co-author*

At 30 ms a customer presses **Print**. The printer produces a receipt for CHF 18. You check the basket. CHF 18 is exactly right.

Would you accept the program?

## First, give the button a job

The basket updates its total whenever the quantity or price changes. The display should keep up. The printer has a different responsibility. We want one receipt for each press that has a total available. A press before the first total is ignored. A later change to the basket must leave the printer silent.

A recorded checkout plays back these events on a virtual clock.

| Time | Event | What should the printer do? |
|---:|---|---|
| 10 ms | Total becomes CHF 12 | Wait |
| 20 ms | Total becomes CHF 18 | Wait |
| 30 ms | Press B | Issue B for CHF 18 |
| 40 ms | Total becomes CHF 21 | Wait |
| 50 ms | Disconnect the printer | Release both connections silently |

Three candidates deliver a pair containing a press ID and an amount. Each run starts at zero with its own two input sequences. There is no sharing or replay.

| Rule | At 30 ms | At 40 ms |
|---|---|---|
| `zip` pairs the first press with the first total | B · CHF 12 | — |
| `combineLatest` responds to either input once both have a value | B · CHF 18 | B · CHF 21 |
| `withLatestFrom` lets the button capture the latest total | B · CHF 18 | — |

The amount at 30 ms rules out `zip`. The extra receipt at 40 ms rules out `combineLatest` for the printer. That same ability to react to either input is useful when calculating the total from quantity and price.

## Add one early press

Now slip in press **A at 5 ms**, before the first total. Keep every other event exactly where it was. Predict what will come out of the printer at 10 ms.

| Rule | 10 ms | 20 ms | 30 ms | 40 ms |
|---|---|---|---|---|
| `zip` | A · CHF 12 | — | B · CHF 18 | — |
| `combineLatest` | A · CHF 12 | A · CHF 18 | B · CHF 18 | B · CHF 21 |
| `withLatestFrom` | — | — | B · CHF 18 | — |

**All three now print the correct receipt at 30 ms.** Why did the first rule suddenly look right? Press A used up the first total. That left the second total for B. An accidental match can make a bad test pass.

The three rules remember different things. The first keeps a waiting press until it finds a partner. The second remembers the latest press and can use it again. The third uses the press only at the instant it arrives. With no total yet, A is gone.

> When a requirement says “only when”, test the moments that must stay silent.

## Now write the workflow

```ts
import { withLatestFrom, type Observable } from 'rxjs'

export const onPrint = <C, T>(
  clicks$: Observable<C>, totals$: Observable<T>
): Observable<[C, T]> => clicks$.pipe(withLatestFrom(totals$))
```

The left side supplies the trigger. The other input supplies the amount to remember. Calling `onPrint` describes the rule. Connecting the simulated printer starts the playback. In a real shop, the physical button can be pressed whether anyone is listening or not.

## One last change

Where should we turn the number 18 into the text “CHF 18”? Try formatting each incoming total, then try formatting only the amount selected for a receipt.

Both arrangements issue B for CHF 18 at 30 ms. The first formatter receives **12, 18 and 21**. The second receives **18**. If formatting is a pure conversion, the printed text agrees. If that step also records a sale, the two arrangements would record different numbers of sales.

## Run the experiment

From the book repository with Node 22 or later, run the following commands.

```bash
npm ci
npm run demo:receipts
npm test
```

The demo prints six histories. The seven [receipt tests](../test/receipts.test.mjs) check the complete histories and both input lifetimes, then check which amounts reach each formatter. Try removing the total at 10 ms. With only B, why does `zip` now appear correct at 30 ms?

### Where the example came from

The checkout is our adaptation of the [CF-10 click and pointer experiment](https://github.com/hansschenker/rxjs-cf/blob/6b2a68c6c19e9edc4b8485d506e540aa62da72be/docs/CF-10-evidence.md). Its times are illustrative. We used [CF-08](https://github.com/hansschenker/rxjs-cf/blob/6b2a68c6c19e9edc4b8485d506e540aa62da72be/docs/CF-08.md) to separate the display’s job from the printer’s, and [CF-09](https://github.com/hansschenker/rxjs-cf/blob/6b2a68c6c19e9edc4b8485d506e540aa62da72be/docs/CF-09-evidence.md) to ask what survives moving a conversion. The checkout tests verify the adaptation separately.

[Continue to Chapter 12 · Who decides when the next ticket can be read?](readiness.md)
