# Pict and RxJS as functional DSLs

[Book](../README.md) · [Chapter 10 · Time as an input](../journey.md#10--time-as-an-input) · [Animation Lab](https://netxpert.ch/rxjs-animations/) · [Five experiments](#five-experiments)

*Companion to Chapter 10 · RxJS 7.8.2 · Hans Schenker, author · ChatGPT (OpenAI), AI co-author*

**[Follow the interactive lesson](https://netxpert.ch/rxjs-deep-dive-course-gpt/pict-and-rxjs/)** · [Open the worksheet with all five experiments](https://netxpert.ch/rxjs-deep-dive-course-gpt/pict-and-rxjs/#worksheet)

Open [Reversal](https://netxpert.ch/rxjs-animations/#reversal). Move the slider to **1.00 / 4.00 s**. Both fish face left. Are they turning at the same speed?

One still picture leaves the question open. Move to **0.50 s**. The orange fish points down. The green fish still faces right. Now advance to **1.50 s**. The orange fish points up. The green fish has already made a full turn.

![At half a second the fish have turned 90 and 0 degrees. At one second they have both turned 180 degrees. At one and a half seconds they have turned 270 and 360 degrees.](../figures/pict-reversal.svg)

The orange fish takes two seconds to turn. The green one waits half a second, turns in one second, then waits another half second. **While both move, the green fish turns twice as fast.** Each column in the figure samples the same [two pictures used by the lab](https://github.com/hansschenker/rxjs-animations/blob/a12b86d8b08d2a7234e986f52e2e301e206b9f1f/src/experiments.ts) at one moment.

There is a second puzzle. The function that places two pictures beside each other also works when both pictures move. How can it do that without knowing which fish turns first?

## The result can be the next input

A domain-specific language, or DSL, gives us a vocabulary for one kind of work. [Pict](https://docs.racket-lang.org/rhombus-pict/index.html) lets a Rhombus programmer describe pictures. We use RxJS as a functional language for describing reactive computations in TypeScript.

Think of the [tank we built around a fish](motion.md#one-picture-one-moment). Give the tank function a whole school. It can still measure its occupant because the school is a picture too. Give it a turning fish. At each moment it can measure the picture it sees then.

Remember [the station search in Chapter 2](02-linq.md#rxjs-as-a-language-for-composing-reactive-computations). We combined `map`, `filter` and `take` into a new operator called `firstTwoMatches`. We could use it anywhere we needed an operator from a sequence of strings to a sequence of strings. Applying it to the station edits gave us another Observable sequence, ready for `toArray`.

| What we want to do | Our picture vocabulary | RxJS 7.8.2 |
| --- | --- | --- |
| Transform one description | Rotate a picture with `rotate` | Project each value with `map` |
| Compose several descriptions | Arrange pictures with `beside` | Accept arrivals from several sources with `merge` |
| Build a new operation from old ones | Play a picture forward and then in reverse | Apply a projection and then a filter |
| Observe the result | Choose a moment and draw the frame | Connect an observer and receive notifications |

The comparison concerns composition. Placing the same picture twice gives two visible copies. Passing the same on-demand source twice to `merge` makes two subscriptions. Whether those connections share work is a separate decision.

## What the picture remembers

The [ICFP paper](https://doi.org/10.1145/3828692) gives an animated picture both a **bounding box** for layout and a **time box** for coordination (§4.2). A presentation step is an *epoch*. Its *extent* is the time the movement takes. Reversal has two epochs of 2,000 ms each. You can wait through a long discussion between presses of **Step**. That pause adds no time to either movement.

The parent chooses one moment. Each child translates it into its own progress. At 0.50 s the orange fish is a quarter of the way through its turn and the green fish is just starting. Once the two snapshots are ready, the ordinary side-by-side layout can position them. Our [`lift` function](https://github.com/hansschenker/rxjs-animations/blob/a12b86d8b08d2a7234e986f52e2e301e206b9f1f/src/picture.ts) repeats this calculation for any requested moment.

The tank exposes a different kind of memory. A width of 184 tells us how wide the old tank was. It cannot tell us how much water to leave around a new occupant. For that we need the **rule and its inputs**.

In Pict an ordinary Rhombus function can combine pictures directly. The authors call this the *shallow* side of embedding a language. Pict also records enough structure to inspect and rebuild a composition, the *deep* side (§§4.3 and 5.3). In our implementation, `replace` follows declared dependencies, reuses unchanged pictures and rebuilds affected parents. A measurement hidden in a function can still go stale. RxJS cannot discover the contents of an arbitrary projection for us.

## Five experiments

Open each link in a browser. **Reset** shows the start, **Step** runs one epoch and **Play** continues through the remaining epochs. Replacement opens on its final frame.

| Experiment | Try this | What it tells us |
| --- | --- | --- |
| [01 · Replacement](https://netxpert.ch/rxjs-animations/#replacement) | Press Reset, then Play. Watch the glass as the urchin grows. | One tank keeps its old size, 184 × 112. The other applies the margin rule again and reaches 236 × 236. |
| [02 · Reversal](https://netxpert.ch/rxjs-animations/#reversal) | Step forward, wait and step again. | The second press reverses the motion. Sampling the same picture backwards needs no collection of past frames. |
| [03 · Magic Move](https://netxpert.ch/rxjs-animations/#magic-move) | Follow the dashed line while the school rearranges twice. | Each new layout locates the same leaders by keys A and D. Their positions change and the line follows. |
| [04 · Recursion](https://netxpert.ch/rxjs-animations/#recursion) | Step four times. Count the groups before counting the fish. | Replacing every occurrence of one shared motif with three copies gives 1, 3, 9, 27 and 81 fish. |
| [05 · Evaluation](https://netxpert.ch/rxjs-animations/#evaluation) | Stop after the third step. What is left to do? | The body and rotated tail are ready. The fourth step joins them. The lab specifies these reductions explicitly. |

Magic Move and Recursion use identity for different purposes. A key tells us **where a visible group went**. A reference in the construction tells us **which uses to replace**. The paper’s [Magic Move example](https://github.com/oflatt/pict-demo/blob/bb7c15631f0e71a3001b8ce44354669fb09f90d5/magic_move.rhm) finds shared pictures. Our lab takes its approach to keys and moving connectors from a [separate e-graphs presentation](https://github.com/oflatt/codemetaltalk2026/blob/ad9903e09cce2f588d1f9606d3688909c9afbb50/slidehelpers/magicmove.rhm).

## Who decides when to draw?

The picture can answer “What would I see at this moment?” The player answers “Which moment should we show next?” In the lab a cue contains a zero-based epoch and a fraction `n` from 0 to 1. The display counts epochs from one.

```ts
const orange = playThenReverse(spin(fish(coral), 2000))
const green = playThenReverse(spin(fish(mint), 1000))
const scene = beside(118, tank(orange), tank(green))

const still = scene.at({ epoch: 0, n: 0.5 })
const ticks$ = player(commands$)
const frames$ = ticks$.pipe(map(cue => scene.at(cue)))
```

Here `still` is the middle frame of the first turn. It takes no clock to compute it. The last line describes a sequence of frames. Once the view connects, a play command starts a Branch driven by `animationFrames()`. The [player](https://github.com/hansschenker/rxjs-animations/blob/a12b86d8b08d2a7234e986f52e2e301e206b9f1f/src/player.ts) uses `switchMap` so a pause, seek or new experiment cancels that Branch. Pict’s `switch` orders pictures in time. We call that operation `sequence`.

The controls and drawing share ticks through `shareReplay({ bufferSize: 1, refCount: true })`. Closing the last view releases the running clock. Computing the whole scene in one `map` keeps both fish on the same cue. [One picture, one moment](motion.md#one-picture-one-moment) shows why two projections of a shared clock can otherwise produce a mixed pair.

**One last check.** Change playback to 0.5×. After one second of real playback the animation has advanced half a second. Seek directly to 1.00 s of animation time and both fish face left again. A deterministic picture lets us ask for an earlier moment. A live station feed needs stored reports or a way to reconstruct them before it can answer the same question.

## Essential Statement

> **Pict is a DSL for composing pictures.**  
> **RxJS is a DSL for composing reactive computations.**  
> **Together, they allow us to describe pictures whose composition evolves over time.**

[Statement 228 in the glossary](https://netxpert.ch/rxjs-cse-glossary/statements.html#statement-228) · [Course teaching notes](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/main/lessons/pict-and-rxjs.md)

## Follow the evidence

- Oliver Flatt’s [ICFP 2026 talk on composition](https://www.youtube.com/watch?v=TyJv8ewUVvM&t=301s), [replacement](https://www.youtube.com/watch?v=TyJv8ewUVvM&t=496s) and [the design of the DSL](https://www.youtube.com/watch?v=TyJv8ewUVvM&t=759s), with the [slide source](https://github.com/oflatt/talks/tree/4c7441885c94abf3e7cd77895ed3637405bed786/2026-icfp-pict).
- Oliver Flatt, Robert Bruce Findler and Matthew Flatt, [*Animated Pictures for Slide Presentations: From the Shallows to the Depths of a Domain-Specific Language*](https://doi.org/10.1145/3828692), ICFP 2026. See also the Rhombus manual on [animation](https://docs.racket-lang.org/rhombus-pict/animated-pict.html) and [rebuilding](https://docs.racket-lang.org/rhombus-pict/rebuild.html).
- Our [analysis](https://github.com/hansschenker/rxjs-animations/blob/a12b86d8b08d2a7234e986f52e2e301e206b9f1f/docs/pict-and-rxjs.md), [Pict-to-TypeScript comparison](https://github.com/hansschenker/rxjs-animations/blob/a12b86d8b08d2a7234e986f52e2e301e206b9f1f/docs/pict-reference.md), [picture checks](https://github.com/hansschenker/rxjs-animations/blob/a12b86d8b08d2a7234e986f52e2e301e206b9f1f/test/picture.test.mjs) and [clock checks](https://github.com/hansschenker/rxjs-animations/blob/a12b86d8b08d2a7234e986f52e2e301e206b9f1f/test/player.test.mjs). The lab implements selected Pict ideas in TypeScript. Its evaluation example follows four prepared steps and does not interpret arbitrary TypeScript.
