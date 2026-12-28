# What survives a change of plan?

[Book](../README.md) · [Time as an input](../journey.md#10--time-as-an-input) · [TypeScript](../src/motion.ts) · [Tests](../test/motion.test.mjs)

*Companion to Chapter 10 · RxJS 7.8.2 · Hans Schenker and ChatGPT (OpenAI), AI co-author*

A train symbol on the station display is moving from 0 to 100. It reaches 40. A correction arrives. Its new destination is 20.

Cover the next paragraph and predict the first position we should see after the correction. Now answer a different question. What were the **last two destinations**?

They were 100 and 20. If we draw a smooth journey between them, the train jumps from 40 to 100 before it heads back. We have remembered both instructions and forgotten where the train is.

## One clock hand, one vehicle

Ben Lesh animates the second hand of a clock in [Advanced RxJS: State Management and Animations](https://www.youtube.com/watch?v=X_RnO7KSR-4&t=2125s), a 2017 Jazoon TechDays talk. Each tick gives a new angle. To fill in the movement between angles, he pairs successive values, then starts a short animation for the new pair. This is called *tweening*. When each move has time to finish, the previous destination is exactly where the hand is resting.

Enrico Piccinin credits the talk in [How to think reactively and animate moving objects using RxJs](https://www.freecodecamp.org/news/thinking-reactively-how-to-animate-with-movement-objects-using-rxjs-692518b6f2ac/) (2018). His controller changes a vehicle’s acceleration. Let go of the pedal and the vehicle can keep moving. No destination has been specified.

Try Lesh’s [velocity experiment](https://www.youtube.com/watch?v=X_RnO7KSR-4&t=1302s) first. Moving one pixel per frame gives 60 pixels per second on one display and 120 on another. Specify 50 pixels per second instead. After two seconds, both displays put the symbol at 100 pixels, provided we sample both at that instant. A frame gives us a chance to look. The elapsed time tells us how far to go.

Both examples give us positions over time. Look at what it takes to calculate the next one.

| Question | Move to a destination | Respond to an accelerator |
| --- | --- | --- |
| What arrives? | A target | A new acceleration |
| What does time tell us? | How far through this move are we? | How long did the previous acceleration apply? |
| What must survive a change? | The last displayed position in our example | Position and velocity |
| What can end? | One move can finish or be cancelled | An acceleration can end while motion continues |

The same distinction applies to the station finder. A progress bar can ease towards a reported percentage. A trip meter must account for every interval at the speed that applied then. Both end up as numbers in a view.

The following experiments are our own. We use deliberately sparse observations to make the decisions visible. Each Motion Lab link opens in your browser at a moment when you can predict what happens next. Press **Next** to check your prediction. You can also run the [TypeScript examples](../src/motion-demo.ts) locally.

## 1 · Which position does a new Branch inherit?

Lesh separates the [time available for drawing](https://www.youtube.com/watch?v=X_RnO7KSR-4&t=549s) from the [fraction of the journey elapsed](https://www.youtube.com/watch?v=X_RnO7KSR-4&t=1407s). For a one-second move, 400 ms means 40% of the time has passed. With linear motion from 0 to 100, the position is 40. Inserting ten extra frames before 400 ms leaves that answer unchanged.

Give each target its own one-second move. Our test clock supplies frames 400 and 1,030 ms after **each connection**.

[Run Redirect in the Motion Lab](https://netxpert.ch/rxjs-deep-dive-course-gpt/#redirect). Both symbols are at 40. When the correction arrives at 450 ms, where will each symbol be?

| Time | Event | Start from previous target | Start from last display |
| ---: | --- | ---: | ---: |
| 0 ms | Aim for 100 | 0 | 0 |
| 400 ms | First frame | 40 | 40 |
| 450 ms | Aim for 20 | **100** | **40** |
| 850 ms | 40% through the second move | 68 | 32 |
| 1,480 ms | First frame past the second deadline | 20 | 20 |

The right column follows a display rule. We keep the last value sent to the view, 40. A simulation that evaluates the old course at the exact command time would start at 45. Each answer specifies a different meaning of *current*.

Both columns use `switchMap`. At 450 ms it **unsubscribes** from the old Branch. That Branch receives no `complete` notification and its scheduled frame at 1,030 ms never reaches the display. The new Branch starts its own clock. We keep `scan` downstream of the switch so the same position survives both Branches.

> Cancellation decides which future values can arrive. State decides where the next movement begins.

**Why wait until 1,480 ms?** The new deadline is 1,450 ms. There is no frame there. If we simply discard fractions above one, we finish at 32. We cap the fraction at one and include that last value before completing. Cancelling a Branch early must never manufacture its destination.

For a different feel, transform the time fraction before scaling it to a distance. At halfway, linear motion gives 50 out of 100. Squaring the fraction gives 25. An [elastic easing function](https://www.youtube.com/watch?v=X_RnO7KSR-4&t=1664s) can even move past the destination and return. Cap the **time** fraction before applying the curve so that the curve can still overshoot.

## 2 · The pedal changes between frames

Suppose a vehicle starts from rest. Set its acceleration to 4 m/s². Release the accelerator after half a second.

[Run Coast in the Motion Lab](https://netxpert.ch/rxjs-deep-dive-course-gpt/#coast). The next display frame arrives at one second. With no drag or braking, how far has the vehicle travelled?

| Interval | Acceleration | Velocity | Distance during interval |
| --- | ---: | ---: | ---: |
| 0 to 500 ms | 4 m/s² | 0 to 2 m/s | 0.5 m |
| 500 to 1,000 ms | 0 m/s² | 2 to 2 m/s | 1.0 m |

The first half averages 1 m/s. The second half holds 2 m/s. At one second the vehicle has travelled **1.5 m**. If the only observation is at one second and we apply the latest acceleration to that whole second, we calculate **0 m**. We have lost the interval during which the pedal was down.

Piccinin’s [working vehicle code](https://github.com/EnricoPicci/mobile-object-observables/blob/e74cab95325a7c1e4e8cfb6bb0c64fba912c975e/server/src/mobile-object/mobile-object.ts#L62-L170) keeps velocity and distance in one closure per axis. Each closure lives outside the `switchMap` that replaces the calculation for an acceleration. The server normally measures small intervals with a shared timer per vehicle. Its calculation uses the velocity at the **start** of the interval plus half the velocity change to find average velocity. That ordering matters if you try the article’s last inline example.

Our one-dimensional version gives every command a timestamp on the same clock as the observations. We advance to that time under the old setting, then install the new one. This lets us represent the half-second change even when no frame arrives there. It also avoids starting another clock for each change. We omit the server’s speed limit, braking and low-speed cutoff.

**Try removing the frames.** Keep the commands and the final observation. Insert extra observations wherever you like. Under our constant-acceleration rule between commands, the final position and velocity should agree within rounding error. Delete the release command instead and the answer changes to 2 m at 4 m/s. This is the difference between losing an observation and losing an input.

## 3 · The car moves five times. How often does its speedometer change?

The [companion repository](https://github.com/EnricoPicci/mobile-object-observables/tree/e74cab95325a7c1e4e8cfb6bb0c64fba912c975e) adds a third problem. One controller can change the vehicle while several people watch it. Follow one command through the system.

1. The [controller](https://github.com/EnricoPicci/mobile-object-observables/blob/e74cab95325a7c1e4e8cfb6bb0c64fba912c975e/controller-app/src/app/controller-pad/controller-pad.component.ts#L60-L143) sends acceleration commands. Releasing the joystick sends zero acceleration on both axes. Braking has a separate command.
2. The [server](https://github.com/EnricoPicci/mobile-object-observables/blob/e74cab95325a7c1e4e8cfb6bb0c64fba912c975e/server/src/server-multi-object.ts#L100-L173) introduces a new monitor to vehicles already present and those added later. `mergeMap` keeps an independent Branch for each vehicle. The [stop rule](https://github.com/EnricoPicci/mobile-object-observables/blob/e74cab95325a7c1e4e8cfb6bb0c64fba912c975e/server/src/server-multi-object.ts#L218-L222) ends a delivery when that vehicle disappears or that monitor disconnects.
3. The [monitor](https://github.com/EnricoPicci/mobile-object-observables/blob/e74cab95325a7c1e4e8cfb6bb0c64fba912c975e/monitor-app/src/app/remote-monitor/remote-monitor-multi.component.ts#L119-L146) updates the icon’s position and heading **before** `throttleTime(100)`. It updates the numerical readings **after** it.

[Run Monitor in the Motion Lab](https://netxpert.ch/rxjs-deep-dive-course-gpt/#monitor). Both views receive A. Which of the next four reports will reach the gauge? A dash means that the previous reading stays on screen.

| Time in ms | 0 | 30 | 60 | 90 | 120 |
| --- | --- | --- | --- | --- | --- |
| Incoming report | A | B | C | D | E |
| Icon update | A | B | C | D | E |
| Gauge update | A | — | — | — | E |

The first report opens a 100 ms exclusion interval for the gauges. At 100 ms there is no new report to display. E arrives at 120 ms and passes. Move the throttle before the icon update and the car also skips B, C and D. The server sees exactly the same commands in both runs.

Our version makes the two consumers explicit. They share one live subscription. A gauge joining a running feed waits for its next report. By contrast, a late subscriber to our vehicle state immediately receives its most recent value while another view is connected. Closing the last view tears down an unfinished simulation. If a simulation must keep running in an empty room, the session needs its own connection.

One more boundary matters. The historical [Socket.IO adapter](https://github.com/EnricoPicci/mobile-object-observables/blob/e74cab95325a7c1e4e8cfb6bb0c64fba912c975e/server/src/socket-obs.ts#L26-L47) registers listeners without returning a removal function. To verify a modern adapter, check that the final unsubscribe removes the listener as well as stopping delivery. The experiments here test RxJS connections in memory.

## Try it in RxJS 7.8.2

From the repository root, run `npm ci` once, then `npm run demo:motion` and `npm test`. Compare the [workflow](../src/motion.ts), [three runs](../src/motion-demo.ts) and [independent expectations](../test/motion.test.mjs). The first experiment gives each Branch an on-demand elapsed-time sequence. Here is how to supply the browser clock instead.

```ts
import { animationFrames, map, type Observable } from 'rxjs'
import { follow } from './motion.js'

function trainPositions(targets$: Observable<number>) {
  const elapsedMs$ = animationFrames().pipe(map(frame => frame.elapsed))
  return follow(targets$, elapsedMs$, 1000)
}
```

Connect a view to start the workflow. Each new target starts its own elapsed clock. Closing the view cancels its active Branch. Completing the target sequence lets the last move finish if its frames keep arriving. When two displays must follow the very same animation, share the result of `follow`. Sharing a running elapsed clock across moves would give a new move an old starting time.

The central part of `follow` reads as follows. Each Branch sends the instruction to aim, then changes calculated from elapsed time. Each change is a pure function from one slide state to the next.

```ts
return targets$.pipe(
  switchMap(changesFor),
  scan((slide, change) => change(slide), initial),
  map(slide => slide.x)
)
```

Go back to [the station search](04-first-principles.md#a-three-level-teaching-model). A new query clears the old list. A new destination keeps the old position. Both cancel the previous Branch. **What should a new request invalidate, and what should it inherit?**

## One picture, one moment

Put a fish in a tank. The glass should leave 20 units of water on every side. Replace the 144 × 72 fish with a 196 × 196 sea urchin. Before looking, predict the size of the tank.

Oliver Flatt shows [what happens to the spines](https://www.youtube.com/watch?v=TyJv8ewUVvM&t=530s) in his ICFP 2026 talk. In [Rhombus Pict](https://docs.racket-lang.org/rhombus-pict/index.html), a fish is a picture. Two fish side by side are also a picture. We can put either one into the same tank function. We already use this functional idea in RxJS. A transformed Observable is another Observable we can compose.

The authors go a step further. A picture can remember which other pictures it depends on and how to rebuild itself. See [Flatt, Findler and Flatt, §4.3](https://doi.org/10.1145/3828692) and the [tank example in the talk](https://github.com/oflatt/talks/blob/4c7441885c94abf3e7cd77895ed3637405bed786/2026-icfp-pict/talk/explain_replace.rhm).

In [the Replacement experiment](https://netxpert.ch/rxjs-animations/#replacement), press **Replay**. The left tank keeps its original measurements, **184 × 112**. The right tank keeps the rule for calculating its size. It grows to **236 × 236**. Now drag the slider backwards. Can the fish and the glass disagree about which moment they are showing?

Try a smaller prediction. A shared clock sends 1 and then 2. One Branch reports the tick. A second multiplies it by ten. We combine the latest values. After `[1, 10]`, what comes next?

With the synchronous delivery order in [our test](https://github.com/hansschenker/rxjs-animations/blob/a111ee055a1d20f1e888c39eb28f9f4ddbc77b2a/test/picture.test.mjs), the view receives **`[2, 10]`** before `[2, 20]`. The clock is already shared. One Branch has received the tick and the other is still waiting. The browser may never paint that intermediate pair, but the observer receives it.

In the lab we compute the whole picture from one cue with `ticks$.pipe(map(cue => scene.at(cue)))`. The same cue supplies the animal and the tank. We can also ask the picture for a particular moment without running the clock. A live source needs a recording or a way to reconstruct earlier values before we can do that.

> Sharing decides how many clocks run. Sampling the whole picture together decides whether its parts agree on the time.

**Continue with [Pict and RxJS as functional DSLs](pict-and-rxjs.md).** Put two turning fish beside each other. At one second both face left. Which is turning faster?

Compare three moments in the [interactive lesson](https://netxpert.ch/rxjs-deep-dive-course-gpt/pict-and-rxjs/), then make a prediction for each of the [five experiments](pict-and-rxjs.md#five-experiments) in the [interactive worksheet](https://netxpert.ch/rxjs-deep-dive-course-gpt/pict-and-rxjs/#worksheet).

See [the full analysis](https://github.com/hansschenker/rxjs-animations/blob/main/docs/pict-and-rxjs.md) and [Chapter 15 on reading the whole workflow](../journey.md#15--read-the-entire-workflow).

### Follow the evidence

- Lesh’s [change of perspective](https://www.youtube.com/watch?v=X_RnO7KSR-4&t=274s), [subscription-time origin](https://www.youtube.com/watch?v=X_RnO7KSR-4&t=1170s), [overlap and queue](https://www.youtube.com/watch?v=X_RnO7KSR-4&t=1987s) and [clock hand](https://www.youtube.com/watch?v=X_RnO7KSR-4&t=2170s). Time references follow the talk transcript.
- Piccinin’s [vehicle tests](https://github.com/EnricoPicci/mobile-object-observables/blob/e74cab95325a7c1e4e8cfb6bb0c64fba912c975e/server/src/mobile-object/mobile-object.spec.ts#L187-L227) and [server tests](https://github.com/EnricoPicci/mobile-object-observables/blob/e74cab95325a7c1e4e8cfb6bb0c64fba912c975e/server/src/server-multi-object.spec.ts#L96-L147). The [historical server](https://github.com/EnricoPicci/mobile-object-observables/blob/e74cab95325a7c1e4e8cfb6bb0c64fba912c975e/server/package.json#L24-L30) declares RxJS `^6.2.0`.
- RxJS 7.8.2 sources for [animationFrames](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/observable/dom/animationFrames.ts), [switchMap](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/switchMap.ts), [takeWhile](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/takeWhile.ts) and [shareReplay](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/shareReplay.ts).
- [CF-21 on integrating motion](https://github.com/hansschenker/rxjs-cf/blob/main/docs/CF-21.md#integral-in-rxjs) and [CF-24 on Line, Branch, Loop, Split and Join](https://github.com/hansschenker/rxjs-cf/blob/main/docs/CF-24.md#two-level-teaching-model). The position update is a Line. A target starts a Branch. Two views Split from shared state. Commands and observations Join in time order. A feedback Loop appears if a controller uses the reported state to issue its next command.
