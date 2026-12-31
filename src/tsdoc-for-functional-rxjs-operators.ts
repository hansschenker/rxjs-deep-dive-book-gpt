import type { MonoTypeOperatorFunction } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

type Event = readonly [at: number, value: string]

/**
 * Watch one cold feed with two readers and record the source's connection intervals.
 * The feed sends a, b, c and d at offsets 1, 3, 5 and 7 ms and completes at offset 9.
 *
 * @param policy - Configured sharing operator to apply once to the feed.
 * @param leaveAt - Virtual millisecond at which A leaves. Defaults to 2.
 * @param joinAt - Virtual millisecond at which B joins. Defaults to 6.
 * @returns Each reader's events and the source's connection and disconnection times.
 * @example
 * ```ts
 * readAcrossGap(replayWhileObserved(1)) // B starts with a at 7 ms
 * ```
 */
export function readAcrossGap(
  policy: MonoTypeOperatorFunction<string>, leaveAt = 2, joinAt = 6
) {
  const clock = new TestScheduler(() => {})
  return clock.run(({ cold, flush }) => {
    const source = cold<string>('-a-b-c-d-|')
    const shared$ = source.pipe(policy)
    const A: Event[] = []
    const B: Event[] = []

    /**
     * Attach one reader to the shared output.
     * @param log - Destination for the reader's values and completion.
     * @returns The reader's subscription.
     */
    const watch = (log: Event[]) => shared$.subscribe({
      next: value => log.push([clock.now(), value]),
      complete: () => log.push([clock.now(), 'complete'])
    })

    const a = watch(A)
    clock.schedule(() => a.unsubscribe(), leaveAt)
    clock.schedule(() => watch(B), joinAt)
    flush()
    const connections = source.subscriptions.map(s => [s.subscribedFrame, s.unsubscribedFrame])
    return { A, B, connections }
  })
}

/**
 * Compare a timer's deadline with the moment its source completes.
 * The source sends a, b and c at 0, 100 and 200 ms.
 *
 * @param policy - Configured timing operator.
 * @param completeAt - Virtual completion time in whole milliseconds after 200. Defaults to 600.
 * @returns The timed output including completion.
 * @example
 * ```ts
 * readBurst(waitForSilence(300), 250) // c and completion at 250 ms
 * ```
 */
export function readBurst(policy: MonoTypeOperatorFunction<string>, completeAt = 600) {
  const clock = new TestScheduler(() => {})
  return clock.run(({ hot, flush }) => {
    const source = hot<string>('a 99ms b 99ms c ' + (completeAt - 201) + 'ms |')
    const events: Event[] = []
    source.pipe(policy).subscribe({
      next: value => events.push([clock.now(), value]),
      complete: () => events.push([clock.now(), 'complete'])
    })
    flush()
    return events
  })
}
