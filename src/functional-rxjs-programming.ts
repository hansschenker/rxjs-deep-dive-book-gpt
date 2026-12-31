import {
  asyncScheduler, debounceTime, distinctUntilChanged, pipe, scan, startWith,
  switchMap, takeUntil, throttleTime,
  type Observable, type OperatorFunction
} from 'rxjs'
import { replayKeepConnected, replayWhileObserved } from './configuration-composition.js'

// 1. A pure function interprets one station action.
/**
 * An arrival, a departure or a reset of the station count.
 */
export type Action = 'enter' | 'leave' | 'reset'

/**
 * The current number of people at the station.
 */
export type Model = number

/**
 * Calculate the next count for a single station action.
 * Entering adds one, leaving stops at zero and resetting returns zero.
 *
 * @param state - Current occupancy.
 * @param action - The next station action.
 * @returns The updated count.
 * @example
 * ```ts
 * update(0, 'leave') // 0
 * update(2, 'enter') // 3
 * ```
 */
export function update(state: Model, action: Action): Model {
  switch (action) {
    case 'enter': return state + 1
    case 'leave': return Math.max(0, state - 1)
    case 'reset': return 0
  }
}

// 2. Functions return settings. They create neither timers nor subscriptions.
/**
 * Choose whether the first value opens a window with an immediate emission.
 * @param enabled - Whether to emit on the leading edge.
 * @returns The leading-edge setting.
 */
const leading = (enabled: boolean) => ({ leading: enabled })

/**
 * Choose whether a window may emit its most recent pending value when it closes.
 * @param enabled - Whether to emit on the trailing edge.
 * @returns The trailing-edge setting.
 */
const trailing = (enabled: boolean) => ({ trailing: enabled })

// 3. Decide the policy now. Leave the duration or initial model open.
/**
 * Choose the throttle edges now and supply the window duration in milliseconds later.
 * Leading emits immediately. Trailing emits the latest pending value at the deadline.
 * Each subscription owns its timer and unsubscribing cancels pending delivery.
 *
 * @param edges - Leading and trailing flags for this factory. Disabling both suppresses all values.
 * @returns A duration factory producing a type-preserving throttle operator.
 * @example
 * ```ts
 * const lastInWindow = throttleWith({ leading: false, trailing: true })
 * const samples$ = interval(100).pipe(lastInWindow(300))
 * ```
 */
export const throttleWith = (edges: Readonly<{ leading: boolean, trailing: boolean }>) =>
  (milliseconds: number) => <T,>(source$: Observable<T>) =>
    source$.pipe(throttleTime(milliseconds, asyncScheduler, edges))

/**
 * Bind the station rule before choosing the opening count.
 * @param rule - Calculate the next count from one action.
 * @returns A factory taking the opening count and producing an action-to-count operator.
 */
const accumulateWith = (rule: typeof update) => (opening: Model): OperatorFunction<Action, Model> =>
  pipe(scan(rule, opening), startWith(opening))

// 4. Each name fixes a decision. The remaining arguments vary by application.
/**
 * Emit immediately, then ignore arrivals until the throttle window ends.
 * Each reader has its own window. No value is saved for the trailing edge.
 *
 * @param milliseconds - Duration of the window in milliseconds.
 * @returns A type-preserving operator that emits the first eligible value.
 * @example
 * ```ts
 * const first$ = of('a', 'b', 'c').pipe(throttleLeading(300)) // 'a'
 * ```
 */
export const throttleLeading = throttleWith({ ...leading(true), ...trailing(false) })

/**
 * Emit the latest pending value when the throttle window ends.
 * Later arrivals leave the deadline unchanged. Each emission opens another window
 * while the source is active. Completion waits for pending delivery. Unsubscribing cancels it.
 *
 * @param milliseconds - Duration of each throttle window in milliseconds.
 * @returns A type-preserving operator that emits on the trailing edge.
 * @example
 * ```ts
 * const last$ = of('a', 'b', 'c').pipe(throttleTrailing(300)) // 'c' at 300 ms
 * ```
 */
export const throttleTrailing = throttleWith({ ...leading(false), ...trailing(true) })

/**
 * Emit the first eligible value immediately and the latest pending value at the deadline.
 * A lone value appears once. A trailing emission starts the next window while the
 * source is active. Completion waits for pending delivery. Unsubscribing cancels it.
 *
 * @param milliseconds - Duration of each throttle window in milliseconds.
 * @returns A type-preserving operator that uses both edges.
 * @example
 * ```ts
 * const edges$ = of('a', 'b', 'c').pipe(throttleLeadingAndTrailing(300)) // 'a', then 'c'
 * ```
 */
export const throttleLeadingAndTrailing = throttleWith({ ...leading(true), ...trailing(true) })

/**
 * Emit the opening count, then the new count after every action, including repeats.
 * Each subscription runs the station rule independently.
 *
 * @param opening - Count to emit before the first action.
 * @returns An operator that turns station actions into a sequence of counts.
 * @example
 * ```ts
 * const actions$ = of('enter' as const, 'reset' as const)
 * const counts$ = actions$.pipe(accumulateState(0)) // 0, 1, 0
 * ```
 */
export const accumulateState = accumulateWith(update)

/**
 * Emit the first value and skip adjacent repeats using strict equality.
 * Each subscription remembers its own last emission. Objects compare by reference.
 *
 * @returns A type-preserving operator that forwards changes.
 * @example
 * ```ts
 * const changes$ = of(1, 1, 2, 1).pipe(suppressUnchanged()) // 1, 2, 1
 * ```
 */
export const suppressUnchanged = () => <T,>(source$: Observable<T>) =>
  source$.pipe(distinctUntilChanged())

/**
 * Emit the latest value after a quiet interval. Every arrival restarts the wait.
 * Completion flushes the pending value immediately. Error or unsubscription discards it.
 *
 * @param milliseconds - Required silence in milliseconds after the latest arrival.
 * @returns A type-preserving debounce operator with a separate timer per subscription.
 * @example
 * ```ts
 * const settled$ = of('B', 'Bern').pipe(waitForSilence(300)) // 'Bern' on completion
 * ```
 */
export const waitForSilence = (milliseconds: number) => <T,>(source$: Observable<T>) =>
  source$.pipe(debounceTime(milliseconds))

/**
 * Build the stream of results for a single search term.
 * @typeParam R - One result from the lookup.
 */
export type Lookup<R> = (term: string) => Observable<R>

/**
 * Bind a lookup so each incoming term replaces the previous result stream.
 * The operator unsubscribes from the old lookup before starting the next.
 * Input completion waits for the active lookup. Unsubscribing closes both inputs.
 *
 * @typeParam R - Value emitted by a lookup.
 * @param lookup - Create the result stream for a term.
 * @returns A zero-argument factory producing an operator that follows the latest term.
 * @example
 * ```ts
 * const searchLatest = latestWith(term => of(term.length))
 * const lengths$ = of('Bern', 'Basel').pipe(searchLatest()) // 4, 5
 * ```
 */
export const latestWith = <R,>(lookup: Lookup<R>) =>
  (): OperatorFunction<string, R> => switchMap(lookup)

// 5. Compose descriptions. The caller supplies inputs and owns subscriptions.
/**
 * Share a running count and skip adjacent repeats. A late reader sees the current count.
 * When the final reader leaves an active source, the next group starts fresh.
 * Completion retains the last reading.
 *
 * @param actions$ - Station arrivals, departures and resets.
 * @param initialModel - Opening count, defaulting to zero.
 * @returns One shared stream of station counts.
 * @example
 * ```ts
 * const count$ = stationState(of('enter' as const, 'leave' as const), 4) // 4, 5, 4
 * ```
 */
export function stationState(actions$: Observable<Action>, initialModel: Model = 0) {
  const state$ = actions$.pipe(
    accumulateState(initialModel),
    suppressUnchanged(),
    replayWhileObserved(1)
  )
  return state$
}

/**
 * Keep up to ten messages even while nobody reads the activated history.
 * The first session-close value completes the feed. Silent completion of that
 * control source leaves it running. The final buffer survives completion.
 *
 * @typeParam T - Message type.
 * @param messages$ - Messages to retain.
 * @param sessionClosed$ - Control stream that emits to end collection.
 * @returns A shared stream of recent and live messages.
 * @example
 * ```ts
 * const history$ = sessionHistory(interval(1000), timer(60_000))
 * ```
 */
export function sessionHistory<T>(messages$: Observable<T>, sessionClosed$: Observable<unknown>) {
  const history$ = messages$.pipe(
    takeUntil(sessionClosed$),
    replayKeepConnected(10)
  )
  return history$
}

/**
 * Search after 300 ms of silence and share the latest result with new readers.
 * Only a distinct accepted term replaces the current lookup. Typing alone
 * does not cancel it. Input completion flushes a pending term and waits for
 * the final lookup. The last reader leaving early cancels pending work.
 *
 * @typeParam R - Value emitted by a station lookup.
 * @param lookup - Start a result stream for an accepted search term.
 * @returns An operator from search terms to shared lookup results.
 * @example
 * ```ts
 * const lookup = (term: string) => of(term.toUpperCase())
 * const results$ = of('B', 'Bern').pipe(stationSearch(lookup)) // 'BERN'
 * ```
 */
export const stationSearch = <R,>(lookup: Lookup<R>) => {
  /** Create an operator that follows only the most recently accepted lookup. */
  const searchLatest = latestWith(lookup)
  return (searchTerms$: Observable<string>) => {
    const searchResults$ = searchTerms$.pipe(
      waitForSilence(300),
      suppressUnchanged(),
      searchLatest(),
      replayWhileObserved(1)
    )
    return searchResults$
  }
}
