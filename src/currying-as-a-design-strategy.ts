import { mergeMap as rxMergeMap, type Observable, type OperatorFunction } from 'rxjs'

/**
 * Capture a loader once, then choose how many requests can run together.
 * This teaching adapter covers only the loader and concurrency form of RxJS mergeMap.
 *
 * @typeParam Request - Input identifying one load.
 * @typeParam Report - Value emitted by a load.
 * @param load - Create the inner Observable when a request gets a slot.
 * @returns A function that accepts a limit and returns a pipeable operator.
 */
const mergeMap = <Request, Report>(load: (request: Request) => Observable<Report>) =>
  (maxActive: number): OperatorFunction<Request, Report> => {
    // Our application requires a finite whole-number limit. RxJS also allows Infinity.
    if (!Number.isSafeInteger(maxActive) || maxActive < 1) {
      throw new RangeError('Choose a positive safe integer for the number of active loads')
    }
    return rxMergeMap(load, maxActive)
  }

type ReportOperators<Request, Report> = {
  /**
   * Load one request at a time. Start the next only after the previous load completes.
   * @param source - Requests in arrival order.
   * @returns Reports in request order, with a separate queue for each subscription.
   * @example
   * ```ts
   * import { of } from 'rxjs'
   * import { reportOperators } from './currying-as-a-design-strategy.js'
   *
   * const { loadSequentially } = reportOperators((id: number) => of(id))
   * const reports$ = of(1, 2).pipe(loadSequentially)
   * ```
   */
  loadSequentially: OperatorFunction<Request, Report>

  /**
   * Run up to two loads at once. Each completion admits the next queued request.
   * @param source - Requests in arrival order.
   * @returns Reports as they arrive. A later request can finish first.
   * @example
   * ```ts
   * import { delay, of } from 'rxjs'
   * import { reportOperators } from './currying-as-a-design-strategy.js'
   *
   * const { loadTwoAtOnce } = reportOperators((ms: number) => of(ms).pipe(delay(ms)))
   * const reports$ = of(30, 10, 5).pipe(loadTwoAtOnce) // 10, 5, 30
   * ```
   */
  loadTwoAtOnce: OperatorFunction<Request, Report>

  /**
   * Run up to three loads at once. The fourth waits for a completion, even if a load has emitted.
   * @param source - Requests in arrival order.
   * @returns Reports as they arrive. Unsubscribing cancels active subscriptions and drops the queue.
   * @example
   * ```ts
   * import { delay, of } from 'rxjs'
   * import { reportOperators } from './currying-as-a-design-strategy.js'
   *
   * const { loadThreeAtOnce } = reportOperators((ms: number) => of(ms).pipe(delay(ms)))
   * const reports$ = of(30, 10, 5, 2).pipe(loadThreeAtOnce) // 5, 2, 10, 30
   * ```
   */
  loadThreeAtOnce: OperatorFunction<Request, Report>

  /**
   * Choose a concurrency limit for the same loader. Each subscription has its own limit.
   * @param maxActive - Positive safe integer counting simultaneous loads.
   * @returns An operator that queues excess requests and forwards results in emission order.
   * @throws A `RangeError` before subscription if the limit is invalid.
   * @example
   * ```ts
   * import { delay, of } from 'rxjs'
   * import { reportOperators } from './currying-as-a-design-strategy.js'
   *
   * const { mergeMapLoad } = reportOperators((ms: number) => of(ms).pipe(delay(ms)))
   * const reports$ = of(30, 10, 5).pipe(mergeMapLoad(3)) // 5, 10, 30
   * ```
   */
  mergeMapLoad(maxActive: number): OperatorFunction<Request, Report>
}

/**
 * Choose the loader once and expose named operators for common concurrency limits.
 * Each subscription starts fresh. A load error ends that run and unsubscribes its other loads.
 *
 * @typeParam Request - Value identifying a report to load.
 * @typeParam Report - Value emitted by a load.
 * @param load - Start a fresh Observable for one request when a slot becomes available.
 * @returns Ready-to-use operators and a factory for a custom limit.
 * @example
 * ```ts
 * import { map, of, timer } from 'rxjs'
 * import { reportOperators } from './currying-as-a-design-strategy.js'
 *
 * const load = (ms: number) => timer(ms).pipe(map(() => ms))
 * const { loadThreeAtOnce } = reportOperators(load)
 * const reports$ = of(30, 10, 5).pipe(loadThreeAtOnce) // 5, 10, 30
 * ```
 */
export const reportOperators = <Request, Report>(
  load: (request: Request) => Observable<Report>
): Readonly<ReportOperators<Request, Report>> => {
  /**
   * Keep the loader fixed and leave concurrency open.
   * @param maxActive - Maximum number of active loads per subscription.
   * @returns An operator waiting for a stream of requests.
   */
  const mergeMapLoad = mergeMap(load)

  return {
    loadSequentially: mergeMapLoad(1),
    loadTwoAtOnce: mergeMapLoad(2),
    loadThreeAtOnce: mergeMapLoad(3),
    mergeMapLoad
  }
}
