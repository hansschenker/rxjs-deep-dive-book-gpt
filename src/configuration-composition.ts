import { shareReplay, type Observable, type ShareReplayConfig } from 'rxjs'

/**
 * Choose how many recent values a late subscriber can receive.
 * This only builds a setting. The buffer is created when the shared stream connects.
 *
 * @param bufferSize - Maximum number of values to retain. Use a positive integer.
 * @returns A record containing the `bufferSize` setting.
 * @example
 * ```ts
 * const settings = { ...shareReplayBufferSize(10), ...shareReplayRefCount(false) }
 * ```
 */
export const shareReplayBufferSize = (bufferSize: number) => ({ bufferSize })

/**
 * Choose who can disconnect an active replay source when its last reader leaves.
 *
 * @param refCount - Use `true` to disconnect at zero readers or `false` to stay connected.
 * @returns A record containing the `refCount` setting.
 * @example
 * ```ts
 * const settings = { ...shareReplayBufferSize(1), ...shareReplayRefCount(true) }
 * ```
 */
export const shareReplayRefCount = (refCount: boolean) => ({ refCount })

/**
 * Fix the connection policy now and choose the replay capacity later.
 * Both policies connect on the first subscription, retain a completed buffer
 * and allow a fresh connection after an error.
 *
 * @param refCount - Whether the last reader leaving an active source resets the group.
 * @returns A factory taking a buffer size and producing a type-preserving replay operator.
 * @example
 * ```ts
 * const whileOpen = shareReplayWith(true)
 * const shared$ = of(1, 2, 3).pipe(whileOpen(1))
 * ```
 */
export const shareReplayWith = (refCount: boolean) => (bufferSize: number) => {
  const config = {
    ...shareReplayBufferSize(bufferSize),
    ...shareReplayRefCount(refCount)
  } satisfies ShareReplayConfig

  // Infer the element type when the source arrives.
  return <T,>(source$: Observable<T>): Observable<T> => source$.pipe(shareReplay(config))
}

/**
 * Share one connection and replay recent values to late subscribers.
 * The first reader connects. When the last reader leaves an active source,
 * disconnect and clear the buffer. Completion preserves the buffer.
 * After an error the next reader starts fresh.
 *
 * @param bufferSize - Maximum number of recent values to replay. Use a positive integer.
 * @returns An operator that shares the source and preserves its value type.
 * @example
 * ```ts
 * const state$ = interval(1000).pipe(replayWhileObserved(1))
 * ```
 */
export const replayWhileObserved = shareReplayWith(true)

/**
 * Keep collecting values through gaps between readers after the first subscription.
 * For a live source, place its stop signal upstream of replay. Completion
 * preserves the buffer. After an error the next reader starts fresh.
 *
 * @param bufferSize - Maximum number of recent values to replay. Use a positive integer.
 * @returns A type-preserving operator that keeps the connection alive at zero readers.
 * @example
 * ```ts
 * const sessionClosed$ = timer(60_000)
 * const history$ = interval(1000).pipe(takeUntil(sessionClosed$), replayKeepConnected(10))
 * ```
 */
export const replayKeepConnected = shareReplayWith(false)

export const variants = ['configured', 'chained', 'both bounded'] as const
export type Variant = typeof variants[number]

/**
 * Select one of the replay arrangements for the two-reader experiment.
 * Subscribe both readers to the same result to share the selected connection.
 *
 * @typeParam T - Source value type.
 * @param source$ - The upstream feed.
 * @param variant - Use a single buffer or one of the two chained configurations.
 * @returns The shared feed for a single experiment.
 * @example
 * ```ts
 * const feed$ = buildFeed(of(1, 2), 'configured')
 * ```
 */
export function buildFeed<T>(source$: Observable<T>, variant: Variant): Observable<T> {
  switch (variant) {
    case 'configured':
      return source$.pipe(replayWhileObserved(1))
    case 'chained':
      return source$.pipe(
        shareReplay(1),
        shareReplay({ refCount: true })
      )
    case 'both bounded':
      return source$.pipe(
        shareReplay(1),
        shareReplay({ bufferSize: 1, refCount: true })
      )
  }
}
