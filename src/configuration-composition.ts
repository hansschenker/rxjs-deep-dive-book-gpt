import { shareReplay, type Observable, type ShareReplayConfig } from 'rxjs'

// These helpers return settings. Neither can subscribe or hold any history.
export const shareReplayBufferSize = (bufferSize: number) => ({ bufferSize })
export const shareReplayRefCount = (refCount: boolean) => ({ refCount })

// Select the connection policy once, then let the caller choose the capacity.
export const shareReplayWith = (refCount: boolean) => (bufferSize: number) => {
  const config = {
    ...shareReplayBufferSize(bufferSize),
    ...shareReplayRefCount(refCount)
  } satisfies ShareReplayConfig

  // Infer the element type when the source arrives.
  return <T,>(source$: Observable<T>): Observable<T> => source$.pipe(shareReplay(config))
}

export const replayWhileObserved = shareReplayWith(true)
export const replayKeepConnected = shareReplayWith(false)

export const variants = ['configured', 'chained', 'both bounded'] as const
export type Variant = typeof variants[number]

// Construct one result per run. Both readers must subscribe to that same result.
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
