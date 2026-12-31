import { distinctUntilChanged, scan, shareReplay, startWith, type Observable } from 'rxjs'
import { match } from 'ts-pattern'

export type Model = Readonly<{ mode: 'paused' | 'running', count: number }>
export type Action = 'tick' | 'toggle'

export const initial: Model = { mode: 'paused', count: 0 }

export const update = (m: Model, a: Action): Model =>
  match([m.mode, a] as const)
    .returnType<Model>()
    .with(['paused', 'tick'],    () => m)
    .with(['running', 'tick'],   () => ({ ...m, count: m.count + 1 }))
    .with(['paused', 'toggle'],  () => ({ ...m, mode: 'running' }))
    .with(['running', 'toggle'], () => ({ ...m, mode: 'paused' }))
    .exhaustive()

// Call once for a pair of displays. Both must subscribe to the same result.
export const createModel = (actions$: Observable<Action>) =>
  actions$.pipe(
    scan(update, initial),
    startWith(initial),
    distinctUntilChanged(),
    shareReplay({ bufferSize: 1, refCount: true })
  )
