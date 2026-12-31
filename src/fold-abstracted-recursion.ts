import {
  distinctUntilChanged, reduce, scan, shareReplay, startWith, type Observable
} from 'rxjs'

export const add = (km: number, lap: number) => km + lap

// Each reader connects independently when subscribed.
export const totals = (laps$: Observable<number>) => ({
  display$: laps$.pipe(scan(add, 0)),
  receipt$: laps$.pipe(reduce(add, 0)),
  withStart$: laps$.pipe(scan(add, 0), startWith(0))
})

export type Action =
  | { readonly type: 'lap', readonly km: number }
  | { readonly type: 'reset' }

export const update = (km: number, action: Action) =>
  action.type === 'reset' ? 0 : add(km, action.km)

// One accumulator per active group. A late reader sees the latest distance.
export const distance = (actions$: Observable<Action>) => actions$.pipe(
  scan(update, 0),
  startWith(0),
  distinctUntilChanged(),
  shareReplay({ bufferSize: 1, refCount: true })
)
