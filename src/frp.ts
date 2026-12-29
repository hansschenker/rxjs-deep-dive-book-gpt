import {
  catchError, combineLatest, defer, distinctUntilChanged, map, scan, shareReplay,
  startWith, switchMap,
  type Observable
} from 'rxjs'

// The two inputs supply current balances, including their opening values.
export const totalBalance = (a$: Observable<number>, b$: Observable<number>) =>
  combineLatest([a$, b$]).pipe(map(([a, b]) => a + b))

// One simulated station. Group sizes are positive whole numbers.
export type BikeAction = 'borrow' | 'return'

export const updateBikes = (bikes: number, action: BikeAction) =>
  action === 'borrow' ? Math.max(0, bikes - 1) : Math.min(3, bikes + 1)

export const canRide = (bikes: number, riders: number) => bikes >= riders

export const bikeCount = (actions$: Observable<BikeAction>) =>
  actions$.pipe(scan(updateBikes, 2), startWith(2))

// Both inputs are live. Each new session starts with two bikes and three riders.
export const createBoard = (
  actions$: Observable<BikeAction>,
  groupChanges$: Observable<number>
) => {
  const bikes$ = bikeCount(actions$)
  const riders$ = groupChanges$.pipe(startWith(3))

  return combineLatest([bikes$, riders$]).pipe(
    map(([bikes, riders]) => canRide(bikes, riders)),
    distinctUntilChanged(),
    shareReplay({ bufferSize: 1, refCount: true })
  )
}

// Each read is an on-demand lookup that returns one count or fails.
// A fresh station choice releases the entire previous lookup, including its backup.
type ReadCount = (station: string) => Observable<number>

export const latestCount = (
  stations$: Observable<string>,
  primary: ReadCount,
  backup: ReadCount
) => stations$.pipe(
  switchMap(station => defer(() => primary(station)).pipe(
    catchError(() => backup(station)),
    map(bikes => ({ station, bikes }))
  ))
)
