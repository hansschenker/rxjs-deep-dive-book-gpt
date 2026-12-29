import {
  TimeoutError, catchError, combineLatest, defer, distinctUntilChanged, map,
  mergeMap, of, scan, shareReplay, startWith, switchMap, throwError,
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

// Select only timeouts, just as a Scala partial function can match one exception.
const onTimeout = (replace: () => Observable<number>) => (error: unknown) => {
  if (error instanceof TimeoutError) return replace()
  throw error
}

// Four independent descriptions named after the Scala operations they illustrate.
// A success example computes availability. A recovery example restores a count.
export const countAlternatives = (
  reported$: Observable<number>,
  readReservations: () => Observable<number>,
  cachedCount: number,
  readBackup: () => Observable<number>
) => {
  const available = (bikes: number, reserved: number) => Math.max(0, bikes - reserved)
  return {
    map: reported$.pipe(map(bikes => available(bikes, 1))),
    flatMap: reported$.pipe(mergeMap(bikes =>
      readReservations().pipe(map(reserved => available(bikes, reserved)))
    )),
    recover: reported$.pipe(catchError(onTimeout(() => of(cachedCount)))),
    recoverWith: reported$.pipe(catchError(onTimeout(readBackup)))
  }
}

// For one-result lookups only. Remember the first error without restarting the primary.
export const fallbackTo = <T>(primary$: Observable<T>, readBackup: () => Observable<T>) =>
  primary$.pipe(
    catchError(first => defer(readBackup).pipe(
      catchError(() => throwError(() => first))
    ))
  )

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
