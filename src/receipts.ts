import { combineLatest, withLatestFrom, zip, type Observable } from 'rxjs'

// All three yield a pair. Which event should send it to the printer?
export const byPosition = <C, T>(
  clicks$: Observable<C>, totals$: Observable<T>
): Observable<[C, T]> => zip(clicks$, totals$)

export const onEitherChange = <C, T>(
  clicks$: Observable<C>, totals$: Observable<T>
): Observable<[C, T]> => combineLatest([clicks$, totals$])

export const onPrint = <C, T>(
  clicks$: Observable<C>, totals$: Observable<T>
): Observable<[C, T]> => clicks$.pipe(withLatestFrom(totals$))
