import { concatMap, defer, repeat, share, type Observable } from 'rxjs'

// Each read supplies one ticket and completes. Each print completes when the
// printer is ready again. Three tickets are available for this experiment.
type ReadOne<T> = () => Observable<T>
type Print<T, R> = (ticket: T) => Observable<R>

export const queueTickets = <T, R>(readOne: ReadOne<T>, print: Print<T, R>) =>
  defer(readOne).pipe(
    repeat(3),
    concatMap(print)
  )

export const paceReads = <T, R>(readOne: ReadOne<T>, print: Print<T, R>) =>
  defer(readOne).pipe(
    concatMap(print),
    repeat(3)
  )

// The displays connect before the first ticket arrives.
// Move the sharing boundary and count how many times the printer starts.
export const shareTickets = <T, R>(tickets$: Observable<T>, print: Print<T, R>) =>
  tickets$.pipe(
    share(),
    concatMap(print)
  )

export const shareReceipts = <T, R>(tickets$: Observable<T>, print: Print<T, R>) =>
  tickets$.pipe(
    concatMap(print),
    share()
  )
