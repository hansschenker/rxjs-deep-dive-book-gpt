import {
  AsyncSubject, BehaviorSubject, ReplaySubject, Subject,
  connect, defer, merge, of, share, take, takeLast, type Observable
} from 'rxjs'

// Each run owns one fresh channel. The Scala exercise sends just two values,
// so a buffer of two suffices to replay its full history.
export const channels = {
  Subject: () => new Subject<number>(),
  'BehaviorSubject(2013)': () => new BehaviorSubject(2013),
  'ReplaySubject(2)': () => new ReplaySubject<number>(2),
  'ReplaySubject(1)': () => new ReplaySubject<number>(1),
  AsyncSubject: () => new AsyncSubject<number>()
}

type Notice = number | 'complete' | 'error'
type Arrival = 'before' | 'after'
type Ending = 'complete' | 'error'

export const traceChannel = (
  create: () => Subject<number>,
  arrival: Arrival = 'after',
  ending: Ending = 'complete'
) => {
  const writer = create()
  const values$ = writer.asObservable()
  const apple: Notice[] = []
  const banana: Notice[] = []
  const cranberry: Notice[] = []
  const listen = (log: Notice[]) => values$.subscribe({
    next: value => log.push(value),
    error: () => log.push('error'),
    complete: () => log.push('complete')
  })

  const a = listen(apple)
  listen(banana)
  writer.next(42)
  a.unsubscribe()
  writer.next(4711)
  if (arrival === 'before') listen(cranberry)
  const beforeEnd = { banana: [...banana], cranberry: [...cranberry] }

  if (ending === 'complete') writer.complete()
  else writer.error(new Error('Feed failed'))
  if (arrival === 'after') listen(cranberry)
  writer.next(13)
  return { apple, banana, cranberry, beforeEnd }
}

// Do the two Branches read the same run of this synchronous source?
export const traceFirstAndLast = (mode: 'share' | 'connect') => {
  let starts = 0
  const source$ = defer(() => {
    starts++
    return of(42, 4711)
  })
  const firstAndLast = (values$: Observable<number>) => merge(
    values$.pipe(take(1)),
    values$.pipe(takeLast(1))
  )
  const result$ = mode === 'connect'
    ? source$.pipe(connect(firstAndLast))
    : firstAndLast(source$.pipe(share()))
  const values: number[] = []
  result$.subscribe(value => values.push(value))
  return { starts, values }
}
