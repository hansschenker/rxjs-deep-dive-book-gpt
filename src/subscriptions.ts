import { Observable, Subscription, share, take, tap } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

// One virtual feed per upstream connection. Both displays join at 0 ms.
export const traceReaders = (mode: 'private' | 'shared') => {
  const clock = new TestScheduler(() => {})
  const deliveries: string[] = []
  const connections: string[] = []
  clock.run(({ cold }) => {
    const feed$ = cold<string>('10ms a 9ms b', { a: 'Q1', b: 'Q2' }).pipe(
      tap({
        subscribe: () => connections.push(clock.now() + ' open'),
        finalize: () => connections.push(clock.now() + ' close')
      })
    )
    const reports$ = mode === 'shared' ? feed$.pipe(share()) : feed$
    const connect = (name: string) => reports$.subscribe({
      next: report => deliveries.push(clock.now() + ' ' + name + ' ' + report),
      complete: () => deliveries.push(clock.now() + ' ' + name + ' complete')
    })
    const map = connect('map')
    const list = connect('list')
    clock.schedule(() => map.unsubscribe(), 15)
    clock.schedule(() => list.unsubscribe(), 25)
  })
  return { deliveries, connections }
}

// Replay the lecture with distinct, open handles and non-throwing teardowns.
// The snapshots record only the teardowns caused by the step just taken.
export type Policy = 'composite' | 'multiple assignment' | 'serial'

export const traceOwnership = (policy: Policy) => {
  const owner = new Subscription()
  const log: string[] = []
  const child = (name: string) => new Subscription(() => log.push(name))
  const a = child('A')
  const b = child('B')
  owner.add(a)

  if (policy === 'multiple assignment') owner.remove(a)
  if (policy === 'serial') a.unsubscribe()
  owner.add(b)
  const onB = log.splice(0)

  owner.unsubscribe()
  const onClose = log.splice(0)
  const aStillOpen = !a.closed
  owner.unsubscribe()
  const onRepeat = log.splice(0)
  owner.add(child('C'))
  const onLateAdd = log.splice(0)

  // A detached child still needs someone to release it.
  if (aStillOpen) a.unsubscribe()
  return { onB, onClose, aStillOpen, onRepeat, onLateAdd }
}

// The first value can close the source connection before setup returns.
export const traceCleanup = () => {
  const events: string[] = []
  const report$ = new Observable<string>(reader => {
    reader.next('Q1')
    events.push('source closed = ' + reader.closed)
    return () => events.push('release')
  })
  report$.pipe(take(1)).subscribe({
    next: value => events.push(value),
    complete: () => events.push('complete')
  })
  events.push('subscribe returned')
  return events
}
