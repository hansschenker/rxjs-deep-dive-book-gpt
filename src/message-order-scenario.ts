// One virtual clock, one shared live source, two readers, 100 original texts.
import { EMPTY, Subject, defer, filter, merge, of, tap } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import {
  displayInOrder, recoverHistory, receiveOnce,
  type Connection, type HistoryIssue, type Message
} from './message-order.js'

export type Run = 'arrival' | 'ordered' | 'cache' | 'unhandled' | 'recovery' | 'exhausted'
export type Reading = readonly [ms: number, id: string]
type Text = Message & Readonly<{ text: string }>
type Trace = { shown: Reading[], end?: [number, 'error' | 'complete'] }

const trains: Record<number, string> = {
  41: 'The 08:15 train goes via Basel.',
  42: 'The 08:30 goes straight to Zürich.',
  43: 'Take the second one.'
}
export const direct = (position: number): Text => ({
  id: 'D' + position, chat: 'direct', position, text: trains[position] ?? 'Direct ' + position
})
export const group = (position: number): Text => ({
  id: 'G' + position, chat: 'group', position, text: 'Group ' + position
})

const reader = (clock: TestScheduler) => {
  const trace: Trace = { shown: [] }
  const observer = {
    next: (message: Message) => trace.shown.push([clock.now(), message.id]),
    error: () => { trace.end = [clock.now(), 'error'] },
    complete: () => { trace.end = [clock.now(), 'complete'] }
  }
  return { trace, observer }
}

export const replay = (run: Run, waitMs = 25) => {
  const clock = new TestScheduler(() => {})
  const ayse = reader(clock)
  const cem = reader(clock)
  const sent: Text[] = []
  const arrivals: Reading[] = []
  const liveLog: [number, 'open' | 'close'][] = []
  const attempts: number[] = []
  const issues: [number, HistoryIssue['status']][] = []

  clock.run(({ hot, cold }) => {
    const live$ = new Subject<Message>()
    const send = (at: number, message: Text) => clock.schedule(() => {
      sent.push(message)
      live$.next(message)
    }, at)

    for (let n = 1; n <= 40; n++) send(n, direct(n))
    send(46, direct(41))
    send(47, direct(42))
    send(50, direct(43))
    send(51, group(1))
    for (let n = 44; n <= 60; n++) send(n + 11, direct(n))
    for (let n = 2; n <= 40; n++) send(n + 70, group(n))
    clock.schedule(() => live$.complete(), 111)

    // History is on demand. An attempt starts when the reader connects.
    const request$ = defer(() => {
      attempts.push(clock.now())
      const fail = run === 'unhandled' || run === 'exhausted'
        || (run === 'recovery' && attempts.length === 1)
      return fail
        ? cold<Message>('---#', {}, new Error('History unavailable'))
        : cold<Message>('---abc|', { a: direct(41), b: direct(42), c: direct(43) })
    })
    const report = (issue: HistoryIssue) => issues.push([clock.now(), issue.status])
    const historyFor = (run: Run) => {
      if (run === 'cache') return merge(of(direct(42)), request$)
      if (run === 'recovery' || run === 'exhausted') return recoverHistory(request$, waitMs, clock, report)
      return request$
    }

    const received = (message: Message) => arrivals.push([clock.now(), message.id])
    const inbox$ = live$.pipe(tap({
      subscribe: () => liveLog.push([clock.now(), 'open']),
      next: received,
      finalize: () => liveLog.push([clock.now(), 'close'])
    }))
    const connections$ = hot<Connection | null>('a 44ms x 3ms b|', {
      a: { live$: inbox$, history$: EMPTY },
      x: null,
      b: { live$: inbox$, history$: historyFor(run).pipe(tap(received)) }
    })
    const display = run === 'arrival' ? receiveOnce : displayInOrder
    display(connections$).subscribe(ayse.observer)

    const group$ = live$.pipe(filter(message => message.chat === 'group'))
    displayInOrder(of({ live$: group$, history$: EMPTY })).subscribe(cem.observer)
  })
  return { sent, arrivals, liveLog, attempts, issues, ayse: ayse.trace, cem: cem.trace }
}
