import test from 'node:test'
import assert from 'node:assert/strict'
import { of, tap } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { paceReads, queueTickets, shareReceipts, shareTickets } from '../dist/readiness.js'

const clock = () => new TestScheduler(assert.deepEqual)

for (const [run, readTimes] of [
  [queueTickets, [0, 0, 0]],
  [paceReads, [0, 1000, 2000]]
]) {
  test(`Readiness · ${run.name} has the same receipts and starts but a different read schedule`, () => {
    const time = clock()
    const reads = []
    const starts = []
    time.run(({ cold, expectObservable }) => {
      const readOne = () => {
        const ticket = 'ABC'[reads.length]
        reads.push([ticket, time.now()])
        return of(ticket)
      }
      const print = ticket => cold('1000ms (r|)', { r: ticket }).pipe(
        tap({ subscribe: () => starts.push([ticket, time.now()]) })
      )
      const receipts$ = run(readOne, print)
      assert.deepEqual(reads, [])
      expectObservable(receipts$).toBe('1000ms A 999ms B 999ms (C|)')
    })
    assert.deepEqual(reads, [['A', readTimes[0]], ['B', readTimes[1]], ['C', readTimes[2]]])
    assert.deepEqual(starts, [['A', 0], ['B', 1000], ['C', 2000]])
  })

  test(`Readiness · Close ${run.name} at 1500 ms during B, before C starts`, () => {
    const time = clock()
    const reads = []
    time.run(({ cold, expectObservable, expectSubscriptions }) => {
      const readOne = () => {
        reads.push(time.now())
        return of('ABC'[reads.length - 1])
      }
      const work$ = cold('1000ms (x|)')
      expectObservable(run(readOne, () => work$), '1500ms !').toBe('1000ms x')
      expectSubscriptions(work$.subscriptions).toBe(['^ 999ms !', '1000ms ^ 499ms !'])
    })
    assert.deepEqual(reads, readTimes.filter(t => t < 1500))
  })
}

test('Readiness · An early receipt does not authorize the next read', () => {
  const time = clock()
  const reads = []
  time.run(({ cold, expectObservable }) => {
    const readOne = () => {
      reads.push(time.now())
      return of('A')
    }
    const print = () => cold('200ms r 799ms |')
    expectObservable(paceReads(readOne, print)).toBe('200ms r 999ms r 999ms r 799ms |')
  })
  assert.deepEqual(reads, [0, 1000, 2000])
})

test('Readiness · A printer failure stops the loop before the next read', () => {
  let reads = 0
  clock().run(({ cold, expectObservable }) => {
    const receipts$ = paceReads(() => of(++reads), () => cold('50ms #'))
    expectObservable(receipts$).toBe('50ms #')
  })
  assert.equal(reads, 1)
})

for (const [run, copies] of [[shareTickets, 2], [shareReceipts, 1]]) {
  test(`Readiness · ${run.name} delivers to both displays with ${copies} print subscription(s)`, () => {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const tickets$ = cold('10ms A|')
      const work$ = cold('1000ms (r|)')
      const receipts$ = run(tickets$, () => work$)
      expectObservable(receipts$).toBe('1010ms (r|)')
      expectObservable(receipts$).toBe('1010ms (r|)')
      expectSubscriptions(tickets$.subscriptions).toBe('^ 10ms !')
      expectSubscriptions(work$.subscriptions).toBe(Array(copies).fill('10ms ^ 999ms !'))
    })
  })
}

test('Readiness · Shared printing stops only when the last display leaves', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const work$ = cold('1000ms (r|)')
    const receipts$ = shareReceipts(cold('10ms A|'), () => work$)
    expectObservable(receipts$, '100ms !').toBe('')
    expectObservable(receipts$, '500ms !').toBe('')
    expectSubscriptions(work$.subscriptions).toBe('10ms ^ 489ms !')
  })
})
