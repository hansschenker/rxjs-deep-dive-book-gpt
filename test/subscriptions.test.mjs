import test from 'node:test'
import assert from 'node:assert/strict'
import { AsyncSubject, Subscription, defer, mergeMap, switchMap } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { traceCleanup, traceOwnership, traceReaders } from '../dist/subscriptions.js'

const deliveries = ['10 map Q1', '10 list Q1', '20 list Q2']

test('Private feeds · each display releases its own upstream connection', () => {
  assert.deepEqual(traceReaders('private'), {
    deliveries, connections: ['0 open', '0 open', '15 close', '25 close']
  })
})

test('Default share · same reports, one upstream connection until the last reader leaves', () => {
  assert.deepEqual(traceReaders('shared'), {
    deliveries, connections: ['0 open', '25 close']
  })
})

test('One child attached to two parents closes with the first parent', () => {
  const view = new Subscription()
  const session = new Subscription()
  const releases = []
  const child = new Subscription(() => releases.push('alarm'))
  view.add(child)
  session.add(child)
  view.unsubscribe()
  assert.equal(child.closed, true)
  assert.equal(session.closed, false)
  assert.deepEqual(releases, ['alarm'])
  session.unsubscribe()
  assert.deepEqual(releases, ['alarm'])
})

// A local stand-in for the Scala adapter. Each call starts a request and
// returns a description that reads the last collection from that call.
test('One factory call with two readers differs from two calls and from defer', () => {
  const requests = []
  const request = () => {
    const reply = new AsyncSubject()
    requests.push(reply)
    return reply.pipe(mergeMap(collection => collection))
  }
  const quakes$ = request()
  assert.equal(requests.length, 1)
  const map = []
  const list = []
  const first = quakes$.subscribe(x => map.push(x))
  first.unsubscribe()
  requests[0].next(['Q1', 'Q2'])
  requests[0].complete()
  quakes$.subscribe(x => list.push(x))
  assert.deepEqual(map, [])
  assert.deepEqual(list, ['Q1', 'Q2'])
  assert.equal(requests.length, 1)
  request()
  assert.equal(requests.length, 2)
  const private$ = defer(request)
  assert.equal(requests.length, 2)
  private$.subscribe().unsubscribe()
  private$.subscribe().unsubscribe()
  assert.equal(requests.length, 4)
  for (const reply of requests.slice(1)) reply.complete()
})

for (const [policy, onB, onClose, aStillOpen] of [
  ['composite', [], ['A', 'B'], false],
  ['multiple assignment', [], ['B'], true],
  ['serial', ['A'], ['B'], false]
]) {
  test(policy + ' · replace, close twice and attach C after closure', () => {
    assert.deepEqual(traceOwnership(policy), {
      onB, onClose, aStillOpen, onRepeat: [], onLateAdd: ['C']
    })
  })
}

test('switchMap · B replaces A at 10 ms and outlives source completion at 12 ms', () => {
  new TestScheduler(assert.deepEqual).run(({ cold, expectObservable, expectSubscriptions }) => {
    const regions$ = cold('A 9ms B 1ms |')
    const a$ = cold('20ms (a|)')
    const b$ = cold('20ms (b|)')
    const reports$ = regions$.pipe(switchMap(region => region === 'A' ? a$ : b$))
    expectObservable(reports$).toBe('30ms (b|)')
    expectSubscriptions(regions$.subscriptions).toBe('^ 11ms !')
    expectSubscriptions(a$.subscriptions).toBe('^ 9ms !')
    expectSubscriptions(b$.subscriptions).toBe('10ms ^ 19ms !')
  })
})

test('switchMap · explicitly closing the result at 12 ms also closes B at 12 ms', () => {
  new TestScheduler(assert.deepEqual).run(({ cold, expectObservable, expectSubscriptions }) => {
    const regions$ = cold('A 9ms B')
    const branch$ = cold('20ms (x|)')
    const reports$ = regions$.pipe(switchMap(() => branch$))
    expectObservable(reports$, '12ms !').toBe('')
    expectSubscriptions(regions$.subscriptions).toBe('^ 11ms !')
    expectSubscriptions(branch$.subscriptions).toBe(['^ 9ms !', '10ms ^ 1ms !'])
  })
})

test('take(1) · synchronous teardown runs before subscribe returns', () => {
  assert.deepEqual(traceCleanup(), [
    'Q1', 'complete', 'source closed = true', 'release', 'subscribe returned'
  ])
})
