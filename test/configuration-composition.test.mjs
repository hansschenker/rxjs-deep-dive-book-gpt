import { deepStrictEqual, equal } from 'node:assert/strict'
import { test } from 'node:test'
import { shareReplay, tap } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import {
  buildFeed, replayKeepConnected, replayWhileObserved,
  shareReplayBufferSize, shareReplayRefCount, variants
} from '../dist/configuration-composition.js'

test('the two independent settings form one config in either order', () => {
  const size = shareReplayBufferSize(1)
  const lifetime = shareReplayRefCount(true)
  deepStrictEqual({ ...size, ...lifetime }, { bufferSize: 1, refCount: true })
  deepStrictEqual({ ...size, ...lifetime }, { ...lifetime, ...size })
  deepStrictEqual({ ...lifetime, ...shareReplayRefCount(false) }, { refCount: false })
})

// Record each event explicitly. Two synchronous replay notifications at 4 ms
// must leave room for the very next notification at 5 ms.
function trace(operator) {
  const clock = new TestScheduler(deepStrictEqual)
  const result = { A: [], B: [], upstream: [], connections: [] }
  clock.run(({ cold, flush }) => {
    const source = cold('-a-b-c-d-|')
    const log = name => ({
      next: value => result[name].push([clock.now(), value]),
      complete: () => result[name].push([clock.now(), 'complete'])
    })
    const feed = operator(source.pipe(tap(log('upstream'))))
    equal(source.subscriptions.length, 0)
    const first = feed.subscribe(log('A'))
    clock.schedule(() => {
      const second = feed.subscribe(log('B'))
      clock.schedule(() => second.unsubscribe(), 2)
    }, 4)
    clock.schedule(() => first.unsubscribe(), 6)
    flush()
    result.connections = source.subscriptions.map(s => [s.subscribedFrame, s.unsubscribedFrame])
  })
  return result
}

const A = [[1, 'a'], [3, 'b'], [5, 'c']]
const recent = [[4, 'b'], [5, 'c']]
const history = [[4, 'a'], [4, 'b'], [5, 'c']]
const throughCompletion = [...A, [7, 'd'], [9, 'complete']]
const observe = variant => trace(source => buildFeed(source, variant))

test('one configured operator replays only b and disconnects at 6 ms', () => {
  const actual = observe('configured')
  deepStrictEqual(actual, { A, B: recent, upstream: A, connections: [[0, 6]] })
  deepStrictEqual(actual, trace(shareReplay({ bufferSize: 1, refCount: true })))
})

test('two operators replay a and b, and the first layer receives d after both readers leave', () => {
  deepStrictEqual(observe('chained'), {
    A, B: history, upstream: throughCompletion, connections: [[0, 9]]
  })
})

test('bounding the second buffer hides the value difference but preserves the longer connection', () => {
  const single = observe('configured')
  const bounded = observe('both bounded')
  deepStrictEqual(bounded.A, single.A)
  deepStrictEqual(bounded.B, single.B)
  deepStrictEqual(bounded.connections, [[0, 9]])
  deepStrictEqual(bounded.upstream, throughCompletion)
})

test('lifetime and buffer size can be fixed independently', () => {
  for (const [factory, end] of [[replayWhileObserved, 6], [replayKeepConnected, 9]]) {
    for (const [size, values] of [[1, recent], [2, history]]) {
      const actual = trace(factory(size))
      deepStrictEqual(actual.B, values)
      deepStrictEqual(actual.connections, [[0, end]])
    }
  }
})

test('after a gap the configured feed restarts while both chains can still replay d', () => {
  for (const variant of variants) {
    new TestScheduler(deepStrictEqual).run(({ cold, expectObservable, expectSubscriptions }) => {
      const source = cold('-a-b-c-d-|')
      const feed = buildFeed(source, variant)
      expectObservable(feed, '^-----!').toBe('-a-b-c')
      if (variant === 'configured') {
        expectObservable(feed, '--------^').toBe('---------a-b-c-d-|')
        expectSubscriptions(source.subscriptions).toBe(['^-----!', '--------^--------!'])
      } else {
        expectObservable(feed, '--------^').toBe('--------d|')
        expectSubscriptions(source.subscriptions).toBe('^--------!')
      }
    })
  }
})

test('successful completion retains the final value even with refCount true', () => {
  new TestScheduler(deepStrictEqual).run(({ cold, expectObservable, expectSubscriptions }) => {
    const source = cold('-a-b-|')
    const feed = source.pipe(replayWhileObserved(1))
    expectObservable(feed).toBe('-a-b-|')
    expectObservable(feed, '-------^').toBe('-------(b|)')
    expectSubscriptions(source.subscriptions).toBe('^----!')
  })
})

test('an error resets the shared state for the next subscriber', () => {
  new TestScheduler(deepStrictEqual).run(({ cold, expectObservable, expectSubscriptions }) => {
    const source = cold('-a-#')
    const feed = source.pipe(replayWhileObserved(1))
    expectObservable(feed).toBe('-a-#')
    expectObservable(feed, '-----^').toBe('------a-#')
    expectSubscriptions(source.subscriptions).toBe(['^--!', '-----^--!'])
  })
})
