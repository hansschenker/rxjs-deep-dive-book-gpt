import test from 'node:test'
import assert from 'node:assert/strict'
import { EMPTY, EmptyError, defer, from, last, of, reduce, scan, startWith, take } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { minimumAtClose, minimumSoFar } from '../dist/minimum-segment.js'

const clock = () => new TestScheduler(assert.deepEqual)

// Independent specification for small inputs. Sum every contiguous slice afresh.
function minimumOfAllSegments(xs) {
  let minimum = 0
  for (let start = 0; start < xs.length; start++) {
    for (let end = start + 1; end <= xs.length; end++) {
      const sum = xs.slice(start, end).reduce((a, b) => a + b, 0)
      minimum = Math.min(minimum, sum)
    }
  }
  return minimum
}

function* sequences(remaining, prefix = []) {
  yield prefix
  if (remaining === 0) return
  for (const change of [-2, -1, 0, 1, 2]) {
    yield* sequences(remaining - 1, [...prefix, change])
  }
}

test('5 · Both observations agree with enumeration on all 3,906 short lists', () => {
  let count = 0
  for (const xs of sequences(5)) {
    const expected = Array.from({ length: xs.length + 1 }, (_, n) =>
      minimumOfAllSegments(xs.slice(0, n)))
    const live = []
    const closing = []
    const fromDisplay = []
    minimumSoFar(from(xs)).subscribe(x => live.push(x))
    minimumAtClose(from(xs)).subscribe(x => closing.push(x))
    minimumSoFar(from(xs)).pipe(last()).subscribe(x => fromDisplay.push(x))
    assert.deepEqual(live, expected, JSON.stringify(xs))
    assert.deepEqual(closing, [expected.at(-1)], JSON.stringify(xs))
    assert.deepEqual(fromDisplay, closing, JSON.stringify(xs))
    count++
  }
  assert.equal(count, 3906)
})

test('5 · The dispatcher sees each change and the accountant waits for closing', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const changes$ = cold('--a-b-c-d-e-|', { a: 3, b: -4, c: 2, d: -5, e: 6 })
    const values = { z: 0, x: -4, y: -7 }
    expectObservable(minimumSoFar(changes$)).toBe('z-z-x-x-y-y-|', values)
    expectObservable(minimumAtClose(changes$)).toBe('------------(y|)', values)
    expectSubscriptions(changes$.subscriptions).toBe(['^-----------!', '^-----------!'])
  })
})

test('5 · Closing a connection early leaves the other calculation running', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const changes$ = cold('--a-b-c-d-e-', { a: 3, b: -4, c: 2, d: -5, e: 6 })
    expectObservable(minimumAtClose(changes$), '-------!').toBe('-------')
    expectObservable(minimumSoFar(changes$), '---------!').toBe('z-z-x-x-y', { z: 0, x: -4, y: -7 })
    expectSubscriptions(changes$.subscriptions).toBe(['^------!', '^--------!'])
  })
})

test('5 · An error reaches both observers without a closing result', () => {
  clock().run(({ cold, expectObservable }) => {
    const changes$ = cold('--a-#', { a: -4 })
    expectObservable(minimumSoFar(changes$)).toBe('z-a-#', { z: 0, a: -4 })
    expectObservable(minimumAtClose(changes$)).toBe('----#')
  })
})

test('5 · Taking just the opening display never starts the source', () => {
  let starts = 0
  const changes$ = defer(() => {
    starts++
    return of(-4)
  })
  const seen = []
  minimumSoFar(changes$).pipe(take(1)).subscribe(value => seen.push(value))
  assert.deepEqual(seen, [0])
  assert.equal(starts, 0)
})

test('5 · An empty day separates scan followed by last from seeded reduction', () => {
  const add = (sum, change) => sum + change
  const seed = 8
  const events = []
  const observer = {
    next: value => events.push(value),
    error: error => events.push(error instanceof EmptyError ? 'EmptyError' : error),
    complete: () => events.push('complete')
  }
  EMPTY.pipe(reduce(add, seed)).subscribe(observer)
  EMPTY.pipe(scan(add, seed), last()).subscribe(observer)
  EMPTY.pipe(scan(add, seed), startWith(seed), last()).subscribe(observer)
  assert.deepEqual(events, [8, 'complete', 'EmptyError', 8, 'complete'])
})

test('5 · Reading the final display preserves closing time, errors and disconnection', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const cases = [
      ['--a-b-|', undefined, '------(b|)', '^-----!'],
      ['------|', undefined, '------(z|)', '^-----!'],
      ['--a-b-#', undefined, '------#', '^-----!'],
      ['--a-b--', '-----!', '-----', '^----!']
    ]
    const values = { a: 3, b: -4, z: 0 }
    for (const [events, stop, expected, lifetime] of cases) {
      const changes$ = cold(events, values)
      expectObservable(minimumAtClose(changes$), stop).toBe(expected, values)
      expectObservable(minimumSoFar(changes$).pipe(last()), stop).toBe(expected, values)
      expectSubscriptions(changes$.subscriptions).toBe([lifetime, lifetime])
    }
  })
})
