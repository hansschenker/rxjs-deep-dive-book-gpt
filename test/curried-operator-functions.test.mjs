import { deepStrictEqual, equal, throws } from 'node:assert/strict'
import { test } from 'node:test'
import { defer, of, scan as rxScan } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { firstTwo, scan, stagedScan, sum, totalsFrom } from '../dist/curried-operator-functions.js'

const collectSync = stream => {
  const values = []
  stream.subscribe(value => values.push(value))
  return values
}

test('partially applying the rule neither connects nor shares a running balance', () => {
  let connections = 0
  const source$ = defer(() => {
    connections += 1
    return of(1, 2, 3)
  })
  const bank$ = source$.pipe(totalsFrom(10))
  const cash$ = source$.pipe(totalsFrom(0))
  equal(connections, 0)
  deepStrictEqual(collectSync(bank$), [11, 13, 16])
  deepStrictEqual(collectSync(cash$), [1, 3, 6])
  deepStrictEqual(collectSync(bank$), [11, 13, 16])
  equal(connections, 3)
})

test('the first update distinguishes no seed from a seed of zero', () => {
  const inputs$ = of(1, 2, 3)
  const calls = []
  const add = (state, value, index) => {
    calls.push(index)
    return state + value
  }
  deepStrictEqual(collectSync(inputs$.pipe(scan(add))), [1, 3, 6])
  deepStrictEqual(calls, [1, 2])
  calls.length = 0
  deepStrictEqual(collectSync(inputs$.pipe(scan(add, 0))), [1, 3, 6])
  deepStrictEqual(calls, [0, 1, 2])
})

test('one explicit undefined also counts as a supplied seed', () => {
  const add = (state = 10, value) => state + value
  const inputs$ = of(1, 2)
  for (const op of [rxScan(add), scan(add), stagedScan.at(1)(add)]) {
    deepStrictEqual(collectSync(op(inputs$)), [1, 3])
  }
  for (const op of [rxScan(add, undefined), scan(add, undefined), stagedScan(add)(undefined)]) {
    deepStrictEqual(collectSync(op(inputs$)), [11, 13])
  }
  throws(() => stagedScan.at(0), RangeError)
})

test('both configurations preserve native prefixes even for a noncommutative update', () => {
  const subtract = (state, value) => state - value
  const check = values => {
    const source$ = of(...values)
    for (const update of [sum, subtract]) {
      const expected = collectSync(source$.pipe(rxScan(update, 10)))
      deepStrictEqual(collectSync(source$.pipe(scan(update, 10))), expected)
      deepStrictEqual(collectSync(source$.pipe(stagedScan.at(2)(update)(10))), expected)
      const noSeed = collectSync(source$.pipe(rxScan(update)))
      deepStrictEqual(collectSync(source$.pipe(scan(update))), noSeed)
      deepStrictEqual(collectSync(source$.pipe(stagedScan.at(1)(update))), noSeed)
    }
    if (values.length < 4) for (const n of [-1, 0, 2]) check([...values, n])
  }
  check([])
})

test('failure and early departure keep the same notifications and source lifetimes', () => {
  for (const operator of [rxScan(sum, 10), scan(sum, 10), totalsFrom(10)]) {
    new TestScheduler(deepStrictEqual).run(({ cold, expectObservable, expectSubscriptions }) => {
      const source$ = cold('-a-b-#', { a: 1, b: 2 }, 'offline')
      const output$ = source$.pipe(operator)
      expectObservable(output$).toBe('-x-y-#', { x: 11, y: 13 }, 'offline')
      expectObservable(output$, '^--!').toBe('-x-', { x: 11 })
      expectSubscriptions(source$.subscriptions).toBe(['^----!', '^--!'])
    })
  }
})

for (const style of ['one call', 'strict']) {
  test(style + ' · share then take gives each reader a fresh count', () => {
    new TestScheduler(deepStrictEqual).run(({ cold, expectObservable, expectSubscriptions }) => {
      const source$ = cold('-a-b-c-|')
      const output$ = firstTwo(source$, style, 'per reader')
      expectObservable(output$).toBe('-a-(b|)')
      expectObservable(output$, '--^').toBe('---b-(c|)')
      expectSubscriptions(source$.subscriptions).toBe('^----!')
    })
  })

  test(style + ' · take then share gives the connection one count', () => {
    new TestScheduler(deepStrictEqual).run(({ cold, expectObservable, expectSubscriptions }) => {
      const source$ = cold('-a-b-c-|')
      const output$ = firstTwo(source$, style, 'per connection')
      expectObservable(output$).toBe('-a-(b|)')
      expectObservable(output$, '--^').toBe('---(b|)')
      expectSubscriptions(source$.subscriptions).toBe('^--!')
    })
  })

  test(style + ' · if B leaves at 4 ms the last departure cancels upstream', () => {
    new TestScheduler(deepStrictEqual).run(({ cold, expectObservable, expectSubscriptions }) => {
      const source$ = cold('-a-b-c-|')
      const output$ = firstTwo(source$, style, 'per reader')
      expectObservable(output$).toBe('-a-(b|)')
      expectObservable(output$, '--^-!').toBe('---b')
      expectSubscriptions(source$.subscriptions).toBe('^---!')
    })
  })
}
