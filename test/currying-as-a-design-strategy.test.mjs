import { deepStrictEqual, throws } from 'node:assert/strict'
import { test } from 'node:test'
import { mergeMap as rxMergeMap, of, takeUntil } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { reportOperators } from '../dist/currying-as-a-design-strategy.js'

/**
 * Run one independent experiment. One frame represents one millisecond.
 * @param scenario - Inputs, subscriptions and expectations for this clock.
 * @returns The result of the virtual-time scenario.
 */
const run = scenario => new TestScheduler(deepStrictEqual).run(scenario)

test('each preset and custom limit matches native mergeMap and the predicted schedule', () => {
  run(({ cold, expectObservable }) => {
    const requests$ = of('A', 'B', 'C')
    const durations = { A: 30, B: 10, C: 5 }
    /**
     * @param name - Report to schedule once a slot opens.
     * @returns A cold stream with one result followed immediately by completion.
     */
    const load = name => cold(durations[name] + 'ms (x|)', { x: name })
    const { loadSequentially, loadTwoAtOnce, loadThreeAtOnce, mergeMapLoad } = reportOperators(load)
    for (const [n, preset, expected] of [
      [1, loadSequentially, '30ms A 9ms B 4ms (C|)'],
      [2, loadTwoAtOnce, '10ms B 4ms C 14ms (A|)'],
      [3, loadThreeAtOnce, '5ms C 4ms B 19ms (A|)']
    ]) {
      for (const operator of [preset, mergeMapLoad(n), rxMergeMap(load, n)]) {
        expectObservable(requests$.pipe(operator)).toBe(expected)
      }
    }
  })
})

test('a stop at 12 ms cancels A and C for one reader while the other finishes', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const A = cold('30ms (A|)')
    const B = cold('10ms (B|)')
    const C = cold('5ms (C|)')
    const { loadTwoAtOnce } = reportOperators(request => request)
    const reports$ = of(A, B, C).pipe(loadTwoAtOnce)
    expectObservable(reports$.pipe(takeUntil(cold('12ms s')))).toBe('10ms B-|')
    expectObservable(reports$).toBe('10ms B 4ms C 14ms (A|)')
    expectSubscriptions(A.subscriptions).toBe(['^ 11ms !', '^ 29ms !'])
    expectSubscriptions(B.subscriptions).toBe(['^ 9ms !', '^ 9ms !'])
    expectSubscriptions(C.subscriptions).toBe(['10ms ^-!', '10ms ^ 4ms !'])
  })
})

test('the fourth request starts at completion, even if a result arrived earlier', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const A = cold('-A---|')
    const B = cold('-------(B|)')
    const C = cold('--------(C|)')
    const D = cold('-(D|)')
    const { loadThreeAtOnce } = reportOperators(request => request)
    expectObservable(of(A, B, C, D).pipe(loadThreeAtOnce)).toBe('-A----DB(C|)')
    expectSubscriptions(A.subscriptions).toBe('^----!')
    expectSubscriptions(D.subscriptions).toBe('-----^!')
  })
})

test('stopping with three active loads discards the queued request before calling the loader', () => {
  run(({ cold, expectObservable, expectSubscriptions, flush }) => {
    const started = []
    const active = cold('----(x|)')
    const { loadThreeAtOnce } = reportOperators(name => {
      started.push(name)
      return active
    })
    const reports$ = of('A', 'B', 'C', 'D').pipe(loadThreeAtOnce, takeUntil(cold('--s')))
    deepStrictEqual(started, [])
    expectObservable(reports$).toBe('--|')
    expectSubscriptions(active.subscriptions).toBe(['^-!', '^-!', '^-!'])
    flush()
    deepStrictEqual(started, ['A', 'B', 'C'])
  })
})

test('a failed load tears down its siblings and leaves the waiting request untouched', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const failed = cold('--#')
    const active = cold('----a|')
    const waiting = cold('-b|')
    const { loadTwoAtOnce } = reportOperators(request => request)
    expectObservable(of(active, failed, waiting).pipe(loadTwoAtOnce)).toBe('--#')
    expectSubscriptions(active.subscriptions).toBe('^-!')
    expectSubscriptions(waiting.subscriptions).toBe([])
  })
})

test('an invalid custom limit is reported while choosing the policy', () => {
  const { mergeMapLoad } = reportOperators(id => of(id))
  for (const invalid of [0, -1, 1.5, NaN, Infinity, Number.MAX_SAFE_INTEGER + 1]) {
    throws(() => mergeMapLoad(invalid), RangeError)
  }
})
