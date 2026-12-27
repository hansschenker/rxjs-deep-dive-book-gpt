import test from 'node:test'
import assert from 'node:assert/strict'
import { map, tap } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { byPosition, onEitherChange, onPrint } from '../dist/receipts.js'

const clock = () => new TestScheduler(assert.deepEqual)
const totals = cold => cold('10ms x 9ms y 19ms z', { x: 12, y: 18, z: 21 })
const onlyB = '30ms B'
const earlyA = '5ms A 24ms B'
const receipts = {
  a: ['A', 12], b: ['A', 18], c: ['B', 12], d: ['B', 18], e: ['B', 21]
}

for (const [pair, clicks, expected] of [
  [byPosition, onlyB, '30ms c'],
  [onEitherChange, onlyB, '30ms d 9ms e'],
  [onPrint, onlyB, '30ms d'],
  [byPosition, earlyA, '10ms a 19ms d'],
  [onEitherChange, earlyA, '10ms a 9ms b 9ms d 9ms e'],
  [onPrint, earlyA, '30ms d']
]) {
  const scenario = clicks === onlyB ? 'B alone' : 'A before the first total, then B'
  test('Receipts · ' + pair.name + ' with ' + scenario, () => {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const clicks$ = cold(clicks)
      const totals$ = totals(cold)
      expectObservable(pair(clicks$, totals$), '50ms !').toBe(expected, receipts)
      expectSubscriptions(clicks$.subscriptions).toBe('^ 49ms !')
      expectSubscriptions(totals$.subscriptions).toBe('^ 49ms !')
    })
  })
}

test('Receipts · Formatting before or after onPrint gives B at 30 ms for CHF 18', () => {
  const format = total => 'CHF ' + total
  for (const clicks of [onlyB, earlyA]) {
    const before = []
    const after = []
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const clicks$ = cold(clicks)
      const totals$ = totals(cold)
      const before$ = onPrint(clicks$, totals$.pipe(
        tap(n => before.push(n)),
        map(format)
      ))
      const after$ = onPrint(clicks$, totals$).pipe(
        tap(([, n]) => after.push(n)),
        map(([id, n]) => [id, format(n)])
      )
      for (const result$ of [before$, after$]) {
        expectObservable(result$, '50ms !').toBe('30ms r', { r: ['B', 'CHF 18'] })
      }
      expectSubscriptions(clicks$.subscriptions).toBe(['^ 49ms !', '^ 49ms !'])
      expectSubscriptions(totals$.subscriptions).toBe(['^ 49ms !', '^ 49ms !'])
    })
    assert.deepEqual(before, [12, 18, 21])
    assert.deepEqual(after, [18])
  }
})
