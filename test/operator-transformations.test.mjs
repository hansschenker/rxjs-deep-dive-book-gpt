import test from 'node:test'
import assert from 'node:assert/strict'
import { EMPTY, delayWhen, filter, from, map, materialize, pairwise } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import {
  peakAtClose, peakSoFar, sharePairs, shareReadings
} from '../dist/operator-transformations.js'

const clock = () => new TestScheduler(assert.deepEqual)
const day = '10ms a 9ms b 9ms c 9ms d 9ms |'
const counts = { a: 8, b: 11, c: 9, d: 10 }
const pairs = { x: [8, 11], y: [11, 9], z: [9, 10] }

test('9 · The same four readings drive five different displays', () => {
  clock().run(({ cold, expectObservable }) => {
    const readings$ = cold(day, counts)
    const enough = n => n >= 10
    expectObservable(readings$.pipe(map(enough))).toBe(
      '10ms f 9ms t 9ms f 9ms t 9ms |', { f: false, t: true })
    expectObservable(readings$.pipe(filter(enough))).toBe('20ms b 19ms d 9ms |', counts)
    expectObservable(readings$.pipe(pairwise())).toBe('20ms x 9ms y 9ms z 9ms |', pairs)
    expectObservable(peakSoFar(readings$)).toBe('10ms a 9ms b 9ms b 9ms b 9ms |', counts)
    expectObservable(peakAtClose(readings$)).toBe('50ms (b|)', counts)
  })
})

test('9 · No reading, one reading and longer runs all obey the adjacent-pair rule', () => {
  for (let n = 0; n <= 32; n++) {
    const readings = Array.from({ length: n }, (_, i) => i % 3)
    const actual = []
    from(readings).pipe(pairwise()).subscribe(pair => actual.push(pair))
    assert.equal(actual.length, Math.max(0, n - 1))
    assert.deepEqual(actual, readings.slice(1).map((value, i) => [readings[i], value]))
  }
})

test('9 · Closing the display early gives no final peak or completion record', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const readings$ = cold(day, counts)
    expectObservable(peakAtClose(readings$).pipe(materialize()), '45ms !').toBe('')
    expectSubscriptions(readings$.subscriptions).toBe('^ 44ms !')
  })
})

test('9 · A terminal notification becomes one more value before completion', () => {
  clock().run(({ cold, expectObservable }) => {
    const kinds = source$ => source$.pipe(materialize(), map(note => note.kind))
    expectObservable(kinds(cold(day, counts))).toBe('10ms N 9ms N 9ms N 9ms N 9ms (C|)')
    expectObservable(kinds(cold('10ms a 9ms #', counts))).toBe('10ms N 9ms (E|)')
  })
})

test('9 · Independent durations can reorder readings and an empty duration drops one', () => {
  clock().run(({ cold, expectObservable }) => {
    const release = n => n === 9 ? EMPTY : cold(n === 8 ? '35ms x|' : '2ms x|')
    expectObservable(cold(day, counts).pipe(delayWhen(release)))
      .toBe('22ms b 19ms d 2ms a 4ms |', counts)
  })
})

for (const [build, late] of [
  [shareReadings, '40ms z 9ms |'],
  [sharePairs, '30ms y 9ms z 9ms |']
]) {
  test('9 · ' + build.name + ' has one source connection and no replay at 25 ms', () => {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const readings$ = cold(day, counts)
      const display$ = build(readings$)
      expectObservable(display$).toBe('20ms x 9ms y 9ms z 9ms |', pairs)
      expectObservable(display$, '25ms ^').toBe(late, pairs)
      expectSubscriptions(readings$.subscriptions).toBe('^ 49ms !')
    })
  })
}

test('9 · A second display keeps the shared history alive after the first leaves', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const readings$ = cold(day, counts)
    const display$ = sharePairs(readings$)
    expectObservable(display$, '^ 26ms !').toBe('20ms x', pairs)
    expectObservable(display$, '25ms ^ 9ms !').toBe('30ms y', pairs)
    expectSubscriptions(readings$.subscriptions).toBe('^ 34ms !')
  })
})

test('9 · A gap with no displays resets the history, even on a live source', () => {
  clock().run(({ hot, expectObservable, expectSubscriptions }) => {
    const readings$ = hot(day, counts)
    const display$ = sharePairs(readings$)
    expectObservable(display$, '^ 21ms !').toBe('20ms x', pairs)
    expectObservable(display$, '25ms ^').toBe('40ms z 9ms |', pairs)
    expectSubscriptions(readings$.subscriptions).toBe(['^ 21ms !', '25ms ^ 24ms !'])
  })
})
