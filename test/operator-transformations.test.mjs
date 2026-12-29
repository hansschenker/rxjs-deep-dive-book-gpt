import test from 'node:test'
import assert from 'node:assert/strict'
import {
  EMPTY, bufferCount, bufferTime, bufferToggle, delayWhen, filter, from, map,
  materialize, mergeMap, pairwise, share, tap, windowCount, windowTime, windowToggle
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import {
  peakAtClose, peakSoFar, sharePairs, shareReadings, stationDisplays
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

test('9 · A Window into Time · Moving only the 11 changes the live trace and leaves the Batch identical', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    for (const [input, live] of [
      ['10ms a 9ms b 9ms c 9ms d 9ms |', '10ms a 9ms b 9ms c 4ms |'],
      ['10ms a 14ms b 4ms c 9ms d 9ms |', '10ms a 14ms b 4ms c 4ms |']
    ]) {
      const station$ = cold(input, counts)
      const shared$ = station$.pipe(share())
      const opened = []
      shared$.pipe(windowTime(35)).subscribe(window$ => opened.push(window$))
      expectObservable(opened[0]).toBe(live, counts)
      expectObservable(shared$.pipe(bufferTime(35))).toBe(
        '35ms x 14ms (y|)', { x: [8, 11, 9], y: [10] })
      expectSubscriptions(station$.subscriptions).toBe('^ 49ms !')
    }
  })
})

for (const [rule, windows, batches, end, batchTrace] of [
  ['three readings', windowCount(3), bufferCount(3), '(c|)', '30ms x 19ms (y|)'],
  ['35 ms', windowTime(35), bufferTime(35), 'c 4ms |', '35ms x 14ms (y|)']
]) {
  test('9 · A Window into Time · A reader joining at 15 ms misses 8 with ' + rule, () => {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const station$ = cold(day, counts)
      const shared$ = station$.pipe(share())
      const opened = []
      shared$.pipe(windows).subscribe(window$ => opened.push(window$))
      assert.equal(opened.length, 1)
      const first$ = opened[0]
      expectObservable(first$).toBe('10ms a 9ms b 9ms ' + end, counts)
      expectObservable(first$, '15ms ^').toBe('20ms b 9ms ' + end, counts)
      expectObservable(first$, '15ms ^ 9ms !').toBe('20ms b', counts)
      expectObservable(shared$.pipe(batches)).toBe(batchTrace, { x: [8, 11, 9], y: [10] })
      expectSubscriptions(station$.subscriptions).toBe('^ 49ms !')
    })
  })
}

for (const [stop, live, batch, expected] of [
  [25, '10ms a 9ms b 29ms |', '25ms x 24ms |', [8, 11]],
  [35, '10ms a 9ms b 9ms c 19ms |', '35ms x 14ms |', [8, 11, 9]]
]) {
  test('9 · A Window into Time · Stop at ' + stop + ' ms closes the Window and delivers the Batch', () => {
    const time = clock()
    const lifetime = []
    time.run(({ cold, hot, expectObservable, expectSubscriptions }) => {
      const station$ = cold(day, counts)
      const shared$ = station$.pipe(share())
      const start$ = hot('5ms s')
      const stop$ = hot(stop + 'ms e')
      const windows$ = shared$.pipe(windowToggle(start$, () => stop$))
      const batches$ = shared$.pipe(bufferToggle(start$, () => stop$))
      const readings$ = windows$.pipe(mergeMap(window$ => {
        lifetime.push(['open', time.now()])
        return window$.pipe(tap({ complete: () => lifetime.push(['close', time.now()]) }))
      }))
      expectObservable(readings$).toBe(live, counts)
      expectObservable(batches$).toBe(batch, { x: expected })
      expectSubscriptions(station$.subscriptions).toBe('^ 49ms !')
    })
    assert.deepEqual(lifetime, [['open', 5], ['close', stop]])
  })
}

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

test('9 · Choose the message independently of the sampling trigger', () => {
  clock().run(({ cold, hot, expectObservable, expectSubscriptions }) => {
    const station$ = cold('10ms a 19ms b 19ms |', counts)
    const requests$ = hot('15ms r 29ms r')
    const displays = stationDisplays(station$, requests$)
    const text = { u: 'Updated', a: '8', b: '11' }

    expectObservable(displays.periodicNotice$).toBe('20ms u 19ms u 9ms |', text)
    expectObservable(displays.periodicCount$).toBe('20ms a 19ms b 9ms |', text)
    expectObservable(displays.requestedNotice$).toBe('15ms u 29ms u 4ms |', text)
    expectObservable(displays.requestedCount$).toBe('15ms a 29ms b 4ms |', text)
    expectSubscriptions(station$.subscriptions).toBe('^ 49ms !')
    expectSubscriptions(requests$.subscriptions).toBe('^ 49ms !')
  })
})

test('9 · A fixed period can give irregular output and a dynamic count can repeat', () => {
  clock().run(({ cold, expectObservable }) => {
    const station$ = cold('10ms a 39ms a 19ms |', counts)
    const displays = stationDisplays(station$, EMPTY)
    // The tick at 40 ms has no fresh reading. The second 8 is a fresh reading.
    expectObservable(displays.periodicCount$).toBe('20ms a 39ms a 9ms |', { a: '8' })
    expectObservable(displays.periodicNotice$).toBe('20ms u 39ms u 9ms |', { u: 'Updated' })
  })
})

test('9 · A request consumes the newest reading. Leaving cancels pending delivery', () => {
  clock().run(({ cold, hot, expectObservable, expectSubscriptions }) => {
    const station$ = cold(day, counts)
    const requests$ = hot('25ms r 2ms r 16ms r')
    const displays = stationDisplays(station$, requests$)
    // The request at 25 ms sees 11, the one at 28 ms has no new reading.
    expectObservable(displays.requestedCount$, '35ms !').toBe('25ms b', { b: '11' })
    expectSubscriptions(station$.subscriptions).toBe('^ 34ms !')
    expectSubscriptions(requests$.subscriptions).toBe('^ 34ms !')
  })
})
