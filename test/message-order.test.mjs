// CF-30 · Run with npm run test:cf30. All times are virtual milliseconds.
import test from 'node:test'
import assert from 'node:assert/strict'
import { EMPTY, from, of, tap } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { displayInOrder, recoverHistory } from '../dist/message-order.js'
import { direct, group, replay } from '../dist/message-order-scenario.js'

// Expected displays are specified separately from the event scheduler and the reducer.
const range = (lo, hi) => Array.from({ length: hi - lo + 1 }, (_, i) => lo + i)
const before = range(1, 40).map(n => [n, 'D' + n])
const after = range(44, 60).map(n => [n + 11, 'D' + n])
const groups = [[51, 'G1'], ...range(2, 40).map(n => [n + 70, 'G' + n])]
const ordered = [
  ...before, [51, 'G1'], [52, 'D41'], [53, 'D42'], [53, 'D43'], ...after, ...groups.slice(1)
]
const ids = (events) => events.map(([, id]) => id).sort()
const runs = ['arrival', 'ordered', 'cache', 'unhandled', 'recovery', 'exhausted']

test('Inbox · Each run sends 100 unique texts. Cem receives all 40 group texts and no direct ones', () => {
  for (const run of runs) {
    const { sent, cem } = replay(run)
    assert.equal(sent.length, 100)
    assert.deepEqual(sent.map(m => m.id).sort(), ids(ordered))
    assert.equal(new Set(sent.map(m => m.id)).size, 100)
    assert.deepEqual(sent.filter(m => m.chat === 'direct' && m.position >= 41 && m.position <= 43)
      .map(m => m.text), [
        'The 08:15 train goes via Basel.', 'The 08:30 goes straight to Zürich.', 'Take the second one.'
      ])
    assert.deepEqual(cem, { shown: groups, end: [111, 'complete'] })
  }
})

test('Inbox · First arrival passes the ID check and fails the timed conversation at update 41', () => {
  const { ayse } = replay('arrival')
  assert.deepEqual(ids(ayse.shown), ids(ordered))
  assert.deepEqual(ayse.shown.slice(0, 40), before)
  assert.deepEqual(ayse.shown.slice(40, 44), [[50, 'D43'], [51, 'G1'], [52, 'D41'], [53, 'D42']])
  assert.notDeepEqual(ayse.shown, ordered)
})

test('Inbox · Ordered inbox waits for the gap, releases D42 before D43 and ignores the replay', () => {
  const { ayse, arrivals, attempts, liveLog } = replay('ordered')
  assert.equal(arrivals.length, 101)
  assert.deepEqual(arrivals.slice(40, 45), [
    [50, 'D43'], [51, 'G1'], [52, 'D41'], [53, 'D42'], [54, 'D43']
  ])
  assert.deepEqual(ayse, { shown: ordered, end: [111, 'complete'] })
  assert.deepEqual(attempts, [49])
  assert.deepEqual(liveLog, [[0, 'open'], [45, 'close'], [49, 'open'], [111, 'close']])
})

test('Inbox · Cache supplies D42 at reconnect. The same rule releases D41–43 together at 52 ms', () => {
  const { ayse, arrivals } = replay('cache')
  assert.equal(arrivals.length, 102)
  assert.deepEqual(arrivals[40], [49, 'D42'])
  assert.deepEqual(ayse.shown, ordered.map(([ms, id]) =>
    [id === 'D42' || id === 'D43' ? 52 : ms, id]))
  assert.deepEqual(ayse.end, [111, 'complete'])
})

test('Inbox · An unhandled history error closes both inputs for Ayşe at 52 ms', () => {
  const { ayse, arrivals, liveLog, attempts } = replay('unhandled')
  assert.equal(arrivals.length, 42)
  assert.deepEqual(ayse, { shown: [...before, [51, 'G1']], end: [52, 'error'] })
  assert.deepEqual(liveLog.at(-1), [52, 'close'])
  assert.deepEqual(attempts, [49])
})

test('Inbox · Retry only history. G2 arrives during the wait and the direct backlog clears at 81 ms', () => {
  const { ayse, arrivals, attempts, issues, liveLog } = replay('recovery')
  assert.deepEqual(attempts, [49, 77])
  assert.deepEqual(issues, [[52, 'retrying']])
  assert.deepEqual(liveLog, [[0, 'open'], [45, 'close'], [49, 'open'], [111, 'close']])
  assert.equal(arrivals.length, 101)
  assert.deepEqual(ayse.shown.filter(([, id]) => id.startsWith('G')), groups)
  assert.deepEqual(ayse.shown.filter(([, id]) => id.startsWith('D')), [
    ...before, [80, 'D41'], ...range(42, 60).map(n => [81, 'D' + n])
  ])
  assert.deepEqual(ayse.end, [111, 'complete'])
})

test('Inbox · A shorter delay changes when the gap closes and preserves the order and group times', () => {
  const { ayse, attempts } = replay('recovery', 5)
  assert.deepEqual(attempts, [49, 57])
  const directTimes = ayse.shown.filter(([, id]) => id.startsWith('D'))
  assert.deepEqual(directTimes, [
    ...before, [60, 'D41'], ...range(42, 60).map(n => [Math.max(61, n + 11), 'D' + n])
  ])
  assert.deepEqual(ayse.shown.filter(([, id]) => id.startsWith('G')), groups)
})

test('Inbox · After two failures the group continues. Completion cannot certify complete history', () => {
  const { ayse, attempts, arrivals, issues } = replay('exhausted')
  assert.deepEqual(attempts, [49, 77])
  assert.deepEqual(issues, [[52, 'retrying'], [80, 'unavailable']])
  assert.equal(arrivals.length, 98)
  assert.deepEqual(ayse, { shown: [...before, ...groups], end: [111, 'complete'] })
})

test('Inbox · History opens once on reconnect at 49 ms and closes after its three readings', () => {
  const clock = new TestScheduler(assert.deepEqual)
  clock.run(({ cold, hot, expectObservable, expectSubscriptions }) => {
    const texts = { a: direct(1), b: direct(2), c: direct(3) }
    const history$ = cold('---abc|', texts)
    const links$ = hot('49ms y|', { y: { live$: EMPTY, history$ } })
    expectObservable(displayInOrder(links$)).toBe('52ms abc|', texts)
    expectSubscriptions(history$.subscriptions).toBe('49ms ^ 5ms !')
  })
})

test('Inbox · Replacing the connection keeps a pending message and closes both old inputs', () => {
  const clock = new TestScheduler(assert.deepEqual)
  clock.run(({ cold, expectObservable, expectSubscriptions }) => {
    const messages = { a: direct(1), b: direct(2), c: direct(3), d: direct(4) }
    const live$ = cold('-a-c--d', messages)
    const history$ = cold('-------b', messages)
    const replacement$ = cold('-a-b|', messages)
    const links$ = cold('x----y------|', {
      x: { live$, history$ },
      y: { live$: EMPTY, history$: replacement$ }
    })
    expectObservable(displayInOrder(links$)).toBe('-a------(bc)|', messages)
    expectSubscriptions(live$.subscriptions).toBe('^----!')
    expectSubscriptions(history$.subscriptions).toBe('^----!')
    expectSubscriptions(replacement$.subscriptions).toBe('-----^---!')
  })
})

for (const [arrivals, visible] of [
  ['a---b---c', 'a---b---c'],
  ['a---c---b', 'a-------(bc)'],
  ['b---a---c', '----(ab)c'],
  ['b---c---a', '--------(abc)'],
  ['c---a---b', '----a---(bc)'],
  ['c---b---a', '--------(abc)']
]) {
  test('Inbox · Release each message at its first safe instant for ' + arrivals, () => {
    const clock = new TestScheduler(assert.deepEqual)
    clock.run(({ cold, expectObservable }) => {
      const messages = { a: direct(1), b: direct(2), c: direct(3) }
      const live$ = cold(arrivals, messages)
      expectObservable(displayInOrder(of({ live$, history$: EMPTY })), '-------------!')
        .toBe(visible, messages)
    })
  })
}

for (const action of ['replace', 'disconnect', 'unsubscribe']) {
  test('Inbox · Cancel the scheduled retry on ' + action, () => {
    const clock = new TestScheduler(assert.deepEqual)
    clock.run(({ hot, cold, expectObservable, expectSubscriptions }) => {
      const live$ = cold('----------')
      const read$ = cold('--#')
      const history$ = recoverHistory(read$, 25, clock, () => {})
      const a = direct(1)
      const links = hot('x----y 30ms |', {
        x: { live$, history$ },
        y: action === 'replace' ? { live$: of(a), history$: EMPTY } : null
      })
      const close = action === 'unsubscribe' ? '----!' : undefined
      const expected = action === 'replace' ? '-----a 30ms |' : action === 'disconnect' ? '36ms |' : ''
      expectObservable(displayInOrder(links), close).toBe(expected, { a })
      expectSubscriptions(read$.subscriptions).toBe('^-!')
      expectSubscriptions(live$.subscriptions).toBe(action === 'unsubscribe' ? '^---!' : '^----!')
    })
  })
}

test('Inbox · Closing the reader cancels a retry that has already started', () => {
  const clock = new TestScheduler(assert.deepEqual)
  clock.run(({ cold, expectObservable, expectSubscriptions }) => {
    const read$ = cold('-----#')
    const history$ = recoverHistory(read$, 25, clock, () => {})
    expectObservable(displayInOrder(of({ live$: EMPTY, history$ })), '32ms !').toBe('')
    expectSubscriptions(read$.subscriptions).toBe(['^----!', '30ms ^-!'])
  })
})

test('Inbox · 100 rotations release each text at the first input step that completes its chat prefix', () => {
  const originals = [...range(1, 60).map(direct), ...range(1, 40).map(group)]
  for (let offset = 0; offset < originals.length; offset++) {
    const messages = [...originals.slice(offset), ...originals.slice(0, offset)]
    const input = [...messages, messages[0], messages[1]]
    // The latest first arrival among all required texts determines the release step.
    const expected = originals.map(message => {
      const required = originals.filter(m => m.chat === message.chat && m.position <= message.position)
      const step = Math.max(...required.map(m => input.indexOf(m)))
      return { step, message }
    }).sort((a, b) => a.step - b.step || a.message.position - b.message.position)
    const seen = []
    let step = -1
    const live$ = from(input).pipe(tap(() => step++))
    displayInOrder(of({ live$, history$: EMPTY })).subscribe(message => seen.push({ step, message }))
    assert.deepEqual(seen, expected)
  }
})
