import test from 'node:test'
import assert from 'node:assert/strict'
import { EMPTY, Subject, filter, of, tap } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { displayInOrder, receiveOnce } from '../dist/message-order.js'

const range = (first, last) => Array.from({ length: last - first + 1 }, (_, i) => first + i)
const direct = position => ({ chat: 'direct', position, id: 'D' + position })
const group = position => ({ chat: 'group', position, id: 'G' + position })

// Expected screen updates are specified independently of the inbox algorithm.
const expectedAyse = [
  ...range(1, 40).map(n => [n, 'D' + n]),
  [51, 'G1'], [52, 'D41'], [53, 'D42'], [53, 'D43'],
  ...range(44, 60).map(n => [n + 11, 'D' + n]),
  ...range(2, 40).map(n => [n + 70, 'G' + n])
]
const expectedCem = [[51, 'G1'], ...range(2, 40).map(n => [n + 70, 'G' + n])]

function replay(workflow) {
  const clock = new TestScheduler(assert.deepEqual)
  const ayse = []
  const cem = []
  let received = 0
  clock.run(({ hot, cold, expectSubscriptions }) => {
    // A shared live feed for this fixture. The adapters select each reader's chats.
    const live$ = new Subject()
    const send = (at, message) => clock.schedule(() => live$.next(message), at)
    for (const n of range(1, 40)) send(n, direct(n))
    send(46, direct(41))
    send(47, direct(42))
    send(50, direct(43))
    send(51, group(1))
    for (const n of range(44, 60)) send(n + 11, direct(n))
    for (const n of range(2, 40)) send(n + 70, group(n))
    clock.schedule(() => live$.complete(), 111)

    const count = () => received++
    const history$ = cold('---abc|', { a: direct(41), b: direct(42), c: direct(43) })
    const inbox$ = live$.pipe(tap(count))
    const connections$ = hot('a 44ms x 3ms b|', {
      a: { live$: inbox$, history$: EMPTY },
      x: null,
      b: { live$: inbox$, history$: history$.pipe(tap(count)) }
    })
    const group$ = live$.pipe(filter(message => message.chat === 'group'))
    const record = events => message => events.push([clock.now(), message.id])
    workflow(connections$).subscribe(record(ayse))
    workflow(of({ live$: group$, history$: EMPTY })).subscribe(record(cem))
    expectSubscriptions(history$.subscriptions).toBe('49ms ^ 5ms !')
  })
  return { ayse, cem, received }
}

test('Inbox · 100 texts, one replay and two independent readers', () => {
  const { ayse, cem, received } = replay(displayInOrder)
  assert.equal(received, 101)
  assert.deepEqual(ayse, expectedAyse)
  assert.deepEqual(cem, expectedCem)
})

test('Inbox · counting or comparing IDs alone accepts the wrong workflow', () => {
  const { ayse } = replay(receiveOnce)
  const ids = events => events.map(([, id]) => id).sort()
  assert.equal(ayse.length, 100)
  assert.deepEqual(ids(ayse), ids(expectedAyse))
  assert.deepEqual(ayse.slice(40, 44), [[50, 'D43'], [51, 'G1'], [52, 'D41'], [53, 'D42']])
  assert.notDeepEqual(ayse, expectedAyse)
})

test('Inbox · replacing the connection keeps a pending message and closes both old inputs', () => {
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
  test('Inbox · release each message at its first safe instant for ' + arrivals, () => {
    const clock = new TestScheduler(assert.deepEqual)
    clock.run(({ cold, expectObservable }) => {
      const messages = { a: direct(1), b: direct(2), c: direct(3) }
      const live$ = cold(arrivals, messages)
      expectObservable(displayInOrder(of({ live$, history$: EMPTY })), '-------------!')
        .toBe(visible, messages)
    })
  })
}
