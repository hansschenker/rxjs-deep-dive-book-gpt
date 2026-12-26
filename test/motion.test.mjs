import test from 'node:test'
import assert from 'node:assert/strict'
import { last, of } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { drive, follow, monitor } from '../dist/motion.js'

const clock = () => new TestScheduler(assert.deepEqual)

// Each Branch has its own elapsed clock. Its second frame misses the deadline by 30 ms.
const frames = cold => cold('400ms f 629ms g', { f: 400, g: 1030 })
const targets = cold => cold('a 449ms b|', { a: 100, b: 20 })

for (const [origin, start, next] of [['display', 40, 32], ['target', 100, 68]]) {
  test(`Motion · Switching at 450 ms from the previous ${origin} starts at ${start}`, () => {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const elapsed$ = frames(cold)
      const x$ = follow(targets(cold), elapsed$, 1000, origin)
      expectObservable(x$).toBe('z 399ms a 49ms b 399ms c 629ms (d|)', {
        z: 0, a: 40, b: start, c: next, d: 20
      })
      expectSubscriptions(elapsed$.subscriptions).toBe(['^ 449ms !', '450ms ^ 1029ms !'])
    })
  })
}

test('Motion · Closing at 425 ms cancels the clock and prevents the next Branch', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const targets$ = targets(cold)
    const elapsed$ = frames(cold)
    expectObservable(follow(targets$, elapsed$, 1000), '425ms !').toBe('z 399ms a', { z: 0, a: 40 })
    expectSubscriptions(targets$.subscriptions).toBe('^ 424ms !')
    expectSubscriptions(elapsed$.subscriptions).toBe('^ 424ms !')
  })
})

test('Motion · A second independent connection starts at zero while the first is halfway', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const elapsed$ = cold('500ms a 499ms b', { a: 500, b: 1000 })
    const x$ = follow(of(100), elapsed$, 1000)
    const positions = { z: 0, a: 50, b: 100 }
    expectObservable(x$).toBe('z 499ms a 499ms (b|)', positions)
    expectObservable(x$, '750ms ^').toBe('750ms z 499ms a 499ms (b|)', positions)
    expectSubscriptions(elapsed$.subscriptions).toBe(['^ 999ms !', '750ms ^ 999ms !'])
  })
})

const actions = { a: { at: 0, acceleration: 4 }, b: { at: 500, acceleration: 0 }, c: { at: 1000 } }
const states = {
  a: { at: 0, x: 0, v: 0, acceleration: 4 },
  b: { at: 500, x: 0.5, v: 2, acceleration: 0 },
  c: { at: 1000, x: 1.5, v: 2, acceleration: 0 }
}

test('Motion · Releasing at 500 ms preserves velocity through the next frame', () => {
  clock().run(({ cold, expectObservable }) => {
    const sequence = 'a 499ms b 499ms (c|)'
    expectObservable(drive(cold(sequence, actions))).toBe(sequence, states)
  })
})

test('Motion · Inserting frames before and after the release leaves the final state unchanged', () => {
  for (const times of [[], [250, 750], [80, 175, 415, 501, 913, 990]]) {
    const events = [...Object.values(actions), ...times.map(at => ({ at }))].sort((a, b) => a.at - b.at)
    let final
    drive(of(...events)).pipe(last()).subscribe(state => { final = state })
    assert.equal(final.at, 1000)
    assert.equal(final.acceleration, 0)
    assert.ok(Math.abs(final.x - 1.5) < 1e-12)
    assert.ok(Math.abs(final.v - 2) < 1e-12)
  }
})

test('Motion · A late view gets the current state and the last view closes the input', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const actions$ = cold('a 499ms b 499ms c', actions)
    const state$ = drive(actions$)
    expectObservable(state$, '800ms !').toBe('a 499ms b', states)
    expectObservable(state$, '750ms ^ 349ms !').toBe('750ms b 249ms c', states)
    expectSubscriptions(actions$.subscriptions).toBe('^ 1099ms !')
  })
})

test('Motion · Five icon updates and two gauge readings share one connection', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const sequence = 'A 29ms B 29ms C 29ms D 29ms E|'
    const samples$ = cold(sequence)
    const { icon$, gauge$ } = monitor(samples$, 100)
    expectObservable(icon$).toBe(sequence)
    expectObservable(gauge$).toBe('A 119ms E|')
    expectSubscriptions(samples$.subscriptions).toBe('^ 120ms !')
  })
})
