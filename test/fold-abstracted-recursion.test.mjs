import assert from 'node:assert/strict'
import test from 'node:test'
import { from, last, lastValueFrom, of, reduce, scan, startWith, takeUntil, toArray } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { add, distance, totals } from '../dist/fold-abstracted-recursion.js'

const collect = source$ => lastValueFrom(source$.pipe(toArray()))
const clock = () => new TestScheduler((actual, expected) => assert.deepEqual(actual, expected))
const laps = { a: 1, b: 2, c: 3, d: 4, e: 5 }
const km = { z: 0, a: 1, b: 3, c: 6, d: 10, e: 15 }

test('Five laps, three independent readers and no automatic initial emission', async () => {
  const { display$, receipt$, withStart$ } = totals(of(1, 2, 3, 4, 5))
  assert.deepEqual(await collect(display$), [1, 3, 6, 10, 15])
  assert.deepEqual(await collect(receipt$), [15])
  assert.deepEqual(await collect(withStart$), [0, 1, 3, 6, 10, 15])
})

// Only the last two cases use an explicit observation cutoff.
const cases = [
  // name, source, lifetime, scan, reduce, scan with initial display, unsubscribe
  ['finish',      '-a-b-c-d-e-|', '^----------!', '-a-b-c-d-e-|', '-----------(e|)', 'za-b-c-d-e-|'],
  ['no laps',     '-----------|', '^----------!', '-----------|', '-----------(z|)', 'z----------|'],
  ['error',       '-a-b-c#',      '^-----!',      '-a-b-c#',      '------#',         'za-b-c#'],
  ['unsubscribe', '-a-b-c-d-e-|', '^-----!',      '-a-b-c',       '',                'za-b-c',      '^-----!'],
  ['still open',  '-a-b-c-d-e-',  '^-----------!', '-a-b-c-d-e',   '',                'za-b-c-d-e',  '^-----------!']
]

for (const [name, events, lifetime, display, receipt, withStart, until] of cases) {
  test('Timing and subscription windows · ' + name, () => {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const laps$ = cold(events, laps, 'lost signal')
      const { display$, receipt$, withStart$ } = totals(laps$)
      expectObservable(display$, until).toBe(display, km, 'lost signal')
      expectObservable(receipt$, until).toBe(receipt, km, 'lost signal')
      expectObservable(withStart$, until).toBe(withStart, km, 'lost signal')
      expectSubscriptions(laps$.subscriptions).toBe([lifetime, lifetime, lifetime])
    })
  })
}

test('Moving takeUntil changes who receives completion at 6 ms', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const laps$ = cold('-a-b-c-d-e-|', laps)
    const stop$ = cold('------s')
    expectObservable(laps$.pipe(takeUntil(stop$), reduce(add, 0))).toBe('------(c|)', km)
    expectObservable(laps$.pipe(reduce(add, 0), takeUntil(stop$))).toBe('------|')
    expectSubscriptions(laps$.subscriptions).toBe(['^-----!', '^-----!'])
    expectSubscriptions(stop$.subscriptions).toBe(['^-----!', '^-----!'])
  })
})

test('An empty run distinguishes a seeded reduction from scan followed by last', async () => {
  const source$ = of()
  assert.deepEqual(await collect(source$.pipe(reduce(add, 0))), [0])
  await assert.rejects(collect(source$.pipe(scan(add, 0), last())), { name: 'EmptyError' })
})

test('Every prefix agrees with a left fold, including the empty prefix', async () => {
  // Subtraction also exposes an accidental reversal of the arguments or grouping.
  let level = [[]]
  let runs = 0
  for (let size = 0; size <= 5; size++) {
    for (const xs of level) {
      for (const step of [add, (s, x) => s - x]) {
        const seed = 7
        const expected = Array.from({ length: xs.length + 1 }, (_, i) =>
          xs.slice(0, i).reduce(step, seed))
        const source$ = from(xs)
        const states$ = source$.pipe(scan(step, seed), startWith(seed))
        assert.deepEqual(await collect(states$), expected)
        assert.deepEqual(await collect(source$.pipe(reduce(step, seed))), [expected.at(-1)])
        assert.deepEqual(await collect(states$.pipe(last())), [expected.at(-1)])
        runs++
      }
    }
    level = level.flatMap(xs => [-1, 0, 2].map(x => [...xs, x]))
  }
  assert.equal(runs, 728)
})

test('Two displays share one fold and a late reader receives the current distance', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const actions$ = cold('-a-b-r-r-a-|', {
      a: { type: 'lap', km: 1 }, b: { type: 'lap', km: 2 }, r: { type: 'reset' }
    })
    const state$ = distance(actions$)
    expectObservable(state$).toBe('za-b-z---a-|', km)
    expectObservable(state$, '----^').toBe('----bz---a-|', km)
    expectSubscriptions(actions$.subscriptions).toBe('^----------!')
  })
})

test('When everyone leaves before completion the next group starts again at zero', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const actions$ = cold('-a-b---', { a: { type: 'lap', km: 1 }, b: { type: 'lap', km: 2 } })
    const state$ = distance(actions$)
    expectObservable(state$, '^---!').toBe('za-b', km)
    expectObservable(state$, '------^---!').toBe('------za-b', km)
    expectSubscriptions(actions$.subscriptions).toBe(['^---!', '------^---!'])
  })
})
