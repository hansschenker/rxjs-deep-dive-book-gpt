import test from 'node:test'
import assert from 'node:assert/strict'
import { shareReplay, tap } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { byKind, byStation, rememberLabels, together } from '../dist/saved-stations.js'

const clock = () => new TestScheduler(assert.deepEqual)
const commands = {
  a: { kind: 'save', station: 'Bern', label: 'Work' },
  b: { kind: 'save', station: 'Bern', label: 'Office' },
  c: { kind: 'remove', station: 'Bern' },
  d: { kind: 'save', station: 'Basel', label: 'Gym' }
}
const ids = new Map(Object.entries(commands).map(([id, command]) => [command, id]))
const initial = Object.freeze({ Bern: 'Home' })
const states = {
  w: { Bern: 'Work' },
  o: { Bern: 'Office' },
  x: {},
  g: { Basel: 'Gym' },
  p: { Bern: 'Work', Basel: 'Gym' },
  q: { Bern: 'Office', Basel: 'Gym' }
}

for (const [name, run, starts, history] of [
  ['Separate saves and removals restore Bern', byKind,
    [[0, 'a'], [20, 'c'], [100, 'b'], [200, 'd']], '100ms w 19ms x 79ms o 99ms (q|)'],
  ['One queue makes Basel wait', together,
    [[0, 'a'], [100, 'b'], [200, 'c'], [300, 'd']], '100ms w 99ms o 99ms x 99ms (g|)'],
  ['One queue per station lets Basel proceed', byStation,
    [[0, 'a'], [30, 'd'], [100, 'b'], [200, 'c']], '100ms w 29ms p 69ms q 99ms (g|)']
]) {
  test('Saved stations · ' + name, () => {
    const time = clock()
    const actual = []
    time.run(({ cold, expectObservable, expectSubscriptions }) => {
      const inputs$ = cold('a 9ms b 9ms c 9ms d|', commands)
      const write = command => cold('100ms (r|)', { r: command }).pipe(
        tap({ subscribe: () => actual.push([time.now(), ids.get(command)]) })
      )
      const labels$ = run(inputs$, write).pipe(rememberLabels(initial))
      assert.deepEqual(actual, [])
      expectObservable(labels$).toBe(history, states)
      expectSubscriptions(inputs$.subscriptions).toBe('^ 30ms !')
    })
    assert.deepEqual(actual, starts)
  })
}

test('Saved stations · A reply can arrive before the Branch releases the queue', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const input$ = cold('ac|', commands)
    const first$ = cold('10ms a 29ms |', commands)
    const last$ = cold('10ms (c|)', commands)
    const write = command => command.kind === 'save' ? first$ : last$
    expectObservable(byStation(input$, write)).toBe('10ms a 39ms (c|)', commands)
    expectSubscriptions(last$.subscriptions).toBe('40ms ^ 9ms !')
  })
})

test('Saved stations · Disconnect closes both active writes and discards the waiting commands', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const input$ = cold('a 9ms b 9ms c 9ms d', commands)
    const work$ = cold('100ms (r|)')
    expectObservable(byStation(input$, () => work$), '50ms !').toBe('')
    expectSubscriptions(input$.subscriptions).toBe('^ 49ms !')
    expectSubscriptions(work$.subscriptions).toBe(['^ 49ms !', '30ms ^ 19ms !'])
  })
})

test('Saved stations · Without recovery, a failed Bern write closes Basel too', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const input$ = cold('a 9ms b 9ms c 9ms d', commands)
    const bern$ = cold('50ms #')
    const basel$ = cold('100ms (d|)', commands)
    const write = command => command.station === 'Bern' ? bern$ : basel$
    expectObservable(byStation(input$, write)).toBe('50ms #')
    expectSubscriptions(input$.subscriptions).toBe('^ 49ms !')
    expectSubscriptions(bern$.subscriptions).toBe('^ 49ms !')
    expectSubscriptions(basel$.subscriptions).toBe('30ms ^ 19ms !')
  })
})

test('Saved stations · Two views share one write and a late view receives the latest state', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const input$ = cold('a', commands)
    const work$ = cold('100ms (a|)', commands)
    const labels$ = byStation(input$, () => work$).pipe(
      rememberLabels(initial),
      shareReplay({ bufferSize: 1, refCount: true })
    )
    expectObservable(labels$, '^ 149ms !').toBe('100ms w', states)
    expectObservable(labels$, '120ms ^ 59ms !').toBe('120ms w', states)
    expectSubscriptions(input$.subscriptions).toBe('^ 179ms !')
    expectSubscriptions(work$.subscriptions).toBe('^ 99ms !')
  })
})
