import test from 'node:test'
import assert from 'node:assert/strict'
import { map } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { createStationFinder, workflows } from '../dist/flattening.js'

const clock = () => new TestScheduler(assert.deepEqual)
const queries = { a: 'Ber', b: 'Bern' }
const stations = ['Bern', 'Bern Wankdorf']

// Expected replies and subscription intervals are independent of the demo clock.
const predictions = [
  {
    name: 'mergeMap', replies: '150ms b 149ms (a|)',
    a: '^ 299ms !', b: '100ms ^ 49ms !'
  },
  {
    name: 'switchMap', replies: '150ms (b|)',
    a: '^ 99ms !', b: '100ms ^ 49ms !'
  },
  {
    name: 'concatMap', replies: '300ms a 49ms (b|)',
    a: '^ 299ms !', b: '300ms ^ 49ms !'
  },
  {
    name: 'exhaustMap', replies: '300ms (a|)',
    a: '^ 299ms !', b: []
  }
]

for (const prediction of predictions) {
  test('4 · ' + prediction.name + ' · replies, completion and both Branch lifetimes', () => {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const requests$ = cold('a 99ms b|', queries)
      const a = cold('300ms (a|)', queries)
      const b = cold('50ms (b|)', queries)
      const lookup = query => query === 'Ber' ? a : b
      const result$ = workflows[prediction.name](requests$, lookup)

      expectObservable(result$).toBe(prediction.replies, queries)
      expectSubscriptions(requests$.subscriptions).toBe('^ 100ms !')
      expectSubscriptions(a.subscriptions).toBe(prediction.a)
      expectSubscriptions(b.subscriptions).toBe(prediction.b)
    })
  })
}

test('4 · Closing the queue at 120 ms cancels A and leaves B unstarted', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const requests$ = cold('a 99ms b|', queries)
    const a = cold('300ms (a|)', queries)
    const b = cold('50ms (b|)', queries)
    const result$ = workflows.concatMap(requests$, query => query === 'Ber' ? a : b)
    expectObservable(result$, '120ms !').toBe('')
    expectSubscriptions(a.subscriptions).toBe('^ 119ms !')
    expectSubscriptions(b.subscriptions).toBe([])
  })
})

function finder(cold) {
  const requests$ = cold('a 99ms b|', queries)
  const a = cold('300ms (x|)', { x: ['Berlin', 'Bern'] })
  const b = cold('50ms (x|)', { x: stations })
  const search = query => query === 'Ber' ? a : b
  return { ...createStationFinder(requests$, search), requests$, a, b }
}

test('4 · Constructing the finder starts no work', () => {
  clock().run(({ cold, expectSubscriptions }) => {
    const { requests$, a, b } = finder(cold)
    for (const source of [requests$, a, b]) expectSubscriptions(source.subscriptions).toBe([])
  })
})

// Idle and loading A both arrive at 0 ms. Loading B arrives at 100 ms.
for (const keepBadge of [true, false]) {
  const title = keepBadge ? 'A surviving badge keeps B alive' : 'The final view cancels B at 120 ms'
  test('4 · ' + title, () => {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const { list$, count$, requests$, a, b } = finder(cold)
      expectObservable(list$, '120ms !').toBe('(ee) 96ms e', { e: [] })
      expectObservable(count$, keepBadge ? undefined : '120ms !').toBe(
        keepBadge ? '(zz) 96ms z 49ms (n|)' : '(zz) 96ms z', { z: 0, n: 2 }
      )
      expectSubscriptions(requests$.subscriptions).toBe('^ 100ms !')
      expectSubscriptions(a.subscriptions).toBe('^ 99ms !')
      expectSubscriptions(b.subscriptions).toBe(keepBadge ? '100ms ^ 49ms !' : '100ms ^ 19ms !')
    })
  })
}

test('4 · A late view replays the current query without starting another lookup', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const { list$, model$, b } = finder(cold)
    expectObservable(list$).toBe('(ee) 96ms e 49ms (s|)', { e: [], s: stations })
    const labels$ = model$.pipe(map(model => model.query + ' ' + model.phase))
    expectObservable(labels$, '125ms ^').toBe('125ms l 24ms (r|)', {
      l: 'Bern loading', r: 'Bern ready'
    })
    expectSubscriptions(b.subscriptions).toBe('100ms ^ 49ms !')
  })
})

test('4 · A new query clears old results and a failed lookup leaves later requests usable', () => {
  const scheduler = clock()
  const seen = []
  scheduler.run(({ cold }) => {
    const requests$ = cold('a 99ms b 99ms c|', { ...queries, c: 'Zürich' })
    const replies = {
      Ber: cold('10ms (x|)', { x: ['Berlin'] }),
      Bern: cold('10ms #'),
      Zürich: cold('10ms (x|)', { x: ['Zürich HB'] })
    }
    const { model$ } = createStationFinder(requests$, query => replies[query])
    model$.subscribe(({ phase, query, stations }) => seen.push([scheduler.now(), phase, query, stations]))
  })
  assert.deepEqual(seen, [
    [0, 'idle', '', []],
    [0, 'loading', 'Ber', []],
    [10, 'ready', 'Ber', ['Berlin']],
    [100, 'loading', 'Bern', []],
    [110, 'failed', 'Bern', []],
    [200, 'loading', 'Zürich', []],
    [210, 'ready', 'Zürich', ['Zürich HB']]
  ])
})

for (const [name, workflow] of Object.entries(workflows)) {
  test('4 · ' + name + ' · without overlap both requests start on arrival', () => {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const requests$ = cold('a 399ms b|', queries)
      const a = cold('300ms (a|)', queries)
      const b = cold('50ms (b|)', queries)
      const result$ = workflow(requests$, query => query === 'Ber' ? a : b)

      expectObservable(result$).toBe('300ms a 149ms (b|)', queries)
      expectSubscriptions(a.subscriptions).toBe('^ 299ms !')
      expectSubscriptions(b.subscriptions).toBe('400ms ^ 49ms !')
    })
  })
}
