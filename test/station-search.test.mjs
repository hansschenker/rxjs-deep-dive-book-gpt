import test from 'node:test'
import assert from 'node:assert/strict'
import { defer, of, Subject, tap } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import {
  afterSilence, allowOverlap, firstInWindow, firstTwoMatches, latestAfterSilence,
  latestOnEdit, lookupAfter, matchesAmongFirstTwo
} from '../dist/station-search.js'

// Keep the input schedule independent of the marble notation in the demo.
// A row with only a time is completion. Cancellation sends no terminal row.
const edits = [[0, 'B'], [40, 'Be'], [90, 'Ber'], [230, 'Bern']]
function trace(workflow, { berMs = 110, end = 500, stop } = {}) {
  const clock = new TestScheduler(assert.deepEqual)
  const output = []
  const branches = []
  const inputLifetime = []
  const reply = lookupAfter(berMs)
  const lookup = query => defer(() => {
    const branch = [query, clock.now()]
    branches.push(branch)
    return reply(query).pipe(tap({
      complete: () => branch.push(clock.now(), 'complete'),
      unsubscribe: () => branch.push(clock.now(), 'cancel')
    }))
  })

  clock.run(() => {
    const edits$ = new Subject()
    for (const [time, value] of edits) {
      if (time < end) clock.schedule(() => edits$.next(value), time)
    }
    clock.schedule(() => edits$.complete(), end)
    const input$ = edits$.pipe(tap({
      subscribe: () => inputLifetime.push(clock.now()),
      complete: () => inputLifetime.push(clock.now(), 'complete'),
      unsubscribe: () => inputLifetime.push(clock.now(), 'cancel')
    }))
    const result = workflow(input$, lookup).subscribe({
      next: value => output.push([clock.now(), value]),
      complete: () => output.push([clock.now()]),
      error: error => output.push([clock.now(), 'error', error])
    })
    if (stop !== undefined) clock.schedule(() => result.unsubscribe(), stop)
  })
  return { output, branches, inputLifetime }
}

test('1 · A slow first lookup can overwrite a faster second answer', () => {
  assert.deepEqual(trace(allowOverlap, { berMs: 240 }), {
    output: [[380, 'Bern'], [430, 'Ber'], [500]],
    branches: [['Ber', 190, 430, 'complete'], ['Bern', 330, 380, 'complete']],
    inputLifetime: [0, 500, 'complete']
  })
})

test('2 · The position of take changes what counts and when the input closes', () => {
  function collect(select) {
    const values = []
    const seen = []
    const input$ = of('B', ' Be ', 'Ber', 'Bern').pipe(tap(x => seen.push(x)))
    select(input$).subscribe({
      next: x => values.push(x),
      complete: () => values.push('complete')
    })
    return { values, seen }
  }
  assert.deepEqual(collect(firstTwoMatches), {
    values: ['Be', 'Ber', 'complete'], seen: ['B', ' Be ', 'Ber']
  })
  assert.deepEqual(collect(matchesAmongFirstTwo), {
    values: ['Be', 'complete'], seen: ['B', ' Be ']
  })
})

test('3 · A quiet interval and a leading gate choose different edits', () => {
  assert.deepEqual(trace(afterSilence).output, [[190, 'Ber'], [330, 'Bern'], [500]])
  assert.deepEqual(trace(firstInWindow).output, [[0, 'B'], [230, 'Bern'], [500]])
})

test('4 · A new edit does not reach a switch placed after debounce until the pause ends', () => {
  assert.deepEqual(trace(latestAfterSilence), {
    output: [[300, 'Ber'], [380, 'Bern'], [500]],
    branches: [['Ber', 190, 300, 'complete'], ['Bern', 330, 380, 'complete']],
    inputLifetime: [0, 500, 'complete']
  })
})

test('4 · A switch on every edit closes the old Branch before its reply', () => {
  assert.deepEqual(trace(latestOnEdit), {
    output: [[380, 'Bern'], [500]],
    branches: [['Ber', 190, 230, 'cancel'], ['Bern', 330, 380, 'complete']],
    inputLifetime: [0, 500, 'complete']
  })
})

test('4 · Equal output can conceal different cancellation times', () => {
  const delayed = trace(latestAfterSilence, { berMs: 240 })
  const immediate = trace(latestOnEdit, { berMs: 240 })
  assert.deepEqual(delayed.output, [[380, 'Bern'], [500]])
  assert.deepEqual(immediate.output, delayed.output)
  assert.deepEqual(delayed.branches[0], ['Ber', 190, 330, 'cancel'])
  assert.deepEqual(immediate.branches[0], ['Ber', 190, 230, 'cancel'])
})

test('4 · Leaving before the first pause ends prevents every lookup', () => {
  for (const policy of [latestAfterSilence, latestOnEdit]) {
    assert.deepEqual(trace(policy, { stop: 180 }), {
      output: [], branches: [], inputLifetime: [0, 180, 'cancel']
    })
  }
})

test('4 · Leaving during a request cancels the active Branch without completing', () => {
  assert.deepEqual(trace(latestOnEdit, { stop: 350 }), {
    output: [],
    branches: [['Ber', 190, 230, 'cancel'], ['Bern', 330, 350, 'cancel']],
    inputLifetime: [0, 350, 'cancel']
  })
})

test('4 · Normal completion flushes debounce but lets the active timer run its course', () => {
  assert.deepEqual(trace(latestAfterSilence, { end: 100 }), {
    output: [[210, 'Ber'], [210]],
    branches: [['Ber', 100, 210, 'complete']],
    inputLifetime: [0, 100, 'complete']
  })
  assert.deepEqual(trace(latestOnEdit, { end: 100 }), {
    output: [[300, 'Ber'], [300]],
    branches: [['Ber', 190, 300, 'complete']],
    inputLifetime: [0, 100, 'complete']
  })
})

test('4 · Repeating a query still creates a different Branch for the later occurrence', () => {
  const clock = new TestScheduler(assert.deepEqual)
  const output = []
  const started = []
  clock.run(() => {
    const input$ = new Subject()
    for (const [time, query] of [[0, 'Ber'], [150, 'Bern'], [200, 'Ber']]) {
      clock.schedule(() => input$.next(query), time)
    }
    clock.schedule(() => input$.complete(), 500)
    const lookup = query => {
      started.push([query, clock.now()])
      return lookupAfter(150)(query)
    }
    latestOnEdit(input$, lookup).subscribe(value => output.push([clock.now(), value]))
  })
  assert.deepEqual(started, [['Ber', 100], ['Ber', 300]])
  assert.deepEqual(output, [[450, 'Ber']])
})

test('4 · An unhandled lookup failure closes the connection to subsequent edits', () => {
  const clock = new TestScheduler(assert.deepEqual)
  clock.run(({ cold, expectObservable, expectSubscriptions }) => {
    const edits$ = cold('a 229ms b|')
    const lookup$ = cold('10ms #')
    expectObservable(latestOnEdit(edits$, () => lookup$)).toBe('110ms #')
    expectSubscriptions(edits$.subscriptions).toBe('^ 109ms !')
    expectSubscriptions(lookup$.subscriptions).toBe('100ms ^ 9ms !')
  })
})
