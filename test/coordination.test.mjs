import test from 'node:test'
import assert from 'node:assert/strict'
import { tap } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { coordinate, loadInBatches } from '../dist/coordination.js'

// Record when work starts, independently of when the result reaches the reader.
// An output row containing only the time means normal completion.
function trace(workflow, { stop, fail } = {}) {
  const clock = new TestScheduler(assert.deepEqual)
  const started = []
  const cancelled = []
  const output = []
  clock.run(({ cold }) => {
    const request = (id, ms) =>
      cold(`${ms}ms ${id === fail ? '#' : '(x|)'}`, { x: id }, id).pipe(
        tap({
          subscribe: () => started.push([clock.now(), id]),
          unsubscribe: () => cancelled.push([clock.now(), id])
        })
      )
    const connection = workflow(request).subscribe({
      next: value => output.push([clock.now(), value]),
      complete: () => output.push([clock.now()]),
      error: id => output.push([clock.now(), 'error', id])
    })
    if (stop !== undefined) clock.schedule(() => connection.unsubscribe(), stop)
  })
  return { started, cancelled, output }
}

const three = combine => request =>
  combine([request('A', 300), request('B', 100), request('C', 200)])

const together = [[0, 'A'], [0, 'B'], [0, 'C']]

test('1 · forkJoin waits for all three and preserves input order', () => {
  assert.deepEqual(trace(three(coordinate.forkJoin)), {
    started: together, cancelled: [], output: [[300, ['A', 'B', 'C']], [300]]
  })
})

test('1 · race keeps B and closes A and C as soon as B replies', () => {
  assert.deepEqual(trace(three(coordinate.race)), {
    started: together, cancelled: [[100, 'A'], [100, 'C']], output: [[100, 'B'], [100]]
  })
})

test('1 · mergeAll delivers each reply as it arrives', () => {
  assert.deepEqual(trace(three(coordinate.mergeAll)), {
    started: together, cancelled: [], output: [[100, 'B'], [200, 'C'], [300, 'A'], [300]]
  })
})

test('1 · concatAll starts each request after the previous one completes', () => {
  assert.deepEqual(trace(three(coordinate.concatAll)), {
    started: [[0, 'A'], [300, 'B'], [400, 'C']], cancelled: [],
    output: [[300, 'A'], [400, 'B'], [600, 'C'], [600]]
  })
})

test('1 · A can reply at 300 ms but keep its Branch open until 350 ms', () => {
  const clock = new TestScheduler(assert.deepEqual)
  clock.run(({ cold, expectObservable, expectSubscriptions }) => {
    const a = cold('300ms a 49ms |')
    const b = cold('100ms (b|)')
    const c = cold('200ms (c|)')
    expectObservable(coordinate.forkJoin([a, b, c])).toBe('350ms (x|)', {
      x: ['a', 'b', 'c']
    })
    expectObservable(coordinate.concatAll([a, b, c])).toBe('300ms a 149ms b 199ms (c|)')
    expectSubscriptions(b.subscriptions).toBe(['^ 99ms !', '350ms ^ 99ms !'])
  })
})

test('1 · A winning Branch can send further values and a join keeps its last one', () => {
  const clock = new TestScheduler(assert.deepEqual)
  clock.run(({ cold, expectObservable }) => {
    const sources = [cold('---a|'), cold('-b--c|')]
    expectObservable(coordinate.race(sources)).toBe('-b--c|')
    expectObservable(coordinate.forkJoin(sources)).toBe('-----(x|)', { x: ['a', 'c'] })
  })
})

const seven = request => {
  const delays = [300, 100, 200, 120, 150, 80, 40]
  return loadInBatches([1, 2, 3, 4, 5, 6, 7], id => request(id, delays[id - 1]))
}

const firstFive = [[0, 1], [0, 2], [0, 3], [0, 4], [0, 5]]

test('1 · The last two requests wait for all five, even when four are done', () => {
  assert.deepEqual(trace(seven), {
    started: [...firstFive, [300, 6], [300, 7]], cancelled: [],
    output: [[300, [1, 2, 3, 4, 5]], [380, [6, 7]], [380]]
  })
})

test('1 · Leaving cancels outstanding requests and prevents the next batch', () => {
  assert.deepEqual(trace(seven, { stop: 250 }), {
    started: firstFive, cancelled: [[250, 1]], output: []
  })
})

test('1 · A failed lookup closes the batch immediately and stops the queue', () => {
  assert.deepEqual(trace(seven, { fail: 3 }), {
    started: firstFive, cancelled: [[200, 1]], output: [[200, 'error', 3]]
  })
})

test('1 · An empty list completes without a request or a batch', () => {
  assert.deepEqual(trace(request => loadInBatches([], request)), {
    started: [], cancelled: [], output: [[0]]
  })
})

test('1 · In RxJS 7.8.2 an empty Branch ends the join without a batch', () => {
  const clock = new TestScheduler(assert.deepEqual)
  clock.run(({ cold, expectObservable, expectSubscriptions }) => {
    const pending = cold('----a|')
    const empty = cold('--|')
    expectObservable(coordinate.forkJoin([pending, empty])).toBe('--|')
    expectSubscriptions(pending.subscriptions).toBe('^-!')
  })
})

test('1 · Two readers own separate runs and one can leave independently', () => {
  const clock = new TestScheduler(assert.deepEqual)
  clock.run(({ cold, expectObservable, expectSubscriptions }) => {
    const request = cold('----(a|)')
    const batches = loadInBatches([1], () => request)
    expectObservable(batches, '^--!').toBe('---')
    expectObservable(batches, '-^').toBe('-----(x|)', { x: ['a'] })
    expectSubscriptions(request.subscriptions).toBe(['^--!', '-^---!'])
  })
})
