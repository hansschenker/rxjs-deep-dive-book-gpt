import test from 'node:test'
import assert from 'node:assert/strict'
import { EMPTY, NEVER, concatMap, defer, map, of, range, toArray } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import {
  branches$, generatePairs, orderedPairs$, pairs$, policies, tracePairs
} from '../dist/dependent-generators.js'

const expected = [[1, 1], [1, 2], [1, 3], [2, 2], [2, 3], [3, 3]]
const [a, b, c, d, e, f] = expected

test('The inner range saves three candidates compared with a guard on the full square', () => {
  const square = []
  for (let x = 1; x <= 3; x++) {
    for (let y = 1; y <= 3; y++) square.push([x, y])
  }
  assert.equal(square.length, 9)
  assert.deepEqual(square.filter(([x, y]) => y >= x), expected)
  const rows = []
  branches$.pipe(concatMap(row => row.pipe(toArray()))).subscribe(row => rows.push(row))
  assert.deepEqual(rows, [[a, b, c], [d, e], [f]])
  assert.deepEqual(rows.flat(), expected)
})

test('Receiving the Branches alone starts no inner work', () => {
  const starts = []
  const descriptions = []
  range(1, 3).pipe(
    map(x => defer(() => {
      starts.push(x)
      return generatePairs(x)
    }))
  ).subscribe(branch => descriptions.push(branch))
  assert.equal(descriptions.length, 3)
  assert.deepEqual(starts, [])
  const received = []
  descriptions[1].subscribe(pair => received.push(pair))
  assert.deepEqual(starts, [2])
  assert.deepEqual(received, [d, e])
})

test('Synchronous rows finish before the next input under every policy', () => {
  new TestScheduler(assert.deepEqual).run(({ expectObservable }) => {
    const runs = Object.values(policies).map(policy => range(1, 3).pipe(policy(generatePairs)))
    for (const run of [pairs$, orderedPairs$, ...runs]) {
      expectObservable(run).toBe('(abcdef|)', { a, b, c, d, e, f })
      expectObservable(run, '5ms ^').toBe('5ms (abcdef|)', { a, b, c, d, e, f })
    }
  })
})

test('Identical row rules give four delivery histories once rows can overlap', () => {
  const cases = [
    ['concatMap',  [[10, a], [20, b], [30, c], [40, d], [50, e], [60, f]], 60],
    ['mergeMap',   [[10, a], [20, b], [25, d], [30, c], [35, e], [42, f]], 42],
    ['switchMap',  [[10, a], [25, d], [42, f]], 42],
    ['exhaustMap', [[10, a], [20, b], [30, c], [42, f]], 42]
  ]
  for (const [name, values, end] of cases) {
    const run = tracePairs(name)
    assert.deepEqual(run.received, values, name)
    assert.equal(run.completedAt, end, name)
  }
  assert.deepEqual(tracePairs('switchMap').closed, [[15, 1], [32, 2], [42, 3]])
  assert.deepEqual(tracePairs('exhaustMap').projected, [[0, 1], [32, 3]])
})

test('The two ordered forms agree on delivery but call the projection at different times', () => {
  const { projected: split, ...first } = tracePairs('mapThenConcatAll')
  const { projected: direct, ...second } = tracePairs('concatMap')
  assert.deepEqual(first, second)
  assert.deepEqual(split, [[0, 1], [15, 2], [32, 3]])
  assert.deepEqual(direct, [[0, 1], [30, 2], [50, 3]])
  assert.deepEqual(first.connected, [[0, 1], [30, 2], [50, 3]])
})

test('Closing at 18 ms discards a description in one run and an input in the other', () => {
  for (const name of ['mapThenConcatAll', 'concatMap']) {
    const run = tracePairs(name, 18)
    assert.deepEqual(run.projected, name === 'concatMap' ? [[0, 1]] : [[0, 1], [15, 2]])
    assert.deepEqual(run.connected, [[0, 1]])
    assert.deepEqual(run.closed, [[18, 1]])
    assert.deepEqual(run.received, [[10, a]])
    assert.equal(run.completedAt, undefined)
  }
})

test('An empty second row releases the queue while an open silent row holds it', () => {
  const withMiddle = middle => of(1, 2, 3).pipe(concatMap(x => x === 2 ? middle : generatePairs(x)))
  new TestScheduler(assert.deepEqual).run(({ expectObservable }) => {
    expectObservable(withMiddle(EMPTY)).toBe('(abcf|)', { a, b, c, f })
    expectObservable(withMiddle(NEVER), '50ms !').toBe('(abc)', { a, b, c })
  })
})
