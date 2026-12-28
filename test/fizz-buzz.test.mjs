import test from 'node:test'
import assert from 'node:assert/strict'
import { map, of, range, take, tap } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import {
  append, fizzBuzz, keepSnapshots, labelNumbers, reuseArray, reuseArrayPerReader
} from '../dist/fizz-buzz.js'

const answers$ = of(3, 5, 15).pipe(labelNumbers)

// For synchronous sources only. Store the references without copying their contents.
const read = source$ => {
  const saved = []
  const lengths = []
  source$.subscribe(value => {
    saved.push(value)
    lengths.push(value.length)
  })
  return { saved, lengths }
}

test('6 · One rule handles a plain number and all three labels', () => {
  assert.deepEqual([1, 3, 5, 15].map(fizzBuzz), [1, 'Fizz', 'Buzz', 'FizzBuzz'])
  const first = Object.freeze(['Fizz'])
  assert.deepEqual(append(first, 'Buzz'), ['Fizz', 'Buzz'])
  assert.deepEqual(first, ['Fizz'])
})

test('6 · The 100 answers arrive on connection, with six multiples of fifteen', () => {
  const inputs = []
  const labels = []
  const round$ = range(1, 100).pipe(tap(n => inputs.push(n)), labelNumbers)
  assert.deepEqual(inputs, [])
  round$.subscribe(answer => labels.push(answer))
  assert.equal(inputs.length, 100)
  assert.equal(labels.length, 100)
  assert.deepEqual(labels.flatMap((answer, i) => answer === 'FizzBuzz' ? [i + 1] : []),
    [15, 30, 45, 60, 75, 90])
  assert.equal(labels.filter(x => x === 'Fizz').length, 27)
  assert.equal(labels.filter(x => x === 'Buzz').length, 14)
  assert.equal(labels.filter(x => typeof x === 'number').length, 53)
})

test('6 · One mutated seed carries the first three answers into a second execution', () => {
  const history$ = reuseArray(answers$)
  const a = read(history$)
  const b = read(history$)
  assert.deepEqual(a.lengths, [1, 2, 3])
  assert.deepEqual(b.lengths, [4, 5, 6])
  assert.equal(a.saved[0], b.saved[2])
  assert.deepEqual(a.saved[0], ['Fizz', 'Buzz', 'FizzBuzz', 'Fizz', 'Buzz', 'FizzBuzz'])
})

test('6 · A fresh seed per reader still overwrites earlier results within a run', () => {
  const history$ = reuseArrayPerReader(answers$)
  const a = read(history$)
  const b = read(history$)
  assert.deepEqual(a.lengths, [1, 2, 3])
  assert.deepEqual(b.lengths, [1, 2, 3])
  assert.notEqual(a.saved[0], b.saved[0])
  assert.equal(a.saved[0], a.saved[2])
  assert.deepEqual(a.saved[0], ['Fizz', 'Buzz', 'FizzBuzz'])
})

test('6 · Both readers keep every history they saw', () => {
  const history$ = keepSnapshots(answers$)
  const a = read(history$)
  const b = read(history$)
  const expected = [['Fizz'], ['Fizz', 'Buzz'], ['Fizz', 'Buzz', 'FizzBuzz']]
  assert.deepEqual(a.saved, expected)
  assert.deepEqual(b.saved, expected)
  assert.notEqual(a.saved[0], b.saved[0])
})

test('6 · Closing one reader after Fizz leaves the other one connected', () => {
  new TestScheduler(assert.deepEqual).run(({ cold, expectObservable, expectSubscriptions }) => {
    const numbers$ = cold('-a-b-c-|', { a: 3, b: 5, c: 15 })
    const lengths$ = keepSnapshots(numbers$.pipe(labelNumbers)).pipe(map(xs => xs.length))
    expectObservable(lengths$.pipe(take(1))).toBe('-(a|)', { a: 1 })
    expectObservable(lengths$).toBe('-a-b-c-|', { a: 1, b: 2, c: 3 })
    expectSubscriptions(numbers$.subscriptions).toBe(['^!', '^------!'])
  })
})
