import assert from 'node:assert/strict'
import test from 'node:test'
import { from, lastValueFrom, map, of, pipe, toArray } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import {
  addOne, double, finalFunction, finalValue, runningFunction, runningValue
} from '../dist/fold-composition.js'

const collect = source$ => lastValueFrom(source$.pipe(toArray()))

// Digits in the expected marbles are output values. Each dash takes 1 ms.
// Each row gives the source, its lifetime, then both scans and both reductions.
const cases = [
  ['+1 then ×2', '-a-b-|', '^----!', '-4-8-|', '-4-7-|', '-----(8|)', '-----(7|)'],
  ['×2 then +1', '-b-a-|', '^----!', '-6-7-|', '-6-8-|', '-----(7|)', '-----(8|)'],
  ['no rules',   '-----|', '^----!', '-----|', '-----|', '-----(3|)', '-----(3|)'],

  ['+1 then ×2, failure', '-a-b#', '^---!', '-4-8#', '-4-7#', '----#', '----#'],
  ['×2 then +1, failure', '-b-a#', '^---!', '-6-7#', '-6-8#', '----#', '----#'],
  ['no rules, failure',   '----#', '^---!', '----#', '----#', '----#', '----#'],

  ['cancel after +1', '-a-b-|', '^-!', '-4', '-4', '--', '--'],
  ['cancel after ×2', '-b-a-|', '^-!', '-6', '-6', '--', '--'],
  ['cancel silently', '-----|', '^-!', '--', '--', '--', '--']
]

for (const [name, events, lifetime, ...expected] of cases) {
  test(name, () => {
    const clock = new TestScheduler((actual, wanted) => assert.deepEqual(actual, wanted))
    clock.run(({ cold, expectObservable, expectSubscriptions }) => {
      const rules$ = cold(events, { a: addOne, b: double }, 'failure')
      const values = { 3: 3, 4: 4, 6: 6, 7: 7, 8: 8 }
      const cancel = lifetime === '^-!' ? lifetime : undefined
      const outputs = [
        runningValue(rules$, 3),
        runningFunction(rules$).pipe(map(f => f(3))),
        finalValue(rules$, 3),
        finalFunction(rules$).pipe(map(f => f(3)))
      ]
      outputs.forEach((output$, index) =>
        expectObservable(output$, cancel).toBe(expected[index], values, 'failure'))
      expectSubscriptions(rules$.subscriptions).toBe(outputs.map(() => lifetime))
    })
  })
}

test('A built function waits for an input and can run more than once', async () => {
  const calls = []
  const record = rule => x => {
    calls.push(x)
    return rule(x)
  }
  const f = await lastValueFrom(finalFunction(of(record(addOne), record(double))))
  assert.deepEqual(calls, [])
  assert.equal(f(3), 7)
  assert.equal(f(10), 21)
  assert.deepEqual(calls, [3, 6, 10, 20])
})

test('Static pipe and two map stages apply functions left to right', async () => {
  const xs$ = of(3, 10)
  assert.deepEqual(await collect(xs$.pipe(map(addOne), map(double))), [8, 22])
  assert.deepEqual(await collect(xs$.pipe(map(pipe(addOne, double)))), [8, 22])
  assert.deepEqual(await collect(xs$.pipe(map(pipe(double, addOne)))), [7, 21])
})

test('Every prefix and final answer agree with two independent list calculations', async () => {
  const alphabet = [addOne, double, x => x - 3]
  let level = [[]]
  let count = 0
  for (let size = 0; size <= 5; size++) {
    for (const rules of level) {
      const rules$ = from(rules)
      const functions = await collect(runningFunction(rules$))
      const final = await lastValueFrom(finalFunction(rules$))
      for (const seed of [-2, -1, 0, 1, 3]) {
        const forward = []
        let n = seed
        for (const rule of rules) {
          n = rule(n)
          forward.push(n)
        }
        const right = list => list.reduceRight((value, rule) => rule(value), seed)
        const prefixes = rules.map((_, i) => right(rules.slice(0, i + 1)))
        assert.deepEqual(await collect(runningValue(rules$, seed)), forward)
        assert.equal(await lastValueFrom(finalValue(rules$, seed)), n)
        assert.deepEqual(functions.map(f => f(seed)), prefixes)
        assert.equal(final(seed), right(rules))
        count++
      }
    }
    level = level.flatMap(xs => alphabet.map(f => [...xs, f]))
  }
  assert.equal(count, 364 * 5)
})
