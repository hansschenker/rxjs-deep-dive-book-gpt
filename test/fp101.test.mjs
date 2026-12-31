import assert from 'node:assert/strict'
import test from 'node:test'
import { TestScheduler } from 'rxjs/testing'
import { at, member, memberByReduction, sorted } from '../dist/fp101.js'

const run = scenario =>
  new TestScheduler((actual, expected) => assert.deepEqual(actual, expected)).run(scenario)
const values = { a: 3, b: 2, c: 4, d: 1, e: 5 }

// Each row lists the expected output and the source subscription for one question.
const check = (title, events, rows, cancel) => test(title, () =>
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const input$ = cold(events, values, 'failure')
    const answers = { t: true, f: false, c: 4, n: null, s: [1, 2, 3, 4, 5], e: [] }
    const queries = {
      hit: member(input$, 2),
      fold: memberByReduction(input$, 2),
      miss: member(input$, 9),
      index: at(input$, 2),
      sort: sorted(input$)
    }
    const subscriptions = []
    for (const [name, query$] of Object.entries(queries)) {
      const [output, lifetime] = rows[name]
      expectObservable(query$, cancel).toBe(output, answers, 'failure')
      subscriptions.push(lifetime)
    }
    expectSubscriptions(input$.subscriptions).toBe(subscriptions)
  }))

check('Two searches for 2 agree on the value and disagree on the time', '-a-b-c-d-e-|', {
  hit:   ['---(t|)',         '^--!'],
  fold:  ['-----------(t|)', '^----------!'],
  miss:  ['-----------(f|)', '^----------!'],
  index: ['-----(c|)',       '^----!'],
  sort:  ['-----------(s|)', '^----------!']
})

check('A failure at 6 ms reaches only the three pending queries', '-a-b-c#', {
  hit:   ['---(t|)',   '^--!'],
  fold:  ['------#',   '^-----!'],
  miss:  ['------#',   '^-----!'],
  index: ['-----(c|)', '^----!'],
  sort:  ['------#',   '^-----!']
})

check('Cancellation at 6 ms closes the pending queries silently', '-a-b-c-d-e-|', {
  hit:   ['---(t|)',   '^--!'],
  fold:  ['------',    '^-----!'],
  miss:  ['------',    '^-----!'],
  index: ['-----(c|)', '^----!'],
  sort:  ['------',    '^-----!']
}, '^-----!')

check('Empty completion supplies absence, the missing index and the empty list', '---|', {
  hit:   ['---(f|)', '^--!'],
  fold:  ['---(f|)', '^--!'],
  miss:  ['---(f|)', '^--!'],
  index: ['---(n|)', '^--!'],
  sort:  ['---(e|)', '^--!']
})

check('Failure before the first match reaches every query', '-a#', {
  hit:   ['--#', '^-!'],
  fold:  ['--#', '^-!'],
  miss:  ['--#', '^-!'],
  index: ['--#', '^-!'],
  sort:  ['--#', '^-!']
})

test('An open source can answer a search while a reduction waits until cancellation', () =>
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const input$ = cold('-a-b', values)
    expectObservable(member(input$, 2)).toBe('---(t|)', { t: true })
    expectObservable(memberByReduction(input$, 2), '^---------!').toBe('----------')
    expectSubscriptions(input$.subscriptions).toBe(['^--!', '^---------!'])
  }))

test('Sorting preserves duplicates and orders numbers numerically', () =>
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const input$ = cold('-aba|', { a: 10, b: 2 })
    expectObservable(sorted(input$)).toBe('----(s|)', { s: [2, 10, 10] })
    expectSubscriptions(input$.subscriptions).toBe('^---!')
  }))
