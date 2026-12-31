import assert from 'node:assert/strict'
import test from 'node:test'
import { distinctUntilChanged, of, scan, startWith, tap } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { createModel, initial, update } from '../dist/pattern-matching.js'

const run = scenario =>
  new TestScheduler((actual, expected) => assert.deepEqual(actual, expected)).run(scenario)
const actions = { t: 'tick', s: 'toggle' }
const states = {
  p: { mode: 'paused', count: 0 },
  r: { mode: 'running', count: 0 },
  a: { mode: 'running', count: 1 },
  b: { mode: 'paused', count: 1 }
}

test('All four transitions preserve the old snapshot and a paused tick preserves identity', () => {
  const paused = Object.freeze({ mode: 'paused', count: 7 })
  const running = Object.freeze({ mode: 'running', count: 7 })
  assert.equal(update(paused, 'tick'), paused)
  assert.deepEqual(update(running, 'tick'), { mode: 'running', count: 8 })
  assert.deepEqual(update(paused, 'toggle'), running)
  assert.deepEqual(update(running, 'toggle'), paused)
})

test('A tick counts exactly when the number of previous toggles is odd', () => {
  const check = (m, toggles, count, remaining) => {
    assert.deepEqual(m, { mode: toggles % 2 ? 'running' : 'paused', count })
    if (remaining === 0) return
    check(update(m, 'tick'), toggles, count + toggles % 2, remaining - 1)
    check(update(m, 'toggle'), toggles + 1, count, remaining - 1)
  }
  check(initial, 0, 0, 8)
})

test('Two displays share one subscription. Only the first five actions reach scan', () => {
  const received = []
  run(({ hot, expectObservable, expectSubscriptions }) => {
    const input$ = hot('10ms t 9ms s 9ms t 9ms s 9ms t 19ms t', actions)
    const model$ = createModel(input$.pipe(tap(action => received.push(action))))
    expectObservable(model$, '^ 44ms !').toBe('p 19ms r 9ms a 9ms b', states)
    expectObservable(model$, '35ms ^ 24ms !').toBe('35ms a 4ms b', states)
    expectSubscriptions(input$.subscriptions).toBe('^ 59ms !')
  })
  assert.deepEqual(received, ['tick', 'toggle', 'tick', 'toggle', 'tick'])
})

test('After the last reader leaves an open source, the next reader starts paused at zero', () =>
  run(({ hot, expectObservable, expectSubscriptions }) => {
    const input$ = hot('-st--s--t-', actions)
    const model$ = createModel(input$)
    expectObservable(model$, '^--!').toBe('pra', states)
    expectObservable(model$, '------^---!').toBe('------p', states)
    expectSubscriptions(input$.subscriptions).toBe(['^--!', '------^---!'])
  }))

test('After normal completion a late reader gets the last model and completion', () =>
  run(({ hot, expectObservable, expectSubscriptions }) => {
    const input$ = hot('-st|', actions)
    const model$ = createModel(input$)
    expectObservable(model$).toBe('pra|', states)
    expectObservable(model$, '-----^').toBe('-----(a|)', states)
    expectSubscriptions(input$.subscriptions).toBe('^--!')
  }))

test('An input failure reaches the display as an error', () =>
  run(({ hot, expectObservable }) => {
    const input$ = hot('-s-#', actions, 'clock failed')
    expectObservable(createModel(input$)).toBe('pr-#', states, 'clock failed')
  }))

test('Copying an unchanged model produces an extra delivery under reference equality', () => {
  const copies = []
  const copyOnEveryAction = (m, a) => ({ ...update(m, a) })
  of('tick').pipe(
    scan(copyOnEveryAction, initial),
    startWith(initial),
    distinctUntilChanged()
  ).subscribe(m => copies.push(m))
  assert.deepEqual(copies, [states.p, states.p])
  assert.notEqual(copies[0], copies[1])
})
