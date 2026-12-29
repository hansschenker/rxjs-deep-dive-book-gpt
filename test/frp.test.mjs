import test from 'node:test'
import assert from 'node:assert/strict'
import { NEVER, distinctUntilChanged, map, startWith, withLatestFrom } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { bikeCount, canRide, createBoard, latestCount, totalBalance, updateBikes } from '../dist/frp.js'

const run = scenario =>
  new TestScheduler((actual, expected) => assert.deepEqual(actual, expected)).run(scenario)
const actions = { b: 'borrow', r: 'return' }
const answer = { n: false, y: true }

test('8 · The Scala worksheet total follows both current balances', () => run(({
  hot, expectObservable
}) => {
  const a$ = hot('-a-b-----|', { a: 0, b: 20 })
  const b$ = hot('--a--c-d-|', { a: 0, c: 30, d: 20 })
  expectObservable(totalBalance(a$, b$)).toBe('--ab-c-d-|', { a: 0, b: 20, c: 50, d: 40 })
}))

test('8 · Borrow and return stay within all four possible station counts', () => {
  for (const bikes of [0, 1, 2, 3]) {
    assert.equal(updateBikes(bikes, 'borrow'), bikes ? bikes - 1 : 0)
    assert.equal(updateBikes(bikes, 'return'), bikes === 3 ? 3 : bikes + 1)
  }
  assert.equal(canRide(2, 3), false)
  assert.equal(canRide(2, 2), true)
})

test('8 · The opening count is visible before the first action', () => run(({
  hot, expectObservable
}) => {
  const events$ = hot('--b-r-r-r-b-|', actions)
  expectObservable(bikeCount(events$)).toBe('a-c-a-d-d-a-|', { a: 2, c: 1, d: 3 })
}))

test('8 · A group change alone can change the answer. Sampling on bike events misses it', () => run(({
  hot, expectObservable
}) => {
  const group$ = hot('---t---', { t: 2 })
  const sampled$ = bikeCount(NEVER).pipe(
    withLatestFrom(group$.pipe(startWith(3))),
    map(([bikes, riders]) => canRide(bikes, riders)),
    distinctUntilChanged()
  )
  expectObservable(createBoard(NEVER, group$), '------!').toBe('n--y', answer)
  expectObservable(sampled$, '------!').toBe('n', answer)
}))

test('8 · Two views share input connections. Only the phone sees the return at 30 ms', () => run(({
  hot, expectObservable, expectSubscriptions
}) => {
  const input$ = hot('20ms b 9ms r 9ms r', actions)
  const group$ = hot('10ms t', { t: 2 })
  const board$ = createBoard(input$, group$)
  expectObservable(board$, '^ 24ms !').toBe('n 9ms y 9ms n', answer)
  expectObservable(board$, '15ms ^ 34ms !').toBe('15ms y 4ms n 9ms y', answer)
  expectSubscriptions(input$.subscriptions).toBe('^ 49ms !')
  expectSubscriptions(group$.subscriptions).toBe('^ 49ms !')
}))

test('8 · Reopening after the last reader leaves starts a fresh simulation', () => run(({
  hot, expectObservable, expectSubscriptions
}) => {
  const input$ = hot('--r---b-----', actions)
  const board$ = createBoard(input$, NEVER)
  expectObservable(board$, '^---!').toBe('n-y', answer)
  expectObservable(board$, '--------^--!').toBe('--------n', answer)
  expectSubscriptions(input$.subscriptions).toBe(['^---!', '--------^--!'])
}))

test('8 · Quiet output still remembers the third bike', () => run(({
  hot, expectObservable
}) => {
  const input$ = hot('---r-b-b-|', actions)
  const group$ = hot('-t------|', { t: 2 })
  expectObservable(createBoard(input$, group$)).toBe('ny-----n-|', answer)
}))

test('8 · The backup begins only when the primary fails', () => run(({
  cold, hot, expectObservable, expectSubscriptions
}) => {
  const primary$ = cold('10ms #')
  const backup$ = cold('20ms (n|)', { n: 2 })
  const result$ = latestCount(hot('a 39ms |', { a: 'Bern' }), () => primary$, () => backup$)
  expectObservable(result$).toBe('30ms b 9ms |', { b: { station: 'Bern', bikes: 2 } })
  expectSubscriptions(primary$.subscriptions).toBe('^ 9ms !')
  expectSubscriptions(backup$.subscriptions).toBe('10ms ^ 19ms !')
}))

test('8 · A new selection releases the previous backup and uses the new primary', () => run(({
  cold, hot, expectObservable, expectSubscriptions
}) => {
  const selected$ = hot('a 14ms b 24ms |', { a: 'Bern', b: 'Basel' })
  const bern$ = cold('10ms #')
  const basel$ = cold('5ms (n|)', { n: 3 })
  const spare$ = cold('20ms (n|)', { n: 2 })
  const result$ = latestCount(selected$, s => s === 'Bern' ? bern$ : basel$, () => spare$)
  expectObservable(result$).toBe('20ms b 19ms |', { b: { station: 'Basel', bikes: 3 } })
  expectSubscriptions(bern$.subscriptions).toBe('^ 9ms !')
  expectSubscriptions(spare$.subscriptions).toBe('10ms ^ 4ms !')
  expectSubscriptions(basel$.subscriptions).toBe('15ms ^ 4ms !')
}))

test('8 · A second failure reaches the reader and ends this workflow', () => run(({
  cold, hot, expectObservable, expectSubscriptions
}) => {
  const selected$ = hot('a------b', { a: 'Bern', b: 'Basel' })
  const result$ = latestCount(selected$, () => cold('--#'), () => cold('--#', {}, 'backup failed'))
  expectObservable(result$).toBe('----#', {}, 'backup failed')
  expectSubscriptions(selected$.subscriptions).toBe('^---!')
}))
