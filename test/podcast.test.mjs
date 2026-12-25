import test from 'node:test'
import assert from 'node:assert/strict'
import { Subject, switchMap, takeUntil, tap } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { dictionarySuggest, mouseDrag } from '../dist/podcast.js'

test('1 · Mouse up ends one drag and leaving ends all listening', () => {
  const clock = new TestScheduler(assert.deepEqual)
  clock.run(({ hot, expectObservable, expectSubscriptions }) => {
    const down$ = hot('10ms d 24ms d')
    const move$ = hot('5ms A 9ms B 4ms C 9ms D 9ms E 9ms F')
    const up$ = hot('25ms u')
    expectObservable(mouseDrag(down$, move$, up$), '45ms !').toBe('15ms B 4ms C 19ms E')
    expectSubscriptions(down$.subscriptions).toBe('^ 44ms !')
    const branches = ['10ms ^ 14ms !', '35ms ^ 9ms !']
    expectSubscriptions(move$.subscriptions).toBe(branches)
    expectSubscriptions(up$.subscriptions).toBe(branches)
  })
})

test('1 · Moving takeUntil outside the Branch completes the whole workflow on release', () => {
  const clock = new TestScheduler(assert.deepEqual)
  clock.run(({ hot, expectObservable, expectSubscriptions }) => {
    const down$ = hot('10ms d 24ms d')
    const move$ = hot('5ms A 9ms B 4ms C 9ms D 9ms E 9ms F')
    const up$ = hot('25ms u')
    const firstDrag$ = down$.pipe(
      switchMap(() => move$),
      takeUntil(up$)
    )
    expectObservable(firstDrag$).toBe('15ms B 4ms C 4ms |')
    expectSubscriptions(down$.subscriptions).toBe('^ 24ms !')
    expectSubscriptions(move$.subscriptions).toBe('10ms ^ 14ms !')
  })
})

test('1 · A second press replaces the active drag without duplicating moves', () => {
  const clock = new TestScheduler(assert.deepEqual)
  clock.run(({ hot, expectObservable, expectSubscriptions }) => {
    const down$ = hot('-d--d-----|')
    const move$ = hot('--a--b--c--')
    const up$ = hot('------u----')
    expectObservable(mouseDrag(down$, move$, up$)).toBe('--a--b----|')
    expectSubscriptions(move$.subscriptions).toBe(['-^--!', '----^-!'])
    expectSubscriptions(up$.subscriptions).toBe(['-^--!', '----^-!'])
  })
})

test('1 · A mouse up source that completes silently cannot release a drag', () => {
  const clock = new TestScheduler(assert.deepEqual)
  clock.run(({ hot, expectObservable, expectSubscriptions }) => {
    const down$ = hot('-d--|')
    const move$ = hot('--a--b-|')
    const up$ = hot('---|')
    expectObservable(mouseDrag(down$, move$, up$)).toBe('--a--b-|')
    expectSubscriptions(move$.subscriptions).toBe('-^-----!')
  })
})

test('1 · Each reader owns a separate connection to the same live mouse sources', () => {
  const clock = new TestScheduler(assert.deepEqual)
  clock.run(({ hot, expectObservable, expectSubscriptions }) => {
    const down$ = hot('-d------d--|')
    const move$ = hot('--a-b----c--')
    const up$ = hot('-----u----u-')
    const drag$ = mouseDrag(down$, move$, up$)
    expectObservable(drag$, '^--!').toBe('--a')
    expectObservable(drag$, '---^').toBe('---------c-|')
    expectSubscriptions(down$.subscriptions).toBe(['^--!', '---^-------!'])
    expectSubscriptions(move$.subscriptions).toBe(['-^-!', '--------^-!'])
  })
})

const edits = [[0, 'mat'], [300, 'math']]

function trace({ matLatency = 500, inputs = edits, stop = 800 } = {}) {
  const clock = new TestScheduler(assert.deepEqual)
  const started = []
  const cancelled = []
  const output = []
  clock.run(({ cold }) => {
    const input$ = new Subject()
    const lookup = query => {
      const delay = query === 'mat' ? matLatency : 50
      return cold(`${delay}ms (x|)`, { x: query }).pipe(tap({
        subscribe: () => started.push([clock.now(), query]),
        unsubscribe: () => cancelled.push([clock.now(), query])
      }))
    }
    const connection = dictionarySuggest(input$, lookup).subscribe({
      next: value => output.push([clock.now(), value]),
      complete: () => output.push([clock.now()])
    })
    for (const [ms, text] of inputs) clock.schedule(() => input$.next(text), ms)
    clock.schedule(() => connection.unsubscribe(), stop)
  })
  return { started, cancelled, output }
}

test('1 · The new query cancels mat at 550 ms, before its reply at 750 ms', () => {
  assert.deepEqual(trace(), {
    started: [[250, 'mat'], [550, 'math']], cancelled: [[550, 'mat']], output: [[600, 'math']]
  })
})

test('1 · The earlier answer at 400 ms can arrive while math waits for silence', () => {
  assert.deepEqual(trace({ matLatency: 150 }), {
    started: [[250, 'mat'], [550, 'math']], cancelled: [],
    output: [[400, 'mat'], [600, 'math']]
  })
})

test('1 · Fast edits start one lookup after the last distinct valid query', () => {
  const inputs = [[0, 'M'], [100, ' MAT '], [200, 'mat'], [250, '  ']]
  assert.deepEqual(trace({ inputs, matLatency: 150 }), {
    started: [[350, 'mat']], cancelled: [], output: [[500, 'mat']]
  })
})

test('1 · Clearing the box is filtered out and cannot cancel an active lookup', () => {
  assert.deepEqual(trace({ inputs: [[0, 'mat'], [300, '']] }), {
    started: [[250, 'mat']], cancelled: [], output: [[750, 'mat']]
  })
})

test('1 · Leaving removes a pending timer and closes any active lookup', () => {
  assert.deepEqual(trace({ stop: 200 }), { started: [], cancelled: [], output: [] })
  assert.deepEqual(trace({ stop: 400 }), {
    started: [[250, 'mat']], cancelled: [[400, 'mat']], output: []
  })
})

test('1 · Completing the input flushes the pending query and waits for its reply', () => {
  const clock = new TestScheduler(assert.deepEqual)
  clock.run(({ hot, cold, expectObservable, expectSubscriptions }) => {
    const input$ = hot('a 99ms |', { a: 'mat' })
    const reply$ = cold('50ms (r|)', { r: 'mat' })
    expectObservable(dictionarySuggest(input$, () => reply$)).toBe('150ms (r|)', { r: 'mat' })
    expectSubscriptions(reply$.subscriptions).toBe('100ms ^ 49ms !')
  })
})
