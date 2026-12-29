import test from 'node:test'
import assert from 'node:assert/strict'
import { TestScheduler } from 'rxjs/testing'
import { latestAfterSilence, latestOnEdit } from '../dist/station-search.js'

const terms = { a: 'Ber', b: 'Bern' }
const edits = 'a 399ms b 399ms |' // Edits at 0 and 400. Finish at 800.
const clock = () => new TestScheduler(assert.deepEqual)

// Both candidates see precisely the same edits and on-demand lookups.
// The expected times come from the written contract, separately from the program.
function compare(workflow, firstDuration, answers, firstConnection) {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const input$ = cold(edits, terms)
    const replies = {
      Ber: cold(firstDuration + 'ms (a|)', terms),
      Bern: cold('50ms (b|)', terms)
    }
    const results$ = workflow(input$, query => replies[query], 300)
    expectObservable(results$).toBe(answers, terms)
    expectSubscriptions(input$.subscriptions).toBe('^ 799ms !')
    expectSubscriptions(replies.Ber.subscriptions).toBe(firstConnection)
    expectSubscriptions(replies.Bern.subscriptions).toBe('700ms ^ 49ms !')
  })
}

test('Our Third Step · Switching after the pause lets Ber through at 500 ms', () => {
  compare(latestAfterSilence, 200, '500ms a 249ms b 49ms |', '300ms ^ 199ms !')
})

test('Our Third Step · The edit closes Ber at 400 ms. Bern alone arrives at 750 ms', () => {
  compare(latestOnEdit, 200, '750ms b 49ms |', '300ms ^ 99ms !')
})

test('Our Third Step · Equal answers can hide 300 ms of extra work', () => {
  // The old reply would arrive at 850 ms, after both cancellation points.
  compare(latestAfterSilence, 550, '750ms b 49ms |', '300ms ^ 399ms !')
  compare(latestOnEdit, 550, '750ms b 49ms |', '300ms ^ 99ms !')
})

test('Our Third Step · Move the old reply through every whole millisecond inside the gap', () => {
  // Exclude the boundaries. No assumption about simultaneous events is needed.
  for (let due = 401; due < 700; due++) {
    compare(latestOnEdit, due - 300, '750ms b 49ms |', '300ms ^ 99ms !')
    compare(latestAfterSilence, due - 300,
      due + 'ms a ' + (749 - due) + 'ms b 49ms |', '300ms ^ ' + (due - 301) + 'ms !')
  }
})

test('Our Third Step · A new edit at 200 ms replaces the wait before any lookup starts', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const input$ = cold('a 199ms b 599ms |', terms)
    const ber$ = cold('200ms (a|)', terms)
    const bern$ = cold('50ms (b|)', terms)
    const lookup = query => query === 'Ber' ? ber$ : bern$
    expectObservable(latestOnEdit(input$, lookup, 300)).toBe('550ms b 249ms |', terms)
    expectSubscriptions(ber$.subscriptions).toBe([])
    expectSubscriptions(bern$.subscriptions).toBe('500ms ^ 49ms !')
  })
})

test('Our Third Step · Leaving at 350 ms closes the input and the active lookup silently', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const input$ = cold(edits, terms)
    const lookup$ = cold('200ms (a|)', terms)
    expectObservable(latestOnEdit(input$, () => lookup$, 300), '350ms !').toBe('')
    expectSubscriptions(input$.subscriptions).toBe('^ 349ms !')
    expectSubscriptions(lookup$.subscriptions).toBe('300ms ^ 49ms !')
  })
})
