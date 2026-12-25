import test from 'node:test'
import assert from 'node:assert/strict'
import { EMPTY, expand, merge, mergeMap, of, scan, switchMap } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { createResults } from '../dist/pagination.js'

const clock = () => new TestScheduler(assert.deepEqual)
const lists = { a: ['A', 'B'], b: ['A', 'B', 'C', 'D'], c: ['A', 'B', 'C', 'D', 'E'] }
const counts = { a: 2, b: 4, c: 5 }
const history = '10ms a 9ms b 9ms (c|)'

const fixture = cold => {
  const first = cold('10ms (p|)', { p: { items: ['A', 'B'], next: '/middle' } })
  const middle = cold('10ms (p|)', { p: { items: ['C', 'D'], next: '/last' } })
  const last = cold('10ms (p|)', { p: { items: ['E'], next: null } })
  const other = cold('10ms (p|)', { p: { items: ['X'], next: null } })
  const pages = {
    '/first': first, '/middle': middle, '/last': last, '/other': other
  }
  const loadPage = url => pages[url]
  return { first, middle, last, other, loadPage }
}

test('4 · Creating the workflow opens no connections', () => {
  clock().run(({ cold, expectSubscriptions }) => {
    const search = cold('s|', { s: '/first' })
    const { first, loadPage } = fixture(cold)
    createResults(search, EMPTY, loadPage)
    expectSubscriptions(search.subscriptions).toBe([])
    expectSubscriptions(first.subscriptions).toBe([])
  })
})

test('4 · Two views see all three prefixes through one sequence of requests', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const { first, middle, last, loadPage } = fixture(cold)
    const { items$, count$ } = createResults(of('/first'), EMPTY, loadPage)
    expectObservable(items$).toBe(history, lists)
    expectObservable(count$).toBe(history, counts)
    expectSubscriptions(first.subscriptions).toBe('^ 9ms !')
    expectSubscriptions(middle.subscriptions).toBe('10ms ^ 9ms !')
    expectSubscriptions(last.subscriptions).toBe('20ms ^ 9ms !')
  })
})

test('4 · A single projection with mergeMap follows just one link', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const { first, loadPage, last } = fixture(cold)
    const loadNextPage = page => page.next === null ? EMPTY : loadPage(page.next)
    const oneHop$ = first.pipe(
      mergeMap(loadNextPage, 1)
    )
    expectObservable(oneHop$).toBe('20ms (p|)', { p: { items: ['C', 'D'], next: '/last' } })
    expectSubscriptions(last.subscriptions).toBe([])
  })
})

test('4 · An empty page with a next link still leads to more data', () => {
  clock().run(({ cold, expectObservable }) => {
    const { last } = fixture(cold)
    const empty = cold('10ms (p|)', { p: { items: [], next: '/last' } })
    const loadPage = url => url === '/empty' ? empty : last
    const { items$ } = createResults(of('/empty'), EMPTY, loadPage)
    expectObservable(items$).toBe('10ms a 9ms (b|)', { a: [], b: ['E'] })
  })
})

test('4 · Closing the only view at 15 ms cancels page two and prevents page three', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const { middle, last, loadPage } = fixture(cold)
    const { items$ } = createResults(of('/first'), EMPTY, loadPage)
    expectObservable(items$, '15ms !').toBe('10ms a', lists)
    expectSubscriptions(middle.subscriptions).toBe('10ms ^ 4ms !')
    expectSubscriptions(last.subscriptions).toBe([])
  })
})

test('4 · The count stays connected after the list leaves and receives the final total', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const { middle, last, loadPage } = fixture(cold)
    const { items$, count$ } = createResults(of('/first'), EMPTY, loadPage)
    expectObservable(items$, '15ms !').toBe('10ms a', lists)
    expectObservable(count$, '12ms ^').toBe('12ms a 7ms b 9ms (c|)', counts)
    expectSubscriptions(middle.subscriptions).toBe('10ms ^ 9ms !')
    expectSubscriptions(last.subscriptions).toBe('20ms ^ 9ms !')
  })
})

test('4 · Refresh replaces the old Branch and resets its accumulation', () => {
  clock().run(({ cold, hot, expectObservable, expectSubscriptions }) => {
    const { middle, last, other, loadPage } = fixture(cold)
    const refreshes$ = hot('15ms (r|)', { r: '/other' })
    const { items$ } = createResults(of('/first'), refreshes$, loadPage)
    expectObservable(items$).toBe('10ms a 14ms (x|)', { a: lists.a, x: ['X'] })
    expectSubscriptions(middle.subscriptions).toBe('10ms ^ 4ms !')
    expectSubscriptions(last.subscriptions).toBe([])
    expectSubscriptions(other.subscriptions).toBe('15ms ^ 9ms !')
  })
})

test('4 · A display joining during refresh sees the previous snapshot until X arrives', () => {
  clock().run(({ cold, hot, expectObservable, expectSubscriptions }) => {
    const { loadPage, other } = fixture(cold)
    const refreshes$ = hot('15ms (r|)', { r: '/other' })
    const { items$, count$ } = createResults(of('/first'), refreshes$, loadPage)
    expectObservable(count$).toBe('10ms a 14ms (x|)', { a: 2, x: 1 })
    expectObservable(items$, '18ms ^').toBe('18ms a 6ms (x|)', { a: lists.a, x: ['X'] })
    expectSubscriptions(other.subscriptions).toBe('15ms ^ 9ms !')
  })
})

test('4 · Moving scan outside the Branch retains matches from the old search', () => {
  clock().run(({ cold, hot, expectObservable }) => {
    const { loadPage } = fixture(cold)
    const refreshes$ = hot('15ms (r|)', { r: '/other' })
    const loadNextPage = page => page.next === null ? EMPTY : loadPage(page.next)
    const appendItems = (items, page) => [...items, ...page.items]
    const acrossSearches$ = merge(of('/first'), refreshes$).pipe(
      switchMap(firstUrl => loadPage(firstUrl).pipe(
        expand(loadNextPage, 1)
      )),
      scan(appendItems, [])
    )
    expectObservable(acrossSearches$).toBe('10ms a 14ms (x|)', { a: lists.a, x: ['A', 'B', 'X'] })
  })
})

test('4 · Ending a page chain leaves the Join listening for another search', () => {
  clock().run(({ cold, hot, expectObservable }) => {
    const { loadPage } = fixture(cold)
    const searches$ = hot('s 39ms t 19ms |', { s: '/first', t: '/other' })
    const { count$ } = createResults(searches$, EMPTY, loadPage)
    expectObservable(count$).toBe('10ms a 9ms b 9ms c 19ms x 9ms |', { ...counts, x: 1 })
  })
})

test('4 · A failed request ends both views without a successful final total', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const { first } = fixture(cold)
    const failure = new Error('Page unavailable')
    const failed = cold('10ms #', undefined, failure)
    const loadPage = url => url === '/first' ? first : failed
    const { items$, count$ } = createResults(of('/first'), EMPTY, loadPage)
    expectObservable(items$).toBe('10ms a 9ms #', lists, failure)
    expectObservable(count$).toBe('10ms a 9ms #', counts, failure)
    expectSubscriptions(failed.subscriptions).toBe('10ms ^ 9ms !')
  })
})

// Keep the inputs and page delays fixed. Change which views share a workflow.
test('4 · Identical list and count histories can hide six requests instead of three', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const { first, middle, last, loadPage } = fixture(cold)
    const searches$ = of('/first')
    const list = createResults(searches$, EMPTY, loadPage)
    const badge = createResults(searches$, EMPTY, loadPage)

    expectObservable(list.items$).toBe(history, lists)
    expectObservable(badge.count$).toBe(history, counts)
    expectSubscriptions(first.subscriptions).toBe(['^ 9ms !', '^ 9ms !'])
    expectSubscriptions(middle.subscriptions).toBe(['10ms ^ 9ms !', '10ms ^ 9ms !'])
    expectSubscriptions(last.subscriptions).toBe(['20ms ^ 9ms !', '20ms ^ 9ms !'])
  })
})

test('4 · A badge joining at 12 ms reads the replay now or waits for its own first page', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const shared = fixture(cold)
    const separate = fixture(cold)
    const searches$ = of('/first')
    const both = createResults(searches$, EMPTY, shared.loadPage)
    const list = createResults(searches$, EMPTY, separate.loadPage)
    const badge = createResults(searches$, EMPTY, separate.loadPage)

    expectObservable(both.items$).toBe(history, lists)
    expectObservable(list.items$).toBe(history, lists)
    expectObservable(both.count$, '12ms ^').toBe('12ms a 7ms b 9ms (c|)', counts)
    expectObservable(badge.count$, '12ms ^').toBe('22ms a 9ms b 9ms (c|)', counts)
    expectSubscriptions(shared.first.subscriptions).toBe('^ 9ms !')
    expectSubscriptions(separate.first.subscriptions).toBe(['^ 9ms !', '12ms ^ 9ms !'])
    expectSubscriptions(shared.last.subscriptions).toBe('20ms ^ 9ms !')
    expectSubscriptions(separate.last.subscriptions).toBe(['20ms ^ 9ms !', '32ms ^ 9ms !'])
  })
})

test('4 · A late independent badge can miss a live search entirely', () => {
  clock().run(({ hot, cold, expectObservable, expectSubscriptions }) => {
    const { first, loadPage } = fixture(cold)
    const searches$ = hot('s 39ms |', { s: '/first' })
    const list = createResults(searches$, EMPTY, loadPage)
    const separate = createResults(searches$, EMPTY, loadPage)
    expectObservable(list.items$).toBe('10ms a 9ms b 9ms c 9ms |', lists)
    expectObservable(list.count$, '12ms ^').toBe('12ms a 7ms b 9ms c 9ms |', counts)
    expectObservable(separate.count$, '12ms ^').toBe('40ms |')
    expectSubscriptions(first.subscriptions).toBe('^ 9ms !')
  })
})
