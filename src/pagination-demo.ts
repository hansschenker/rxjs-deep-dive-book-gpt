import { EMPTY, of, tap } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { createResults, type LoadPage, type Page } from './pagination.js'

const pages: Record<string, Page> = {
  '/first': { items: ['A', 'B'], next: '/middle' },
  '/middle': { items: ['C', 'D'], next: '/last' },
  '/last': { items: ['E'], next: null },
  '/other': { items: ['X'], next: null }
}

type Scenario = {
  separate?: boolean
  badgeAt?: number
  closeListAt?: number
  refresh?: boolean
}

function show(title: string, { separate, badgeAt, closeListAt, refresh }: Scenario) {
  const clock = new TestScheduler(() => {})
  const log = (line: string) => console.log('  ' + clock.now() + ' ms  ' + line)
  let requests = 0
  console.log('\n' + title)

  clock.run(({ cold, hot }) => {
    // Count subscriptions to the adapter. Constructing a request costs nothing.
    const loadPage: LoadPage = url => cold('10ms (p|)', { p: pages[url] }).pipe(
      tap({
        subscribe: () => log(`request ${++requests}  ${url}`),
        unsubscribe: () => log(`cancel ${url}`)
      })
    )

    // Each new workflow receives its own first URL, even if it starts late.
    const searches$ = of('/first')
    const refreshes$ = refresh ? hot('15ms (r|)', { r: '/other' }) : EMPTY
    const list = createResults(searches$, refreshes$, loadPage)
    const badge = separate ? createResults(searches$, refreshes$, loadPage) : list

    const view = list.items$.subscribe(items => log('list   ' + items.join(', ')))
    if (badgeAt !== undefined) {
      clock.schedule(() => {
        log('connect badge')
        badge.count$.subscribe(count => log('count  ' + count))
      }, badgeAt)
    }
    if (closeListAt !== undefined) {
      clock.schedule(() => {
        log('close list')
        view.unsubscribe()
      }, closeListAt)
    }
  })
  console.log(`  Total page requests  ${requests}`)
}

console.log('Chapter 4 · Pagination · RxJS 7.8.2 · Virtual time')
show('One workflow, two views', { badgeAt: 0 })
show('Separate workflows, same display times', { badgeAt: 0, separate: true })
show('Late badge, shared workflow', { badgeAt: 12 })
show('Late badge, separate workflows', { badgeAt: 12, separate: true })
show('Close the only view', { closeListAt: 15 })
show('Close the list and keep the badge', { badgeAt: 12, closeListAt: 15 })
show('Refresh at 15 ms', { badgeAt: 0, refresh: true })
