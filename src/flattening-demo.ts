import { map, tap, type Observable } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { lookupAfter, type Lookup } from './station-search.js'
import { createStationFinder, workflows, type Search } from './flattening.js'

const queries = { a: 'Ber', b: 'Bern' }
const label = (query: string) => query === 'Ber' ? 'A · Ber' : 'B · Bern'
const matches = (query: string) =>
  query === 'Bern' ? ['Bern', 'Bern Wankdorf'] : ['Berlin', 'Bern', 'Bern Wankdorf']

// The clock supplies request arrivals. Each lookup measures time from connection.
function replay(title: string, connect: (
  requests$: Observable<string>, lookup: Lookup, log: (event: string) => void, clock: TestScheduler
) => void) {
  console.log('\n' + title)
  const clock = new TestScheduler(() => {})
  const log = (event: string) => console.log(`  ${clock.now()} ms  ${event}`)
  const respond = lookupAfter(300)
  const lookup: Lookup = query => respond(query).pipe(
    tap({
      subscribe: () => log('start ' + label(query)),
      unsubscribe: () => log('cancel ' + label(query))
    })
  )
  clock.run(({ cold }) => {
    const requests$ = cold('a 99ms b|', queries).pipe(
      tap({
        next: query => log('arrive ' + label(query)),
        complete: () => log('input complete')
      })
    )
    connect(requests$, lookup, log, clock)
  })
}

console.log('Chapter 4 · Two requests, four policies · RxJS 7.8.2 · Virtual time')

for (const [name, workflow] of Object.entries(workflows)) {
  replay(name, (requests$, lookup, log) => {
    workflow(requests$, lookup).subscribe({
      next: query => log('reply ' + label(query)),
      complete: () => log('result complete')
    })
  })
}

function showViews(keepBadge: boolean) {
  const title = keepBadge ? 'Close the list at 120 ms' : 'Close both views at 120 ms'
  replay(title, (requests$, lookup, log, clock) => {
    const search: Search = query => lookup(query).pipe(map(matches))
    const { list$, count$ } = createStationFinder(requests$, search)

    const list = list$.subscribe(stations => log('list [' + stations.join(', ') + ']'))
    const badge = count$.subscribe({
      next: count => log('badge ' + count),
      complete: () => log('badge complete')
    })

    clock.schedule(() => {
      log('close list')
      list.unsubscribe()
      if (!keepBadge) {
        log('close badge')
        badge.unsubscribe()
      }
    }, 120)
  })
}

showViews(true)
showViews(false)
