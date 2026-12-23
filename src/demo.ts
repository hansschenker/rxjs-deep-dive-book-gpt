import { of, tap, type Observable } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import {
  afterSilence, allowOverlap, firstInWindow, firstTwoMatches, latestAfterSilence,
  latestOnEdit, lookupAfter, matchesAmongFirstTwo, type Lookup
} from './station-search.js'

type Workflow = (input$: Observable<string>, lookup: Lookup) => Observable<string>

// Each row has its own clock and one subscription to the result.
function show(title: string, workflow: Workflow, berMs = 110) {
  const clock = new TestScheduler(() => {})
  const events: string[] = []
  const record = (event: string) => events.push(clock.now() + ' ms ' + event)
  const reply = lookupAfter(berMs)
  const lookup: Lookup = query => reply(query).pipe(tap({
    subscribe: () => record('start ' + query),
    unsubscribe: () => record('cancel ' + query)
  }))

  clock.run(({ cold }) => {
    // Each letter occupies 1 ms in this notation. Edits arrive at 0, 40, 90 and 230.
    const input$ = cold('a 39ms b 49ms c 139ms d 269ms |', {
      a: 'B', b: 'Be', c: 'Ber', d: 'Bern'
    })
    workflow(input$, lookup).subscribe({
      next: value => record('emit ' + value),
      complete: () => record('complete')
    })
  })
  console.log(title)
  console.log('  ' + events.join('  →  '))
}

console.log('Station search · RxJS 7.8.2 · Virtual time')
console.log('Edits arrive at 0 ms (B), 40 ms (Be), 90 ms (Ber) and 230 ms (Bern).')
console.log('The timed input completes at 500 ms. Chapter 2 uses synchronous input.\n')
show('1 · Allow overlap, with a 240 ms reply for Ber', allowOverlap, 240)
const words$ = of('B', ' Be ', 'Ber', 'Bern')
show('2 · First two matches', () => firstTwoMatches(words$))
show('2 · Matches among the first two', () => matchesAmongFirstTwo(words$))
show('3 · Wait for silence', afterSilence)
show('3 · Let the first edit through', firstInWindow)
show('4 · Switch after silence, with a 110 ms reply for Ber', latestAfterSilence)
show('4 · Switch on every edit, with the same reply times', latestOnEdit)
