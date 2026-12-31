import { map, of, takeUntil, timer, VirtualTimeScheduler } from 'rxjs'
import { reportOperators } from './currying-as-a-design-strategy.js'

type Request = Readonly<{ name: string, ms: number }>
const requests$ = of({ name: 'A', ms: 30 }, { name: 'B', ms: 10 }, { name: 'C', ms: 5 })
const clock = new VirtualTimeScheduler()

/**
 * Simulate a report that emits once and completes when its timer fires.
 * @param request - Report name and delay from the start of this load, in virtual milliseconds.
 * @returns A cold stream. Unsubscribing cancels the scheduled report.
 */
const load = (request: Request) =>
  timer(request.ms, clock).pipe(map(() => request.name))

const { loadSequentially, loadTwoAtOnce, loadThreeAtOnce, mergeMapLoad } = reportOperators(load)

// Application code selects a policy. The limit of three has two equivalent spellings.
const serial$ = requests$.pipe(loadSequentially)
const pair$ = requests$.pipe(loadTwoAtOnce)
const dashboard$ = requests$.pipe(loadThreeAtOnce)
const custom$ = requests$.pipe(mergeMapLoad(3))
const stopped$ = pair$.pipe(takeUntil(timer(12, clock)))

// Each subscription starts at 0 ms with its own queue, including the two readers of pair$.
const runs = [
  ['loadSequentially', serial$],
  ['loadTwoAtOnce', pair$],
  ['loadThreeAtOnce', dashboard$],
  ['mergeMapLoad(3)', custom$],
  ['loadTwoAtOnce with stop', stopped$]
] as const

const traces = runs.map(([name, reports$]) => {
  const events: string[] = []
  reports$.subscribe({
    next: report => events.push(report + ' at ' + clock.now() + ' ms'),
    complete: () => events.push('complete at ' + clock.now() + ' ms')
  })
  return { name, events }
})

clock.flush()
for (const { name, events } of traces) console.log(name, '→', events.join(', '))
