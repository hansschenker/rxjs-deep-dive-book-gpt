import { of, reduce, scan, takeUntil, type Observable } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { add, totals } from './fold-abstracted-recursion.js'

// Synchronous cold source. Each subscription starts at the first lap.
const values$ = of(1, 2, 3, 4, 5)
values$.pipe(scan(add, 0)).subscribe(km => console.log('display', km))
values$.pipe(reduce(add, 0)).subscribe(km => console.log('receipt', km))

// The clock changes when laps arrive. The reducer is unchanged.
const cases = [
  ['Finish',       '-a-b-c-d-e-|', undefined],
  ['No laps',      '-----------|', undefined],
  ['Error',        '-a-b-c#',      undefined],
  ['Unsubscribe',  '-a-b-c-d-e-|', 6],
  ['Still open',   '-a-b-c-d-e-',  12]
] as const

for (const [title, events, cutoff] of cases) {
  console.log('\n' + title)
  const clock = new TestScheduler(() => {})
  clock.run(({ cold }) => {
    const laps$ = cold<number>(events, { a: 1, b: 2, c: 3, d: 4, e: 5 }, 'lost signal')
    const readers = totals(laps$)
    const watch = (name: string, output$: Observable<number>) => {
      const log = (what: string) => console.log(clock.now() + ' ms', name, what)
      const subscription = output$.subscribe({
        next: km => log(km + ' km'),
        error: () => log('error'),
        complete: () => log('complete')
      })
      if (cutoff !== undefined) {
        clock.schedule(() => {
          log(cutoff === 12 ? 'still open, ending observation' : 'reader leaves')
          subscription.unsubscribe()
        }, cutoff)
      }
    }
    watch('display', readers.display$)
    watch('receipt', readers.receipt$)
    watch('with start', readers.withStart$)
  })
}

console.log('\nA stop signal at 6 ms')
const clock = new TestScheduler(() => {})
clock.run(({ cold }) => {
  const laps$ = cold<number>('-a-b-c-d-e-|', { a: 1, b: 2, c: 3, d: 4, e: 5 })
  const stop$ = cold('------s')
  const before$ = laps$.pipe(takeUntil(stop$), reduce(add, 0))
  const after$ = laps$.pipe(reduce(add, 0), takeUntil(stop$))
  for (const [label, output$] of [['before', before$], ['after', after$]] as const) {
    output$.subscribe({
      next: km => console.log(clock.now() + ' ms', label, km + ' km'),
      complete: () => console.log(clock.now() + ' ms', label, 'complete')
    })
  }
})
