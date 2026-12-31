import { of, type OperatorFunction } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { firstTwo, scan, stagedScan, sum, totalsFrom } from './curried-operator-functions.js'

const deposits$ = of(1, 2, 3)
function show(label: string, operator: OperatorFunction<number, number>) {
  const balances: number[] = []
  deposits$.pipe(operator).subscribe({
    next: value => balances.push(value),
    complete: () => console.log(label, balances)
  })
}
show('One call, seed 10', scan(sum, 10))
show('Strict, seed 10', totalsFrom(10))
show('Same update, seed 0', totalsFrom(0))
show('One call, no seed', scan(sum))
show('Strict, no seed', stagedScan.at(1)(sum))

for (const style of ['one call', 'strict'] as const) {
  for (const scope of ['per reader', 'per connection'] as const) {
    console.log('\n' + style + ' · ' + scope)
    const clock = new TestScheduler(() => {})
    clock.run(({ cold, flush }) => {
      const source$ = cold<string>('-a-b-c-|')
      const result$ = firstTwo(source$, style, scope)
      const watch = (reader: string) => result$.subscribe({
        next: value => console.log(clock.now() + ' ms', reader, value),
        complete: () => console.log(clock.now() + ' ms', reader, 'complete')
      })
      watch('A')
      clock.schedule(() => watch('B'), 2)
      flush()
      for (const log of source$.subscriptions) {
        console.log('Source connected at', log.subscribedFrame, 'ms and closed at', log.unsubscribedFrame, 'ms')
      }
    })
  }
}
