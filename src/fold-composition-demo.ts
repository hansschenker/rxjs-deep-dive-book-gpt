import { map, pipe, type Observable } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import {
  addOne, double, finalFunction, finalValue, runningFunction, runningValue, type Rule
} from './fold-composition.js'

const seed = 3
console.log('pipe(addOne, double)(3) =', pipe(addOne, double)(seed))
console.log('pipe(double, addOne)(3) =', pipe(double, addOne)(seed))

const orders = [
  ['+1 then ×2', '-a-b'],
  ['×2 then +1', '-b-a'],
  ['empty', '----']
] as const

for (const [description, arrivals] of orders) {
  for (const ending of ['complete', 'error', 'cancel']) {
    console.log('\n' + description + ' · ' + ending + ' · four private subscriptions')
    const clock = new TestScheduler(() => {})
    clock.run(({ cold }) => {
      const events = arrivals + (ending === 'error' ? '#' : '-|')
      const rules$ = cold<Rule>(events, { a: addOne, b: double })

      const watch = (name: string, output$: Observable<number>) => {
        const log = (event: string) =>
          console.log(clock.now() + ' ms  ' + name.padEnd(19) + event)
        const subscription = output$.subscribe({
          next: x => log('next ' + x),
          complete: () => log('complete'),
          error: () => log('error')
        })
        if (ending === 'cancel') {
          clock.schedule(() => {
            subscription.unsubscribe()
            log('unsubscribe')
          }, 2)
        }
      }

      watch('scan · value', runningValue(rules$, seed))
      watch('scan · function', runningFunction(rules$).pipe(map(f => f(seed))))
      watch('reduce · value', finalValue(rules$, seed))
      watch('reduce · function', finalFunction(rules$).pipe(map(f => f(seed))))
    })
  }
}
