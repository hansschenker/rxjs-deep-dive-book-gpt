import type { Observable } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { at, member, memberByReduction, sorted } from './fp101.js'

for (const ending of ['complete', 'fail', 'cancel']) {
  const clock = new TestScheduler(() => {})
  console.log('\n' + ending + ' · one cold subscription per question')
  clock.run(({ cold }) => {
    const events = ending === 'fail' ? '-a-b-c#' : '-a-b-c-d-e-|'
    const input$ = cold<number>(events, { a: 3, b: 2, c: 4, d: 1, e: 5 })

    const observe = (question: string, answer$: Observable<unknown>) => {
      const log = (event: string) =>
        console.log(String(clock.now()).padStart(2) + ' ms  ' + question.padEnd(16) + event)
      const subscription = answer$.subscribe({
        next: value => log('next ' + JSON.stringify(value)),
        complete: () => log('complete'),
        error: () => log('error')
      })
      if (ending === 'cancel') {
        clock.schedule(() => {
          if (subscription.closed) return
          log('unsubscribe')
          subscription.unsubscribe()
        }, 6)
      }
    }

    observe('member 2', member(input$, 2))
    observe('reduce for 2', memberByReduction(input$, 2))
    observe('member 9', member(input$, 9))
    observe('index 2', at(input$, 2))
    observe('sorted', sorted(input$))
  })
}
