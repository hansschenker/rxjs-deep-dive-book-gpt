import { Subject, tap, type Subscription } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { createModel, type Action } from './pattern-matching.js'

const clock = new TestScheduler(() => {})
const log = (text: string) => console.log(String(clock.now()).padStart(2) + ' ms  ' + text)

clock.run(() => {
  // The live input can keep ticking after both displays leave.
  const input = new Subject<Action>()
  const model$ = createModel(input.pipe(tap({
    subscribe: () => log('  upstream connected'),
    next: action => log('  action reached scan: ' + action),
    finalize: () => log('  upstream disconnected')
  })))

  const connect = (name: string) => {
    log(name + ' joins')
    return model$.subscribe(({ mode, count }) => log('  ' + name + ' sees ' + mode + ' ' + count))
  }
  const send = (action: Action) => {
    log('source sends ' + action)
    input.next(action)
  }

  const a = connect('A')
  let b: Subscription
  clock.schedule(() => send('tick'), 10)
  clock.schedule(() => send('toggle'), 20)
  clock.schedule(() => send('tick'), 30)
  clock.schedule(() => { b = connect('B') }, 35)
  clock.schedule(() => send('toggle'), 40)
  clock.schedule(() => { log('A leaves'); a.unsubscribe() }, 45)
  clock.schedule(() => send('tick'), 50)
  clock.schedule(() => { log('B leaves'); b.unsubscribe() }, 60)
  clock.schedule(() => send('tick'), 70)
})
