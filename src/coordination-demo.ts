import { map, tap, timer, type Observable } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { coordinate, loadInBatches } from './coordination.js'

// Each run uses a fresh virtual clock. A timer starts only on subscription.
function show(title: string, build: (log: (line: string) => void) => Observable<unknown>) {
  const clock = new TestScheduler(() => {})
  const log = (line: string) => console.log('  ' + clock.now() + ' ms  ' + line)
  console.log(title)
  clock.run(() => {
    build(log).subscribe({
      next: value => log('emit ' + JSON.stringify(value)),
      complete: () => log('complete')
    })
  })
}

function replyAfter<T>(value: T, ms: number, log: (line: string) => void) {
  return timer(ms).pipe(
    map(() => value),
    tap({
      subscribe: () => log('start ' + value),
      unsubscribe: () => log('cancel ' + value)
    })
  )
}

console.log('Chapter 1 · RxJS 7.8.2 · Virtual time')
for (const [name, combine] of Object.entries(coordinate)) {
  show(name, log => combine([
    replyAfter('A', 300, log),
    replyAfter('B', 100, log),
    replyAfter('C', 200, log)
  ]))
}

show('Five requests per batch · showing user IDs', log => {
  const users = [1, 2, 3, 4, 5, 6, 7]
  const delays = [300, 100, 200, 120, 150, 80, 40]
  const loadUserWithFriends = (id: number) =>
    replyAfter(id, delays[id - 1], log).pipe(
      map(id => ({ id, friends: [id + 10, id + 20] }))
    )

  return loadInBatches(users, loadUserWithFriends).pipe(
    map(batch => batch.map(user => user.id))
  )
})
