import {
  BehaviorSubject, Subject, catchError, firstValueFrom, lastValueFrom, timeout, type Subscription
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { countAlternatives, createBoard, fallbackTo, latestCount, totalBalance, type BikeAction } from './frp.js'

// Revisit the two accounts in the Scala worksheet with the same balance changes.
console.log('Two accounts')
const a = new BehaviorSubject(0)
const b = new BehaviorSubject(0)
const total = totalBalance(a, b).subscribe(value => console.log('  Total', value))
a.next(20)
b.next(30)
b.next(20)
total.unsubscribe()

console.log('\nCan the group ride together?')
const clock = new TestScheduler(() => {})
const log = (line: string) => console.log(clock.now() + ' ms  ' + line)

clock.run(() => {
  const actions = new Subject<BikeAction>()
  const groups = new Subject<number>()
  const answer$ = createBoard(actions, groups)
  const display = (name: string) => (yes: boolean) =>
    log('  ' + name + ' shows ' + (yes ? 'Yes' : 'No'))
  const act = (action: BikeAction) => {
    log(action === 'borrow' ? 'Someone borrows a bike.' : 'Someone returns a bike.')
    actions.next(action)
  }

  log('Two bikes, three riders. The board opens.')
  const board = answer$.subscribe(display('Board'))
  let phone: Subscription

  clock.schedule(() => {
    log('The group changes to two riders. No bike moved.')
    groups.next(2)
  }, 10)
  clock.schedule(() => {
    log('The phone joins.')
    phone = answer$.subscribe(display('Phone'))
  }, 15)
  clock.schedule(() => act('borrow'), 20)
  clock.schedule(() => {
    log('The board closes.')
    board.unsubscribe()
  }, 25)
  clock.schedule(() => act('return'), 30)
  clock.schedule(() => act('return'), 40)
  clock.schedule(() => {
    log('The phone closes.')
    phone.unsubscribe()
  }, 50)
})

console.log('\nBern · four ways to see two bikes')
const compare = new TestScheduler(() => {})
compare.run(({ cold }) => {
  const report$ = cold<number>('10ms (n|)', { n: 3 })
  const timeout$ = cold<number>('40ms (n|)', { n: 3 }).pipe(timeout({ first: 10 }))
  const reservations = () => cold<number>('20ms (r|)', { r: 1 })
  const backup = () => cold<number>('20ms (b|)', { b: 2 })
  const success = countAlternatives(report$, reservations, 2, backup)
  const failure = countAlternatives(timeout$, reservations, 2, backup)

  // Each selected alternative starts its own lookup at time zero.
  for (const [label, result$] of Object.entries({
    map: success.map, flatMap: success.flatMap,
    recover: failure.recover, recoverWith: failure.recoverWith
  })) {
    result$.subscribe(n => console.log(compare.now() + ' ms  ' + label + ' gave ' + n))
  }
})

console.log('\nBern · which failure reaches the reader?')
const failures = new TestScheduler(() => {})
failures.run(({ cold }) => {
  const primary$ = cold<number>('10ms #', {}, new Error('Station offline'))
  const backup = () => cold<number>('20ms #', {}, new Error('Backup unavailable'))
  const showError = (label: string) => (error: Error) =>
    console.log(failures.now() + ' ms  ' + label + ' reported ' + error.message)
  primary$.pipe(catchError(backup)).subscribe({ error: showError('recoverWith') })
  fallbackTo(primary$, backup).subscribe({ error: showError('fallbackTo') })
})

const tryBackup = (changeStation: boolean) => {
  console.log(changeStation ? '\nChange stations during recovery' : '\nStay with Bern')
  const time = new TestScheduler(() => {})
  time.run(({ hot, cold }) => {
    const choices$ = hot(changeStation ? 'a 14ms b 24ms |' : 'a 39ms |',
      { a: 'Bern', b: 'Basel' })
    latestCount(
      choices$,
      station => station === 'Bern'
        ? cold<number>('10ms #', {}, new Error('Bern unavailable'))
        : cold<number>('5ms (n|)', { n: 3 }),
      station => {
        console.log(time.now() + ' ms  Trying the backup for ' + station)
        return cold<number>('20ms (n|)', { n: 2 })
      }
    ).subscribe(({ station, bikes }) =>
      console.log(time.now() + ' ms  ' + station + ' has ' + bikes + ' bikes'))
  })
}

tryBackup(false)
tryBackup(true)

// Three independent runs of the same recorded lookup. Each reader owns its connection.
const compareReadings = async (refreshFails: boolean) => {
  console.log(refreshFails ? '\nBern · refresh fails' : '\nBern · refresh succeeds')
  const time = new TestScheduler(() => {})
  const outcomes = time.run(({ cold }) => {
    const counts$ = cold<number>(
      refreshFails ? '10ms c 19ms #' : '10ms c 19ms (r|)',
      { c: 2, r: 1 }, new Error('Refresh failed')
    )
    counts$.subscribe({
      next: count => console.log(time.now() + ' ms  Board shows ' + count),
      error: (err: Error) => console.log(time.now() + ' ms  ' + err.message),
      complete: () => console.log(time.now() + ' ms  Complete')
    })
    return Promise.allSettled([firstValueFrom(counts$), lastValueFrom(counts$)])
  })

  // The scheduler controls the source. Native Promise handlers run after the flush.
  const [first, last] = await outcomes
  const describe = (outcome: PromiseSettledResult<number>) =>
    outcome.status === 'fulfilled' ? 'fulfilled with ' + outcome.value : 'rejected'
  console.log('  First count · ' + describe(first))
  console.log('  Final count · ' + describe(last))
}

await compareReadings(false)
await compareReadings(true)
