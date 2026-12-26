import { defer, map, of, timer } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { paceReads, queueTickets, shareReceipts, shareTickets } from './readiness.js'

const printer = (log: (event: string) => void) => (ticket: string) =>
  defer(() => {
    log('start ' + ticket)
    return timer(1000).pipe(map(() => ticket))
  })

for (const run of [queueTickets, paceReads]) {
  console.log('\n' + run.name + ' · three tickets and one printer')
  const clock = new TestScheduler(() => {})
  clock.run(() => {
    const log = (event: string) => console.log(clock.now() + ' ms', event)
    const tickets = ['A', 'B', 'C']
    const readOne = () => {
      const ticket = tickets.shift()
      if (ticket === undefined) throw new Error('No more tickets')
      log('read  ' + ticket)
      return of(ticket)
    }
    run(readOne, printer(log)).subscribe(ticket => log('done  ' + ticket))
  })
}

for (const run of [shareTickets, shareReceipts]) {
  console.log('\n' + run.name + ' · one ticket and two displays')
  const clock = new TestScheduler(() => {})
  clock.run(({ cold }) => {
    const log = (event: string) => console.log(clock.now() + ' ms', event)
    const receipts$ = run(cold<string>('10ms A|'), printer(log))
    receipts$.subscribe(ticket => log('desk  ' + ticket))
    receipts$.subscribe(ticket => log('hall  ' + ticket))
  })
}
