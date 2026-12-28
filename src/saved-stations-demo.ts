import { tap } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { byKind, byStation, rememberLabels, together, type Command } from './saved-stations.js'

const commands: Record<string, Command> = {
  a: { kind: 'save', station: 'Bern', label: 'Work' },
  b: { kind: 'save', station: 'Bern', label: 'Office' },
  c: { kind: 'remove', station: 'Bern' },
  d: { kind: 'save', station: 'Basel', label: 'Gym' }
}
const describe = (command: Command) =>
  command.kind === 'save' ? `save ${command.station} as ${command.label}` : `remove ${command.station}`

for (const [label, run] of [
  ['One queue per kind of command', byKind],
  ['One queue for all commands', together],
  ['One queue per station', byStation]
] as const) {
  console.log('\n' + label)
  const clock = new TestScheduler(() => {})
  const log = (event: string) => console.log(`${String(clock.now()).padStart(3)} ms  ${event}`)
  clock.run(({ cold }) => {
    const input$ = cold<Command>('a 9ms b 9ms c 9ms d|', commands).pipe(
      tap(command => log('input  ' + describe(command)))
    )
    const write = (command: Command) => cold<Command>('100ms (r|)', { r: command }).pipe(
      tap({ subscribe: () => log('start  ' + describe(command)) })
    )
    run(input$, write).pipe(
      tap(reply => log('reply  ' + describe(reply))),
      rememberLabels({ Bern: 'Home' })
    ).subscribe({
      next: labels => log('labels ' + JSON.stringify(labels)),
      complete: () => log('complete')
    })
  })
}
