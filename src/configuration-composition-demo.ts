import { finalize, tap, type Observable } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { buildFeed, variants } from './configuration-composition.js'

for (const variant of variants) {
  console.log('\n' + variant)
  const clock = new TestScheduler(() => {})
  const log = (owner: string, event: string) =>
    console.log(clock.now() + ' ms', owner, event)

  clock.run(({ cold }) => {
    const source$ = cold<string>('-a-b-c-d-|').pipe(
      tap({
        next: value => log('source', value),
        complete: () => log('source', 'complete')
      }),
      finalize(() => log('source', 'disconnected'))
    )
    const feed$ = buildFeed(source$, variant)

    const watch = (reader: string, stream$: Observable<string>) => {
      log(reader, 'joins')
      const subscription = stream$.subscribe({
        next: value => log(reader, value),
        complete: () => log(reader, 'complete')
      })
      clock.schedule(() => {
        log(reader, 'leaves')
        subscription.unsubscribe()
      }, 6 - clock.now())
    }
    watch('A', feed$)
    clock.schedule(() => watch('B', feed$), 4)
  })
}
