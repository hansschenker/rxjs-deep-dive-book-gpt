import { TestScheduler } from 'rxjs/testing'
import { byPosition, onEitherChange, onPrint } from './receipts.js'

console.log('Totals at 10, 20 and 40 ms are CHF 12, 18 and 21. Close at 50 ms.')
for (const [label, clicks] of [
  ['Print B at 30 ms', '30ms B'],
  ['Print A at 5 ms and B at 30 ms', '5ms A 24ms B']
]) {
  console.log('\n' + label)
  for (const pair of [byPosition, onEitherChange, onPrint]) {
    const clock = new TestScheduler(() => {})
    const receipts: string[] = []
    clock.run(({ cold }) => {
      const clicks$ = cold(clicks)
      const totals$ = cold('10ms x 9ms y 19ms z', { x: 12, y: 18, z: 21 })
      const printer = pair(clicks$, totals$).subscribe(([id, total]) => {
        receipts.push(`${clock.now()} ms → ${id} CHF ${total}`)
      })
      clock.schedule(() => printer.unsubscribe(), 50)
    })
    console.log(pair.name.padEnd(16) + receipts.join(' · '))
  }
}
