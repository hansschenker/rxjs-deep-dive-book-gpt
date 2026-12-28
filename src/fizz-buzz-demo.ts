import { of, type Observable } from 'rxjs'
import {
  keepSnapshots, labelNumbers, reuseArray, reuseArrayPerReader, type History
} from './fizz-buzz.js'

// The source is synchronous. Keep the original references and record lengths immediately.
const read = (history$: Observable<History>) => {
  const lengths: number[] = []
  const saved: History[] = []
  history$.subscribe(history => {
    lengths.push(history.length)
    saved.push(history)
  })
  return { lengths, saved }
}

const answers$ = of(3, 5, 15).pipe(labelNumbers)

for (const [label, build] of [
  ['One array for both readers', reuseArray],
  ['One array per reader', reuseArrayPerReader],
  ['One snapshot per update', keepSnapshots]
] as const) {
  const history$ = build(answers$)
  const a = read(history$)
  const b = read(history$)
  console.log('\n' + label)
  console.log('A at delivery       ', a.lengths)
  console.log('B at delivery       ', b.lengths)
  console.log('A’s first result now', a.saved[0])
}
