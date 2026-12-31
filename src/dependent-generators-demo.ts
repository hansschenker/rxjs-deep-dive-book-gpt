import { range, toArray } from 'rxjs'
import {
  generatePairs, orderedPairs$, pairs$, policies, tracePairs, type Pair
} from './dependent-generators.js'

const showPair = ([x, y]: Pair) => '(' + x + ',' + y + ')'
const list = (pairs: readonly Pair[]) => pairs.map(showPair).join(' ')

console.log('Synchronous · one row at a time')
for (const x of [1, 2, 3]) {
  generatePairs(x).pipe(toArray()).subscribe(row => console.log('x =', x, list(row)))
}
pairs$.pipe(toArray()).subscribe(row => console.log('map + concatAll', list(row)))
orderedPairs$.pipe(toArray()).subscribe(row => console.log('concatMap', list(row)))

console.log('\nSame generator · four policies')
for (const name of ['concatMap', 'mergeMap', 'switchMap', 'exhaustMap'] as const) {
  const label = name.padEnd(10)
  range(1, 3).pipe(policies[name](generatePairs), toArray()).subscribe(row =>
    console.log(label, 'sync   ', list(row))
  )
  const { received, completedAt } = tracePairs(name)
  console.log(label, 'timed  ', received.map(([ms, pair]) => showPair(pair) + '@' + ms).join(' '),
    '· complete at', completedAt, 'ms')
}

console.log('\nLeave at 18 ms · [time, x] for each Branch')
for (const name of ['mapThenConcatAll', 'concatMap'] as const) {
  console.log(name, JSON.stringify(tracePairs(name, 18)))
}
