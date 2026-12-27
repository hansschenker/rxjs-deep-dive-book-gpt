import { reduce, scan, startWith, type Observable } from 'rxjs'

// The empty segment is allowed. Assume exact integer sums.
const extend = (endingHere: number, change: number) =>
  Math.min(0, endingHere + change)

const smaller = (record: number, endingHere: number) =>
  Math.min(record, endingHere)

export const minimumSoFar = (changes$: Observable<number>) =>
  changes$.pipe(
    scan(extend, 0),
    scan(smaller, 0),
    startWith(0)
  )

export const minimumAtClose = (changes$: Observable<number>) =>
  changes$.pipe(
    scan(extend, 0),
    reduce(smaller, 0)
  )
