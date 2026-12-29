import { pairwise, reduce, scan, share, type Observable } from 'rxjs'

// Readings are nonnegative bike counts. An empty report uses 0 by convention.
export const peak = (highest: number, reading: number) => Math.max(highest, reading)

export const peakSoFar = (readings$: Observable<number>) =>
  readings$.pipe(scan(peak, 0))

export const peakAtClose = (readings$: Observable<number>) =>
  readings$.pipe(reduce(peak, 0))

// Create the chosen workflow once and connect both displays to its result.
export const shareReadings = (readings$: Observable<number>) =>
  readings$.pipe(share(), pairwise())

export const sharePairs = (readings$: Observable<number>) =>
  readings$.pipe(pairwise(), share())
