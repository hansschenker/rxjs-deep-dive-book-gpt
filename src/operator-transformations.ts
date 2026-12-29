import { map, pairwise, reduce, sample, sampleTime, scan, share, type Observable } from 'rxjs'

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

// Both timing rules observe the same station. Each pair of displays shares its trigger.
export const stationDisplays = (readings$: Observable<number>, requests$: Observable<unknown>) => {
  const station$ = readings$.pipe(share())
  const periodic$ = station$.pipe(sampleTime(20), share())
  const requested$ = station$.pipe(sample(requests$), share())

  const markUpdate = () => 'Updated'
  const showCount = (n: number) => String(n)

  return {
    periodicNotice$: periodic$.pipe(map(markUpdate)),
    periodicCount$: periodic$.pipe(map(showCount)),
    requestedNotice$: requested$.pipe(map(markUpdate)),
    requestedCount$: requested$.pipe(map(showCount))
  }
}
