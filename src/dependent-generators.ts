import {
  concatAll, concatMap, exhaustMap, interval, map, mergeMap, range, switchMap,
  tap, zipWith, type Observable, type OperatorFunction
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

export type Pair = readonly [number, number]

// For x in 1..3 the inclusive interval x..3 contains 3 - x + 1 values.
export const generatePairs = (x: number): Observable<Pair> =>
  range(x, 4 - x).pipe(map(y => [x, y] as const))

export const branches$: Observable<Observable<Pair>> = range(1, 3).pipe(map(generatePairs))
export const pairs$ = branches$.pipe(concatAll())
export const orderedPairs$ = range(1, 3).pipe(concatMap(generatePairs))

type Generator = (x: number) => Observable<Pair>
type Policy = (generate: Generator) => OperatorFunction<number, Pair>

// The last row lets us observe when projection happens in the two ordered forms.
export const policies = {
  concatMap: generate => concatMap(generate),
  mergeMap: generate => mergeMap(generate),
  switchMap: generate => switchMap(generate),
  exhaustMap: generate => exhaustMap(generate),
  mapThenConcatAll: generate => source$ => source$.pipe(map(generate), concatAll())
} satisfies Record<string, Policy>

type Timed<T> = [ms: number, value: T]

export function tracePairs(policy: keyof typeof policies, leaveAt?: number) {
  const clock = new TestScheduler(() => {})
  const projected: Timed<number>[] = []
  const connected: Timed<number>[] = []
  const closed: Timed<number>[] = []
  const received: Timed<Pair>[] = []
  let completedAt: number | undefined

  clock.run(({ cold }) => {
    const inputs$ = cold('a 14ms b 16ms c|', { a: 1, b: 2, c: 3 })
    const pacedPairs: Generator = x => {
      projected.push([clock.now(), x])
      // Pair each result with one tick of this Branch's private clock.
      return generatePairs(x).pipe(
        zipWith(interval(10, clock)),
        map(([pair]) => pair),
        tap({
          subscribe: () => connected.push([clock.now(), x]),
          finalize: () => closed.push([clock.now(), x])
        })
      )
    }
    const reader = inputs$.pipe(policies[policy](pacedPairs)).subscribe({
      next: pair => received.push([clock.now(), pair]),
      complete: () => { completedAt = clock.now() }
    })
    if (leaveAt !== undefined) clock.schedule(() => reader.unsubscribe(), leaveAt)
  })
  return { projected, connected, closed, received, completedAt }
}
