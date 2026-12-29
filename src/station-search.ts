import {
  debounceTime, filter, map, mergeMap, switchMap, take, throttleTime, timer,
  type Observable
} from 'rxjs'

export type Lookup = (query: string) => Observable<string>

// Each subscription starts a fresh timer. A reply carries the query it answers.
// Only the latency for "Ber" changes between chapters 1 and 4.
export const lookupAfter = (berMs: number): Lookup => query =>
  timer(query === 'Ber' ? berMs : 50).pipe(map(() => query))

// 1. Every admitted lookup may deliver its reply.
export const allowOverlap = (input$: Observable<string>, lookup: Lookup) =>
  input$.pipe(debounceTime(100), mergeMap(lookup))

// 2. What does "first two" count?
const trim = (text: string) => text.trim()
const longEnough = (query: string) => query.length >= 2

export const firstTwoMatches = (input$: Observable<string>) =>
  input$.pipe(map(trim), filter(longEnough), take(2))

export const matchesAmongFirstTwo = (input$: Observable<string>) =>
  input$.pipe(map(trim), take(2), filter(longEnough))

// 3. Let the latest edit through after silence, or the first after a gate opens.
export const afterSilence = (input$: Observable<string>) =>
  input$.pipe(debounceTime(100))

export const firstInWindow = (input$: Observable<string>) =>
  input$.pipe(throttleTime(100))

// 4. Which event invalidates the previous answer?
// Chapter 4 uses 100 ms. Our Third Step changes the wait to 300 ms.
export const latestAfterSilence = (input$: Observable<string>, lookup: Lookup, quietMs = 100) =>
  input$.pipe(debounceTime(quietMs), switchMap(lookup))

export const latestOnEdit = (input$: Observable<string>, lookup: Lookup, quietMs = 100) =>
  input$.pipe(
    switchMap(query =>
      timer(quietMs).pipe(switchMap(() => lookup(query)))
    )
  )
