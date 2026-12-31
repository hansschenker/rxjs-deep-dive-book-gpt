import {
  asyncScheduler, debounceTime, distinctUntilChanged, pipe, scan, startWith,
  switchMap, takeUntil, throttleTime,
  type Observable, type OperatorFunction
} from 'rxjs'
import { replayKeepConnected, replayWhileObserved } from './configuration-composition.js'

// 1. A pure function interprets one station action.
export type Action = 'enter' | 'leave' | 'reset'
export type Model = number

export function update(state: Model, action: Action): Model {
  switch (action) {
    case 'enter': return state + 1
    case 'leave': return Math.max(0, state - 1)
    case 'reset': return 0
  }
}

// 2. Functions return settings. They create neither timers nor subscriptions.
const leading = (enabled: boolean) => ({ leading: enabled })
const trailing = (enabled: boolean) => ({ trailing: enabled })

// 3. Decide the policy now. Leave the duration or initial model open.
export const throttleWith = (edges: Readonly<{ leading: boolean, trailing: boolean }>) =>
  (milliseconds: number) => <T,>(source$: Observable<T>) =>
    source$.pipe(throttleTime(milliseconds, asyncScheduler, edges))

const accumulateWith = (rule: typeof update) => (opening: Model): OperatorFunction<Action, Model> =>
  pipe(scan(rule, opening), startWith(opening))

// 4. Each name fixes a decision. The remaining arguments vary by application.
export const throttleLeading = throttleWith({ ...leading(true), ...trailing(false) })
export const throttleTrailing = throttleWith({ ...leading(false), ...trailing(true) })
export const throttleLeadingAndTrailing = throttleWith({ ...leading(true), ...trailing(true) })
export const accumulateState = accumulateWith(update)
export const suppressUnchanged = () => <T,>(source$: Observable<T>) =>
  source$.pipe(distinctUntilChanged())
export const waitForSilence = (milliseconds: number) => <T,>(source$: Observable<T>) =>
  source$.pipe(debounceTime(milliseconds))

export type Lookup<R> = (term: string) => Observable<R>
export const latestWith = <R,>(lookup: Lookup<R>) =>
  (): OperatorFunction<string, R> => switchMap(lookup)

// 5. Compose descriptions. The caller supplies inputs and owns subscriptions.
export function stationState(actions$: Observable<Action>, initialModel: Model = 0) {
  const state$ = actions$.pipe(
    accumulateState(initialModel),
    suppressUnchanged(),
    replayWhileObserved(1)
  )
  return state$
}

export function sessionHistory<T>(messages$: Observable<T>, sessionClosed$: Observable<unknown>) {
  const history$ = messages$.pipe(
    takeUntil(sessionClosed$),
    replayKeepConnected(10)
  )
  return history$
}

export const stationSearch = <R,>(lookup: Lookup<R>) => {
  const searchLatest = latestWith(lookup)
  return (searchTerms$: Observable<string>) => {
    const searchResults$ = searchTerms$.pipe(
      waitForSilence(300),
      suppressUnchanged(),
      searchLatest(),
      replayWhileObserved(1)
    )
    return searchResults$
  }
}
