import {
  catchError, concatMap, defer, exhaustMap, map, mergeMap, of, scan,
  shareReplay, startWith, switchMap, type Observable
} from 'rxjs'
import type { Lookup } from './station-search.js'

// Level 2. The same request sequence and on-demand lookup go into every row.
type Workflow = (requests$: Observable<string>, lookup: Lookup) => Observable<string>

export const workflows = {
  mergeMap:   (requests$, lookup) => requests$.pipe(mergeMap(lookup)),
  switchMap:  (requests$, lookup) => requests$.pipe(switchMap(lookup)),
  concatMap:  (requests$, lookup) => requests$.pipe(concatMap(lookup)),
  exhaustMap: (requests$, lookup) => requests$.pipe(exhaustMap(lookup))
} satisfies Record<string, Workflow>

// Level 3. One request produces a list of matching stations or an error.
type Stations = readonly string[]
export type Search = (query: string) => Observable<Stations>
export type Model = Readonly<{
  query: string
  phase: 'idle' | 'loading' | 'ready' | 'failed'
  stations: Stations
}>
type Action =
  | { type: 'loading', query: string }
  | { type: 'ready', stations: Stations }
  | { type: 'failed' }

const initialModel: Model = { query: '', phase: 'idle', stations: [] }

export function update(model: Model, action: Action): Model {
  switch (action.type) {
    case 'loading': return { phase: 'loading', query: action.query, stations: [] }
    case 'ready': return { ...model, phase: 'ready', stations: action.stations }
    case 'failed': return { ...model, phase: 'failed', stations: [] }
  }
}

const ready = (stations: Stations): Action => ({ type: 'ready', stations })
const failed = (): Observable<Action> => of({ type: 'failed' })
const readStations = (model: Model) => model.stations
const countStations = (model: Model) => model.stations.length

export function createStationFinder(requests$: Observable<string>, search: Search) {
  // Each Branch owns its loading action, lookup and recovery.
  const load = (query: string) => defer(() => search(query)).pipe(
    map(ready),
    catchError(failed),
    startWith<Action>({ type: 'loading', query })
  )

  const model$ = requests$.pipe(
    switchMap(load),
    scan(update, initialModel),
    startWith(initialModel),
    shareReplay({ bufferSize: 1, refCount: true })
  )

  const list$ = model$.pipe(map(readStations))
  const count$ = model$.pipe(map(countStations))

  return { model$, list$, count$ }
}
