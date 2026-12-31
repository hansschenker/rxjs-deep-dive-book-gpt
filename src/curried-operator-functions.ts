import { scan as rxScan, share, take, type Observable, type OperatorFunction } from 'rxjs'

// The teaching subset keeps the state and input in the same type. The full
// rxjs-curried package also supports changing types and other operator families.
export type Update<T> = (state: T, value: T, index: number) => T
export const sum = (state: number, value: number) => state + value

const seeded = <T,>(update: Update<T>) =>
  (seed: T): OperatorFunction<T, T> => rxScan(update, seed)

const unseeded = <T,>(update: Update<T>): OperatorFunction<T, T> =>
  rxScan(update)

function select(count: 1): typeof unseeded
function select(count: 2): typeof seeded
function select(count: number) {
  if (count === 1) return unseeded
  if (count === 2) return seeded
  throw new RangeError('scan takes one or two settings')
}

export const stagedScan = Object.assign(seeded, { at: select })

// One call supplies every setting. A present undefined is still a seed.
export function scan<T>(update: Update<T>, ...settings: [] | [seed: T]): OperatorFunction<T, T> {
  return settings.length === 0
    ? stagedScan.at(1)(update)
    : stagedScan(update)(settings[0])
}

export const totalsFrom = stagedScan(sum)

export type Style = 'one call' | 'strict'
export type Scope = 'per reader' | 'per connection'

// With zero settings the strict form is source-ready. take already accepts
// one setting, so its call has the same spelling in the two styles.
const stagedShare = <T,>(source$: Observable<T>) => share<T>()(source$)

export function firstTwo<T>(source$: Observable<T>, style: Style, scope: Scope): Observable<T> {
  const distribute = style === 'strict' ? stagedShare<T> : share<T>()
  const limit = take<T>(2)
  return scope === 'per reader'
    ? source$.pipe(distribute, limit)
    : source$.pipe(limit, distribute)
}
