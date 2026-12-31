import { elementAt, findIndex, map, reduce, toArray, type Observable } from 'rxjs'

// A hit decides membership immediately. Only completion can establish absence.
export const member = (source$: Observable<number>, target: number) =>
  source$.pipe(findIndex(x => x === target), map(i => i >= 0))

// The accumulator may already be true while the subscriber is still waiting.
export const memberByReduction = (source$: Observable<number>, target: number) =>
  source$.pipe(reduce((seen, x) => seen || x === target, false))

// Use a nonnegative integer index. A short, completed sequence gives null.
export const at = (source$: Observable<number>, index: number) =>
  source$.pipe(elementAt(index, null))

const numericSort = (xs: readonly number[]) => [...xs].sort((a, b) => a - b)

export const sorted = (source$: Observable<number>) =>
  source$.pipe(toArray(), map(numericSort))
