import {
  bufferCount, concatAll, forkJoin, from, map, mergeAll, race,
  type Observable
} from 'rxjs'

// Chapter 1. Give each policy the same nonempty list of on-demand lookups.
type Lookups<T> = Observable<T>[]

export const coordinate = {
  forkJoin: <T>(lookups: Lookups<T>) => forkJoin(lookups),
  race: <T>(lookups: Lookups<T>) => race(lookups),
  mergeAll: <T>(lookups: Lookups<T>) => from(lookups).pipe(mergeAll()),
  concatAll: <T>(lookups: Lookups<T>) => from(lookups).pipe(concatAll())
}

// Constructing a lookup must leave the work for subscription.
// Each successful lookup returns one value and completes.
export const loadInBatches = <User, Result>(
  users: readonly User[],
  loadUserWithFriends: (user: User) => Observable<Result>
) =>
  from(users).pipe(
    bufferCount(5),
    map(batch => forkJoin(batch.map(loadUserWithFriends))),
    concatAll()
  )
