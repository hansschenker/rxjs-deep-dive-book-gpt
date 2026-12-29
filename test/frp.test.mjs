import test from 'node:test'
import assert from 'node:assert/strict'
import {
  AsyncSubject, EMPTY, NEVER, EmptyError, TimeoutError, catchError, concatMap, distinctUntilChanged, exhaustMap,
  firstValueFrom, lastValueFrom, map, mergeMap, startWith, switchMap, timeout, withLatestFrom
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import {
  bikeCount, canRide, countAlternatives, createBoard, fallbackTo, latestCount, totalBalance, updateBikes
} from '../dist/frp.js'

const run = scenario =>
  new TestScheduler((actual, expected) => assert.deepEqual(actual, expected)).run(scenario)
const actions = { b: 'borrow', r: 'return' }
const answer = { n: false, y: true }

test('8 · The Scala worksheet total follows both current balances', () => run(({
  hot, expectObservable
}) => {
  const a$ = hot('-a-b-----|', { a: 0, b: 20 })
  const b$ = hot('--a--c-d-|', { a: 0, c: 30, d: 20 })
  expectObservable(totalBalance(a$, b$)).toBe('--ab-c-d-|', { a: 0, b: 20, c: 50, d: 40 })
}))

test('8 · Borrow and return stay within all four possible station counts', () => {
  for (const bikes of [0, 1, 2, 3]) {
    assert.equal(updateBikes(bikes, 'borrow'), bikes ? bikes - 1 : 0)
    assert.equal(updateBikes(bikes, 'return'), bikes === 3 ? 3 : bikes + 1)
  }
  assert.equal(canRide(2, 3), false)
  assert.equal(canRide(2, 2), true)
})

test('8 · The opening count is visible before the first action', () => run(({
  hot, expectObservable
}) => {
  const events$ = hot('--b-r-r-r-b-|', actions)
  expectObservable(bikeCount(events$)).toBe('a-c-a-d-d-a-|', { a: 2, c: 1, d: 3 })
}))

test('8 · A group change alone can change the answer. Sampling on bike events misses it', () => run(({
  hot, expectObservable
}) => {
  const group$ = hot('---t---', { t: 2 })
  const sampled$ = bikeCount(NEVER).pipe(
    withLatestFrom(group$.pipe(startWith(3))),
    map(([bikes, riders]) => canRide(bikes, riders)),
    distinctUntilChanged()
  )
  expectObservable(createBoard(NEVER, group$), '------!').toBe('n--y', answer)
  expectObservable(sampled$, '------!').toBe('n', answer)
}))

test('8 · Two views share input connections. Only the phone sees the return at 30 ms', () => run(({
  hot, expectObservable, expectSubscriptions
}) => {
  const input$ = hot('20ms b 9ms r 9ms r', actions)
  const group$ = hot('10ms t', { t: 2 })
  const board$ = createBoard(input$, group$)
  expectObservable(board$, '^ 24ms !').toBe('n 9ms y 9ms n', answer)
  expectObservable(board$, '15ms ^ 34ms !').toBe('15ms y 4ms n 9ms y', answer)
  expectSubscriptions(input$.subscriptions).toBe('^ 49ms !')
  expectSubscriptions(group$.subscriptions).toBe('^ 49ms !')
}))

test('8 · Reopening after the last reader leaves starts a fresh simulation', () => run(({
  hot, expectObservable, expectSubscriptions
}) => {
  const input$ = hot('--r---b-----', actions)
  const board$ = createBoard(input$, NEVER)
  expectObservable(board$, '^---!').toBe('n-y', answer)
  expectObservable(board$, '--------^--!').toBe('--------n', answer)
  expectSubscriptions(input$.subscriptions).toBe(['^---!', '--------^--!'])
}))

test('8 · Quiet output still remembers the third bike', () => run(({
  hot, expectObservable
}) => {
  const input$ = hot('---r-b-b-|', actions)
  const group$ = hot('-t------|', { t: 2 })
  expectObservable(createBoard(input$, group$)).toBe('ny-----n-|', answer)
}))

const unexpectedRead = () => assert.fail('This lookup must not start')
// Give timeouts a stable label for the virtual clock while checking their origin.
const labelTimeout = catchError(error => {
  if (error instanceof TimeoutError) throw error.info.meta
  throw error
})

test('8 · On success, calculate now or read reservations. Both recovery rules pass through 3', () =>
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const report$ = cold('10ms (n|)', { n: 3 })
    const reservations$ = cold('20ms (r|)', { r: 1 })
    const cases = countAlternatives(report$, () => reservations$, 2, unexpectedRead)
    expectObservable(cases.map).toBe('10ms (a|)', { a: 2 })
    expectObservable(cases.flatMap).toBe('30ms (a|)', { a: 2 })
    expectObservable(cases.recover).toBe('10ms (n|)', { n: 3 })
    expectObservable(cases.recoverWith).toBe('10ms (n|)', { n: 3 })
    expectSubscriptions(reservations$.subscriptions).toBe('10ms ^ 19ms !')
  })
)

test('8 · On timeout, use the cache now or wait for the backup. Both projections pass the error', () =>
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const late$ = cold('40ms (n|)', { n: 3 })
    const report$ = late$.pipe(timeout({ first: 10, meta: 'primary' }))
    const backup$ = cold('20ms (b|)', { b: 2 })
    const cases = countAlternatives(report$, unexpectedRead, 2, () => backup$)
    expectObservable(cases.map.pipe(labelTimeout)).toBe('10ms #', {}, 'primary')
    expectObservable(cases.flatMap.pipe(labelTimeout)).toBe('10ms #', {}, 'primary')
    expectObservable(cases.recover).toBe('10ms (c|)', { c: 2 })
    expectObservable(cases.recoverWith).toBe('30ms (b|)', { b: 2 })
    expectSubscriptions(late$.subscriptions).toBe(Array(4).fill('^ 9ms !'))
    expectSubscriptions(backup$.subscriptions).toBe('10ms ^ 19ms !')
  })
)

test('8 · A nonmatching error keeps its identity and starts no recovery', () => {
  const invalid = new TypeError('Invalid count')
  const errors = []
  run(({ cold }) => {
    const cases = countAlternatives(cold('10ms #', {}, invalid), unexpectedRead, 2, unexpectedRead)
    for (const result$ of [cases.recover, cases.recoverWith]) {
      result$.subscribe({ error: err => errors.push(err) })
    }
  })
  assert.equal(errors.length, 2)
  for (const err of errors) assert.equal(err, invalid)
})

test('8 · Even a second timeout escapes the original recovery handler', () =>
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const report$ = NEVER.pipe(timeout({ first: 10, meta: 'primary' }))
    const backup$ = cold('40ms (b|)', { b: 2 })
    const readBackup = () => backup$.pipe(timeout({ first: 20, meta: 'backup' }))
    const cases = countAlternatives(report$, unexpectedRead, 2, readBackup)
    expectObservable(cases.recoverWith.pipe(labelTimeout)).toBe('30ms #', {}, 'backup')
    expectSubscriptions(backup$.subscriptions).toBe('10ms ^ 19ms !')
  })
)

test('8 · A replacement follows earlier counts without retracting them', () =>
  run(({ cold, expectObservable }) => {
    const report$ = cold('5ms n', { n: 3 }).pipe(timeout({ first: 10, each: 5 }))
    const cases = countAlternatives(report$, unexpectedRead, 2, () => cold('20ms (b|)', { b: 1 }))
    expectObservable(cases.recover).toBe('5ms n 4ms (c|)', { n: 3, c: 2 })
    expectObservable(cases.recoverWith).toBe('5ms n 24ms (b|)', { n: 3, b: 1 })
  })
)

test('8 · Leaving while the backup is running closes it without a reply', () =>
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const report$ = NEVER.pipe(timeout({ first: 10 }))
    const backup$ = cold('20ms (b|)', { b: 2 })
    const cases = countAlternatives(report$, unexpectedRead, 2, () => backup$)
    expectObservable(cases.recoverWith, '15ms !').toBe('')
    expectSubscriptions(backup$.subscriptions).toBe('10ms ^ 4ms !')
  })
)

test('8 · A successful primary leaves the fallback factory untouched', () =>
  run(({ cold, expectObservable }) => {
    expectObservable(fallbackTo(cold('10ms (n|)'), unexpectedRead)).toBe('10ms (n|)')
  })
)

test('8 · The fallback starts on the primary error and can supply the answer', () =>
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const backup$ = cold('20ms (n|)', { n: 2 })
    const result$ = fallbackTo(cold('10ms #'), () => backup$)
    expectObservable(result$).toBe('30ms (n|)', { n: 2 })
    expectSubscriptions(backup$.subscriptions).toBe('10ms ^ 19ms !')
  })
)

test('8 · After two failures, report the exact primary error once without retrying', () => {
  const first = new Error('Station offline')
  const second = new Error('Backup unavailable')
  const clock = new TestScheduler(assert.deepEqual)
  const errors = []
  clock.run(({ cold, expectSubscriptions }) => {
    const primary$ = cold('10ms #', {}, first)
    const backup$ = cold('20ms #', {}, second)
    fallbackTo(primary$, () => backup$).subscribe({
      error: cause => errors.push({ cause, time: clock.now() })
    })
    expectSubscriptions(primary$.subscriptions).toBe('^ 9ms !')
    expectSubscriptions(backup$.subscriptions).toBe('10ms ^ 19ms !')
  })
  assert.equal(errors.length, 1)
  assert.equal(errors[0].time, 30)
  assert.equal(errors[0].cause, first)
})

test('8 · A backup that has already answered cannot win while the primary is pending', () => {
  const clock = new TestScheduler(assert.deepEqual)
  clock.run(({ cold, expectObservable }) => {
    const backup = new AsyncSubject()
    clock.schedule(() => {
      backup.next(2)
      backup.complete()
    }, 5)
    const primary$ = cold('10ms (n|)', { n: 3 })
    expectObservable(fallbackTo(primary$, () => backup)).toBe('10ms (n|)', { n: 3 })
    expectObservable(fallbackTo(cold('10ms #'), () => backup)).toBe('10ms (b|)', { b: 2 })
  })
})

test('8 · Empty completion does not select the backup', () =>
  run(({ cold, expectObservable }) => {
    expectObservable(fallbackTo(cold('10ms |'), unexpectedRead)).toBe('10ms |')
  })
)

test('8 · The backup begins only when the primary fails', () => run(({
  cold, hot, expectObservable, expectSubscriptions
}) => {
  const primary$ = cold('10ms #')
  const backup$ = cold('20ms (n|)', { n: 2 })
  const result$ = latestCount(hot('a 39ms |', { a: 'Bern' }), () => primary$, () => backup$)
  expectObservable(result$).toBe('30ms b 9ms |', { b: { station: 'Bern', bikes: 2 } })
  expectSubscriptions(primary$.subscriptions).toBe('^ 9ms !')
  expectSubscriptions(backup$.subscriptions).toBe('10ms ^ 19ms !')
}))

test('8 · A new selection releases the previous backup and uses the new primary', () => run(({
  cold, hot, expectObservable, expectSubscriptions
}) => {
  const selected$ = hot('a 14ms b 24ms |', { a: 'Bern', b: 'Basel' })
  const bern$ = cold('10ms #')
  const basel$ = cold('5ms (n|)', { n: 3 })
  const spare$ = cold('20ms (n|)', { n: 2 })
  const result$ = latestCount(selected$, s => s === 'Bern' ? bern$ : basel$, () => spare$)
  expectObservable(result$).toBe('20ms b 19ms |', { b: { station: 'Basel', bikes: 3 } })
  expectSubscriptions(bern$.subscriptions).toBe('^ 9ms !')
  expectSubscriptions(spare$.subscriptions).toBe('10ms ^ 4ms !')
  expectSubscriptions(basel$.subscriptions).toBe('15ms ^ 4ms !')
}))

test('8 · A second failure reaches the reader and ends this workflow', () => run(({
  cold, hot, expectObservable, expectSubscriptions
}) => {
  const selected$ = hot('a------b', { a: 'Bern', b: 'Basel' })
  const result$ = latestCount(selected$, () => cold('--#'), () => cold('--#', {}, 'backup failed'))
  expectObservable(result$).toBe('----#', {}, 'backup failed')
  expectSubscriptions(selected$.subscriptions).toBe('^---!')
}))

test('8 · Two readers of one Promise get the same outcome even after a late rejection attempt', async () => {
  const { promise, resolve, reject } = Promise.withResolvers()
  const firstReader = promise.then(count => count)
  resolve(2)
  reject(new Error('Refresh failed'))
  assert.equal(await firstReader, 2)
  assert.equal(await promise, 2)
})

// Read the same recording three ways. The virtual clock governs the notifications
// and subscription intervals. Await native Promise outcomes outside the clock.
const readBern = (recording, failure) => run(({ cold, expectObservable, expectSubscriptions }) => {
  const counts = { c: 2, r: 1 }
  const bern$ = cold(recording, counts, failure)
  const first = firstValueFrom(bern$)
  const last = lastValueFrom(bern$)
  expectObservable(bern$).toBe(failure ? '10ms c 19ms #' : '10ms c 19ms (r|)', counts, failure)
  expectSubscriptions(bern$.subscriptions).toBe(['^ 9ms !', '^ 29ms !', '^ 29ms !'])
  return Promise.allSettled([first, last])
})

test('8 · First and final counts answer different questions when Bern updates', async () => {
  assert.deepEqual(await readBern('10ms c 19ms (r|)'), [
    { status: 'fulfilled', value: 2 },
    { status: 'fulfilled', value: 1 }
  ])
})

test('8 · A failed refresh rejects only the request for a final count', async () => {
  const failure = new Error('Refresh failed')
  const [first, last] = await readBern('10ms c 19ms #', failure)
  assert.deepEqual(first, { status: 'fulfilled', value: 2 })
  assert.equal(last.status, 'rejected')
  assert.equal(last.reason, failure)
})

test('8 · An empty sequence has neither a first nor a final count', async () => {
  await assert.rejects(firstValueFrom(EMPTY), EmptyError)
  await assert.rejects(lastValueFrom(EMPTY), EmptyError)
})

// Identical board values can conceal different connection lifetimes.
const choices = [
  [concatMap,   '10ms x 24ms (y|)', '^ 29ms !', '30ms ^ 4ms !'],
  [mergeMap,    '10ms x 9ms y 9ms |', '^ 29ms !', '15ms ^ 4ms !'],
  [switchMap,   '10ms x 9ms (y|)', '^ 14ms !', '15ms ^ 4ms !'],
  [exhaustMap,  '10ms x 19ms |', '^ 29ms !', []]
]

for (const [policy, replies, bernConnection, baselConnection] of choices) {
  test('8 · ' + policy.name + ' when Basel arrives after a cached count', () => run(({
    cold, expectObservable, expectSubscriptions
  }) => {
    const stations$ = cold('a 14ms b|', { a: 'Bern', b: 'Basel' })
    const bern$ = cold('10ms x 19ms |', { x: 2 })
    const basel$ = cold('5ms (y|)', { y: 3 })
    const result$ = stations$.pipe(policy(station => station === 'Bern' ? bern$ : basel$))
    expectObservable(result$).toBe(replies, { x: 2, y: 3 })
    expectSubscriptions(bern$.subscriptions).toBe(bernConnection)
    expectSubscriptions(basel$.subscriptions).toBe(baselConnection)
  }))
}

test('8 · A count followed by failure leaves the queued lookup unstarted', () => run(({
  cold, expectObservable, expectSubscriptions
}) => {
  const bern$ = cold('10ms x 19ms #', { x: 2 }, 'offline')
  const basel$ = cold('5ms (y|)', { y: 3 })
  const result$ = cold('a 14ms b|').pipe(concatMap(id => id === 'a' ? bern$ : basel$))
  expectObservable(result$).toBe('10ms x 19ms #', { x: 2 }, 'offline')
  expectSubscriptions(basel$.subscriptions).toBe([])
}))
