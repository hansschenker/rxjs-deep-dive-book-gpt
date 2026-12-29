import { test } from 'node:test'
import assert from 'node:assert/strict'
import { getEventListeners } from 'node:events'
import { finalize, firstValueFrom, from, map, mergeMap, of, tap } from 'rxjs'
import { firstStation, stationSources } from '../dist/station-sources.js'

function setup() {
  const button = new EventTarget()
  const voices = []
  const tickets = []
  const sources = stationSources(
    button,
    done => voices.push(done),
    () => new Promise((resolve, reject) => tickets.push({ resolve, reject }))
  )
  const choice$ = firstStation(...sources)
  const connect = () => {
    const received = []
    const subscription = choice$.subscribe({
      next: value => received.push(value),
      error: err => received.push(err),
      complete: () => received.push('complete')
    })
    return { received, subscription }
  }
  const click = () => button.dispatchEvent(new Event('click'))
  const listeners = () => getEventListeners(button, 'click').length
  return { voices, tickets, connect, click, listeners }
}

test('3 · The three descriptions can be composed before any native work starts', async () => {
  const s = setup()
  assert.deepEqual([s.listeners(), s.voices.length, s.tickets.length], [0, 0, 0])
  s.click()
  const { received } = s.connect()
  assert.deepEqual([s.listeners(), s.voices.length, s.tickets.length], [1, 1, 1])
  s.voices[0]('   ')
  assert.deepEqual(received, [])
  s.click()
  assert.deepEqual(received, ['Bern', 'complete'])
  assert.equal(s.listeners(), 0)
  s.tickets[0].resolve('Basel')
  await Promise.resolve()
  s.click()
  assert.deepEqual(received, ['Bern', 'complete'])
})

test('3 · A one-shot callback can win. An empty candidate never wins', async () => {
  const s = setup()
  const { received } = s.connect()
  s.tickets[0].resolve('   ')
  await Promise.resolve()
  assert.deepEqual(received, [])
  s.voices[0]('  Zürich  ')
  assert.deepEqual(received, ['Zürich', 'complete'])
  assert.equal(s.listeners(), 0)
})

test('3 · A Promise can win. Later speech has no effect', async () => {
  const s = setup()
  const { received } = s.connect()
  s.tickets[0].resolve(' Basel ')
  assert.deepEqual(received, [])
  await Promise.resolve()
  s.voices[0]('Zürich')
  assert.deepEqual(received, ['Basel', 'complete'])
  assert.equal(s.listeners(), 0)
})

test('3 · An error before the first choice closes the workflow', async () => {
  const s = setup()
  const { received } = s.connect()
  const error = new Error('Unreadable ticket')
  s.tickets[0].reject(error)
  await Promise.resolve()
  assert.deepEqual(received, [error])
  assert.equal(s.listeners(), 0)
})

test('3 · Two subscriptions own separate work and one can leave silently', async () => {
  const s = setup()
  const a = s.connect()
  const b = s.connect()
  assert.deepEqual([s.listeners(), s.voices.length, s.tickets.length], [2, 2, 2])
  a.subscription.unsubscribe()
  assert.equal(s.listeners(), 1)
  s.voices[0]('Biel')
  s.tickets[0].resolve('Basel')
  await Promise.resolve()
  assert.deepEqual(a.received, [])
  assert.deepEqual(b.received, [])
  s.click()
  assert.deepEqual(b.received, ['Bern', 'complete'])
  assert.equal(s.listeners(), 0)
})

test('3 · An existing Promise represents the same work for both subscribers', async () => {
  let reads = 0
  const readTicket = async () => ++reads
  const existing$ = from(readTicket())
  assert.equal(reads, 1)
  assert.equal(await firstValueFrom(existing$), 1)
  assert.equal(await firstValueFrom(existing$), 1)
  assert.equal(reads, 1)
})

test('3 · The same rule works over other sources and can itself be an input', async () => {
  const noChoice$ = firstStation(of('   '))
  assert.equal(await firstValueFrom(firstStation(noChoice$, of(' Thun '))), 'Thun')
})

test('3 · Awaiting the same station can hide two different first values', async () => {
  const { promise, resolve } = Promise.withResolvers()
  const lifted = []
  const adapted = []
  const record = log => source$ => firstValueFrom(source$.pipe(
    tap(value => log.push(value)),
    finalize(() => log.push('closed'))
  ))

  const ticket = record(lifted)(of(promise))
  const station = record(adapted)(from(promise))
  assert.equal(lifted[0], promise)
  assert.deepEqual(lifted, [promise, 'closed'])
  assert.deepEqual(adapted, [])

  resolve('Bern')
  assert.deepEqual(await Promise.all([ticket, station]), ['Bern', 'Bern'])
  assert.deepEqual(adapted, ['Bern', 'closed'])
})

test('3 · The first ticket and the first destination can be different', async () => {
  const a = Promise.withResolvers()
  const b = Promise.withResolvers()
  const ids$ = of('A', 'B')
  const read = id => id === 'A' ? a.promise : b.promise
  const mapped = []
  const merged = []
  const firstTicket = firstValueFrom(ids$.pipe(
    tap(id => mapped.push(id)), map(read)
  ))
  const firstDestination = firstValueFrom(ids$.pipe(
    tap(id => merged.push(id)), mergeMap(read)
  ))
  assert.deepEqual(mapped, ['A'])
  assert.deepEqual(merged, ['A', 'B'])

  b.resolve('Basel')
  assert.equal(await firstDestination, 'Basel')
  a.resolve('Bern')
  assert.equal(await firstTicket, 'Bern')
})

test('3 · Only the adapted ticket sends a rejection through the Observable error channel', async () => {
  const { promise, reject } = Promise.withResolvers()
  const errors = []
  const observe = (label, source$) => firstValueFrom(source$.pipe(
    tap({ error: reason => errors.push([label, reason]) })
  ))
  const reason = new Error('Unreadable ticket')
  const lifted = assert.rejects(observe('of', of(promise)), err => err === reason)
  const adapted = assert.rejects(observe('from', from(promise)), err => err === reason)
  reject(reason)
  await Promise.all([lifted, adapted])
  assert.deepEqual(errors, [['from', reason]])
})
