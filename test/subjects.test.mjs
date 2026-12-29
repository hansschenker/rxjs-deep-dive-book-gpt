import test from 'node:test'
import assert from 'node:assert/strict'
import { AsyncSubject, ReplaySubject, Subject } from 'rxjs'
import { channels, traceChannel, traceFirstAndLast } from '../dist/subjects.js'

const end = 'complete'
const live = [42, 4711, end]

// Each row predicts all notifications for the three readers independently.
for (const [name, apple, banana, cranberry] of [
  ['Subject', [42], live, [end]],
  ['BehaviorSubject(2013)', [2013, 42], [2013, ...live], [end]],
  ['ReplaySubject(2)', [42], live, live],
  ['ReplaySubject(1)', [42], live, [4711, end]],
  ['AsyncSubject', [], [4711, end], [4711, end]]
]) {
  test(name + ' · Apple leaves after 42 and Cranberry joins after completion', () => {
    const trace = traceChannel(channels[name])
    assert.deepEqual(trace.apple, apple)
    assert.deepEqual(trace.banana, banana)
    assert.deepEqual(trace.cranberry, cranberry)
  })
}

test('Move Cranberry one step earlier · distinguish current, buffered and final', () => {
  for (const [name, onArrival, fullLog] of [
    ['Subject', [], [end]],
    ['BehaviorSubject(2013)', [4711], [4711, end]],
    ['ReplaySubject(2)', [42, 4711], live],
    ['ReplaySubject(1)', [4711], [4711, end]],
    ['AsyncSubject', [], [4711, end]]
  ]) {
    const trace = traceChannel(channels[name], 'before')
    assert.deepEqual(trace.beforeEnd.cranberry, onArrival, name)
    assert.deepEqual(trace.cranberry, fullLog, name)
    if (name === 'AsyncSubject') assert.deepEqual(trace.beforeEnd.banana, [])
  }
})

test('Failure · a replayed value survives, an unconfirmed final value never arrives', () => {
  for (const arrival of ['before', 'after']) {
    const final = traceChannel(channels.AsyncSubject, arrival, 'error')
    assert.deepEqual(final.banana, ['error'])
    assert.deepEqual(final.cranberry, ['error'])
    assert.deepEqual(traceChannel(() => new ReplaySubject(1), arrival, 'error').cranberry,
      [4711, 'error'])
    assert.deepEqual(traceChannel(() => new Subject(), arrival, 'error').cranberry, ['error'])
  }
  assert.deepEqual(traceChannel(channels['BehaviorSubject(2013)'], 'after', 'error').cranberry,
    ['error'])
})

test('An empty AsyncSubject completes without inventing a result for either reader', () => {
  const channel = new AsyncSubject()
  const log = []
  const listen = () => channel.subscribe({
    next: n => log.push(n),
    complete: () => log.push(end)
  })
  listen()
  channel.complete()
  listen()
  assert.deepEqual(log, [end, end])
})

test('The first Promise resolution wins. AsyncSubject keeps the last candidate until completion', async () => {
  const { promise, resolve } = Promise.withResolvers()
  const channel = new AsyncSubject()
  const log = []
  promise.then(n => log.push('promise ' + n))
  channel.subscribe(n => log.push('subject ' + n))
  for (const n of [42, 4711]) {
    resolve(n)
    channel.next(n)
  }
  assert.deepEqual(log, [])
  channel.complete()
  assert.deepEqual(log, ['subject 4711'])
  await promise
  assert.deepEqual(log, ['subject 4711', 'promise 42'])
})

test('Synchronous first and last · identical answers can hide two starts', () => {
  assert.deepEqual(traceFirstAndLast('share'), { starts: 2, values: [42, 4711] })
  assert.deepEqual(traceFirstAndLast('connect'), { starts: 1, values: [42, 4711] })
})
