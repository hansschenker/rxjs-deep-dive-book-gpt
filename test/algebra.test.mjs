import test from 'node:test'
import assert from 'node:assert/strict'
import { concat, from, of, share, take, tap } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import {
  delayThenTake, finishAfterFirst, mapAfterConcat, mapEachBatch, selectFirst, takeThenDelay
} from '../dist/algebra.js'

const clock = () => new TestScheduler(assert.deepEqual)
const openReader = '10ms A 9ms B'

test('Algebra · Both selectors show A. Only take completes at 10 ms', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const reader$ = cold(openReader)
    expectObservable(finishAfterFirst(reader$), '40ms !').toBe('10ms (A|)')
    expectObservable(selectFirst(reader$), '40ms !').toBe('10ms A')
    expectSubscriptions(reader$.subscriptions).toBe(['^ 9ms !', '^ 39ms !'])
  })
})

test('Algebra · concat turns a completion difference into a value difference', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const reader$ = cold(openReader)
    const afterTake$ = cold('(Z|)')
    const afterFilter$ = cold('(Z|)')
    expectObservable(concat(finishAfterFirst(reader$), afterTake$), '40ms !').toBe('10ms (AZ|)')
    expectObservable(concat(selectFirst(reader$), afterFilter$), '40ms !').toBe('10ms A')
    expectSubscriptions(afterTake$.subscriptions).toBe('10ms (^!)')
    expectSubscriptions(afterFilter$.subscriptions).toBe([])
  })
})

test('Algebra · If the reader completes at 30 ms, both reach Z at different times', () => {
  clock().run(({ cold, expectObservable }) => {
    const reader$ = cold('10ms A 9ms B 9ms |')
    expectObservable(concat(finishAfterFirst(reader$), of('Z'))).toBe('10ms (AZ|)')
    expectObservable(concat(selectFirst(reader$), of('Z'))).toBe('10ms A 19ms (Z|)')
  })
})

for (const [run, end, expected] of [
  [takeThenDelay, 10, [[10, 'A']]],
  [delayThenTake, 30, [[10, 'A'], [20, 'B']]]
]) {
  test('Algebra · ' + run.name + ' delivers at 30 ms and releases the reader at ' + end + ' ms', () => {
    const time = clock()
    const reads = []
    time.run(({ cold, expectObservable, expectSubscriptions }) => {
      const reader$ = cold(openReader)
      const logged$ = reader$.pipe(tap(id => reads.push([time.now(), id])))
      expectObservable(run(logged$)).toBe('30ms (A|)')
      expectSubscriptions(reader$.subscriptions).toBe('^ ' + (end - 1) + 'ms !')
    })
    assert.deepEqual(reads, expected)
  })
}

test('Algebra · Closing the display at 15 ms suppresses both delayed deliveries', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const reader$ = cold(openReader)
    expectObservable(takeThenDelay(reader$), '15ms !').toBe('')
    expectObservable(delayThenTake(reader$), '15ms !').toBe('')
    expectSubscriptions(reader$.subscriptions).toBe(['^ 9ms !', '^ 14ms !'])
  })
})

test('Algebra · A reader error at 20 ms reaches only the still-connected workflow', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const fault = new Error('Reader failed')
    const reader$ = cold('10ms A 9ms #', { A: 'A' }, fault)
    expectObservable(takeThenDelay(reader$)).toBe('30ms (A|)')
    expectObservable(delayThenTake(reader$)).toBe('20ms #', {}, fault)
    expectSubscriptions(reader$.subscriptions).toBe(['^ 9ms !', '^ 19ms !'])
  })
})

for (const [run, first, connections] of [
  [takeThenDelay, '25ms (A|)', ['^ 9ms !', '15ms ^ 9ms !']],
  [delayThenTake, '20ms (B|)', ['^ 29ms !']]
]) {
  test('Algebra · A second display at 15 ms detects the lifetime of ' + run.name, () => {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const reader$ = cold(openReader)
      const shared$ = reader$.pipe(share())
      expectObservable(run(shared$)).toBe('30ms (A|)')
      expectObservable(shared$.pipe(take(1)), '15ms ^').toBe(first)
      expectSubscriptions(reader$.subscriptions).toBe(connections)
    })
  })
}

test('Algebra · Mapping a value-only label across concat preserves 225 pairs of batches', () => {
  const batches = [[]]
  for (let length = 1; length <= 3; length++) {
    for (const prior of batches.filter(xs => xs.length === length - 1)) {
      for (const id of ['A', 'B']) batches.push([...prior, id])
    }
  }
  const label = id => 'Ticket ' + id
  assert.equal(batches.length, 15)
  for (const a of batches) {
    for (const b of batches) {
      const expected = [...a, ...b].map(label)
      for (const combine of [mapAfterConcat, mapEachBatch]) {
        const values = []
        let completions = 0
        combine(from(a), from(b), label).subscribe({
          next: value => values.push(value),
          complete: () => completions++
        })
        assert.deepEqual(values, expected)
        assert.equal(completions, 1)
      }
    }
  }
})

test('Algebra · Mapping an index across concat changes the label on B', () => {
  const label = (id, i) => id + i
  clock().run(({ cold, expectObservable }) => {
    const a$ = cold('10ms (A|)')
    const b$ = cold('10ms (B|)')
    expectObservable(mapAfterConcat(a$, b$, label)).toBe('10ms a 9ms (b|)', { a: 'A0', b: 'B1' })
    expectObservable(mapEachBatch(a$, b$, label)).toBe('10ms a 9ms (b|)', { a: 'A0', b: 'B0' })
  })
})
