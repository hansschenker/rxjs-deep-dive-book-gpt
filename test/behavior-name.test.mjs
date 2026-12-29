import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { filter, findIndex, of } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { buildStep, nameOf, planFor } from '../dist/behavior-name.js'

// The table provides the spelling. Independent traces specify observable behavior.
const chapter = readFileSync(new URL('../chapters/composable-behaviors.md', import.meta.url), 'utf8')
const table = new Map([...chapter.matchAll(/^\| \[`(\w+)`\]\([^)]+\) \| `(\w+)` \|/gm)]
  .map(([, original, teaching]) => [original, teaching]))

const cases = [
  { policy: 'merge',   a: '^ 299ms !', b: '100ms ^ 49ms !', projectB: [100], out: '150ms b 149ms (a|)' },
  { policy: 'concat',  a: '^ 299ms !', b: '300ms ^ 49ms !', projectB: [300], out: '300ms a 49ms (b|)' },
  { policy: 'switch',  a: '^ 99ms !',  b: '100ms ^ 49ms !', projectB: [100], out: '150ms (b|)' },
  { policy: 'exhaust', a: '^ 299ms !', b: [],                projectB: [],    out: '300ms (a|)' }
]

test('each default plan round-trips through a unique teaching name in the book', () => {
  const spellings = new Set()
  for (const { policy } of cases) {
    for (const input of ['branches', 'project']) {
      const plan = { policy, input }
      const name = nameOf(plan)
      assert.equal(name, table.get(policy + (input === 'project' ? 'Map' : 'All')))
      assert.deepEqual(planFor(name), plan)
      spellings.add(name)
    }
  }
  assert.equal(spellings.size, 8)
})

test('unknown names and missing or misplaced projections fail before connection', () => {
  assert.throws(() => nameOf({ policy: 'merge', input: 'guess' }), RangeError)
  assert.throws(() => nameOf({ policy: 'other', input: 'project' }), RangeError)
  for (const name of ['switchMap', 'mapSwitchAll', 'mergeAllMap', 'mergeMapAllWithLimit']) {
    assert.throws(() => buildStep(name), RangeError)
  }
  assert.throws(() => buildStep('switchMapAll'), TypeError)
  assert.throws(() => buildStep('switchAll', of), TypeError)
})

for (const c of cases) {
  for (const input of ['branches', 'project']) {
    test(c.policy + ' · ' + input + ' · projection times, replies and Branch lifetimes', () => {
      const clock = new TestScheduler(assert.deepEqual)
      const calls = []
      clock.run(({ cold, expectObservable, expectSubscriptions }) => {
        const a = cold('300ms (a|)')
        const b = cold('50ms (b|)')
        const lookup = query => {
          calls.push(clock.now())
          return query === 'a' ? a : b
        }
        const name = nameOf({ policy: c.policy, input })
        const replies = input === 'project'
          ? cold('a 99ms b|').pipe(buildStep(name, lookup))
          : cold('a 99ms b|', { a, b }).pipe(buildStep(name))
        assert.deepEqual(calls, [])
        expectObservable(replies).toBe(c.out)
        expectSubscriptions(a.subscriptions).toBe(c.a)
        expectSubscriptions(b.subscriptions).toBe(c.b)
      })
      assert.deepEqual(calls, input === 'project' ? [0, ...c.projectB] : [])
    })
  }
}

test('source position and position after filtering can disagree', () => {
  const odd = n => n % 2 === 1
  const positions = []
  const source = of(2, 3, 6)
  source.pipe(findIndex(odd)).subscribe(i => positions.push(i))
  source.pipe(filter(odd), findIndex(() => true)).subscribe(i => positions.push(i))
  assert.deepEqual(positions, [1, 0])
})
