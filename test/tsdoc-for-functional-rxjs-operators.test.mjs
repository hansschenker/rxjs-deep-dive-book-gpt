import { deepStrictEqual } from 'node:assert/strict'
import { test } from 'node:test'
import { replayWhileObserved, replayKeepConnected } from '../dist/configuration-composition.js'
import { waitForSilence, throttleTrailing } from '../dist/functional-rxjs-programming.js'
import { readAcrossGap, readBurst } from '../dist/tsdoc-for-functional-rxjs-operators.js'

test('equal capacities and types still permit different work during a reader gap', () => {
  deepStrictEqual(readAcrossGap(replayWhileObserved(1)), {
    A: [[1, 'a']],
    B: [[7, 'a'], [9, 'b'], [11, 'c'], [13, 'd'], [15, 'complete']],
    connections: [[0, 2], [6, 15]]
  })
  deepStrictEqual(readAcrossGap(replayKeepConnected(1)), {
    A: [[1, 'a']],
    B: [[6, 'c'], [7, 'd'], [9, 'complete']],
    connections: [[0, 9]]
  })
})

test('the word active matters because both policies retain a completed buffer', () => {
  for (const policy of [replayWhileObserved(1), replayKeepConnected(1)]) {
    const result = readAcrossGap(policy, 10, 12)
    deepStrictEqual(result.B, [[12, 'd'], [12, 'complete']])
    deepStrictEqual(result.connections, [[0, 9]])
  }
})

test('the same c can arrive at different deadlines', () => {
  deepStrictEqual(readBurst(throttleTrailing(300)), [[300, 'c'], [600, 'complete']])
  deepStrictEqual(readBurst(waitForSilence(300)), [[500, 'c'], [600, 'complete']])
})

test('completion at 250 ms reverses the order of the two outputs', () => {
  deepStrictEqual(readBurst(throttleTrailing(300), 250), [[300, 'c'], [300, 'complete']])
  deepStrictEqual(readBurst(waitForSilence(300), 250), [[250, 'c'], [250, 'complete']])
})
