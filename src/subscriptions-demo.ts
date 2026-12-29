import { traceCleanup, traceOwnership, traceReaders } from './subscriptions.js'

console.log('1 · Did the displays share a feed? Times in ms')
for (const mode of ['private', 'shared'] as const) {
  const { deliveries, connections } = traceReaders(mode)
  console.log(mode, '· displays ·', deliveries.join(', '))
  console.log(mode, '· upstream ·', connections.join(', '))
}

console.log('\n2 · Which child closed at each step?')
const show = (names: string[]) => names.join(' and ') || 'none'
for (const policy of ['composite', 'multiple assignment', 'serial'] as const) {
  const { onB, onClose, aStillOpen, onRepeat, onLateAdd } = traceOwnership(policy)
  console.log(policy, '· B arrives →', show(onB), '· owner closes →', show(onClose),
    '· close again →', show(onRepeat), '· add C →', show(onLateAdd))
  if (aStillOpen) console.log('  A was still open. The experiment released it separately.')
}

console.log('\n3 · Can cleanup arrive too late?')
console.log(traceCleanup().join(' → '))
