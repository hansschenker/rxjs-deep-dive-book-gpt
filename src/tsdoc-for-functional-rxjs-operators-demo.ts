import { replayKeepConnected, replayWhileObserved } from './configuration-composition.js'
import { throttleTrailing, waitForSilence } from './functional-rxjs-programming.js'
import { readAcrossGap, readBurst } from './tsdoc-for-functional-rxjs-operators.js'

// Hover over each call. The same signatures leave two different predictions open.
for (const [name, policy] of [
  ['replayWhileObserved', replayWhileObserved(1)],
  ['replayKeepConnected', replayKeepConnected(1)]
] as const) {
  console.log(name, '· A leaves at 2 ms and B joins at 6 ms')
  console.log(readAcrossGap(policy))
  console.log(name, '· A stays through completion and B joins at 12 ms')
  console.log(readAcrossGap(policy, 10, 12))
}

for (const end of [600, 250]) {
  console.log('Source completes at', end, 'ms')
  console.log('throttleTrailing', readBurst(throttleTrailing(300), end))
  console.log('waitForSilence', readBurst(waitForSilence(300), end))
}
