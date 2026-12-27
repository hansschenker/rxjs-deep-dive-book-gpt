// CF-30 · Run with npm run demo:cf30
import { replay, type Run } from './message-order-scenario.js'

const runs: Run[] = ['arrival', 'ordered', 'cache', 'unhandled', 'recovery', 'exhausted']
console.log('D marks a direct message. G marks a group message.')
console.log('Each run sends 60 direct and 40 group messages. Times are virtual milliseconds.')
const rows = runs.map(run => {
  const { ayse, cem, arrivals, issues, attempts } = replay(run)
  const shownAt = (id: string) => ayse.shown.find(([, value]) => value === id)?.[0] ?? '—'
  const focus = ayse.shown.filter(([ms]) => ms >= 49 && ms <= 54)
  console.log('\n' + run + ' · Ayşe between 49 and 54 ms')
  console.log(focus.map(([ms, id]) => ms + ' ms ' + id).join(' · '))
  console.log('History starts at ' + attempts.join(' and ') + ' ms')
  for (const [ms, issue] of issues) console.log(ms + ' ms · History ' + issue)
  return {
    run, arrivals: arrivals.length, Ayşe: ayse.shown.length, Cem: cem.shown.length,
    D43: shownAt('D43'), G2: shownAt('G2'), end: ayse.end?.join(' ms ')
  }
})
console.log('\nD43 and G2 show when Ayşe first sees each message. A dash means she never sees it.')
console.table(rows)
