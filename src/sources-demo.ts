import { firstStation, stationSources } from './station-sources.js'

// No browser, microphone or scanner is required. The click uses a real EventTarget.
// We choose when to release the one-shot callback and resolve the ticket Promise.
const button = new EventTarget()
let speak: (station: string) => void
let scan: (station: string) => void
const sources = stationSources(
  button,
  done => { speak = done },
  () => new Promise<string>(resolve => { scan = resolve })
)
const choice$ = firstStation(...sources)

console.log('1  Sources composed. No listener, voice request or ticket read yet.')
choice$.subscribe({
  next: name => console.log('   Chosen → ' + name),
  complete: () => console.log('   Choice complete.')
})
console.log('2  Connected. Speech returns only spaces.')
speak!('   ')
console.log('3  The traveller clicks the Bern button.')
button.dispatchEvent(new Event('click'))
console.log('4  The ticket reader resolves with Basel.')
scan!('Basel')
await Promise.resolve()
console.log('5  The traveller clicks again. The listener has been removed.')
button.dispatchEvent(new Event('click'))
