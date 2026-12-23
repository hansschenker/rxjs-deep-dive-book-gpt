import {
  bindCallback, defer, filter, from, fromEvent, map, merge, take, type Observable
} from 'rxjs'

type RequestSpeech = (done: (station: string) => void) => void

// Only the adapters need to know which native APIs we are using.
export const stationSources = (
  button: EventTarget,
  requestSpeech: RequestSpeech,
  readTicket: () => Promise<string>
) => {
  const favourite$ = fromEvent(button, 'click').pipe(map(() => 'Bern'))
  const speech$ = defer(() => bindCallback(requestSpeech)())
  const ticket$ = defer(() => from(readTicket()))

  return [favourite$, speech$, ticket$] as const
}

// The rule accepts any number of alternatives and returns another source.
export const firstStation = (...sources: Observable<string>[]) =>
  merge(...sources).pipe(
    map(name => name.trim()),
    filter(name => name.length > 0),
    take(1)
  )
