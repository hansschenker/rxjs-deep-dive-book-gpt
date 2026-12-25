import { map, Subject, tap, timer } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { dictionarySuggest, mouseDrag } from './podcast.js'
import type { Lookup } from './station-search.js'

function showDrag() {
  console.log('Mouse Drag')
  const clock = new TestScheduler(() => {})
  const log = (line: string) => console.log('  ' + clock.now() + ' ms  ' + line)

  clock.run(() => {
    const down$ = new Subject<void>()
    const move$ = new Subject<string>()
    const up$ = new Subject<void>()
    const moves$ = move$.pipe(tap({
      subscribe: () => log('start listening for moves'),
      unsubscribe: () => log('stop listening for moves')
    }))
    const connection = mouseDrag(down$, moves$, up$).subscribe(value => log('emit ' + value))

    // The mouse keeps moving even when the reader has left.
    function at(ms: number, event: string, send: () => void) {
      clock.schedule(() => {
        log(event)
        send()
      }, ms)
    }
    at(5, 'move A', () => move$.next('A'))
    at(10, 'down', () => down$.next())
    at(15, 'move B', () => move$.next('B'))
    at(20, 'move C', () => move$.next('C'))
    at(25, 'up', () => up$.next())
    at(30, 'move D', () => move$.next('D'))
    at(35, 'down', () => down$.next())
    at(40, 'move E', () => move$.next('E'))
    at(45, 'reader unsubscribes', () => connection.unsubscribe())
    at(50, 'move F', () => move$.next('F'))
  })
}

function showDictionary(matLatency: number) {
  console.log('Dictionary Suggest · mat takes ' + matLatency + ' ms')
  const clock = new TestScheduler(() => {})
  const log = (line: string) => console.log('  ' + clock.now() + ' ms  ' + line)

  clock.run(({ hot }) => {
    const input$ = hot('a 299ms b', { a: 'mat', b: 'math' }).pipe(
      tap(query => log('edit ' + query))
    )
    const lookup: Lookup = query => {
      const delay = query === 'mat' ? matLatency : 50
      return timer(delay).pipe(
        map(() => query),
        tap({
          subscribe: () => log('start ' + query + ' · reply due at ' + (clock.now() + delay) + ' ms'),
          unsubscribe: () => log('cancel ' + query)
        })
      )
    }
    const connection = dictionarySuggest(input$, lookup).subscribe(query => log('emit ' + query))
    clock.schedule(() => connection.unsubscribe(), 800)
  })
}

console.log('Chapter 1 · RxJS 7.8.2 · Virtual time')
showDrag()
showDictionary(500)
showDictionary(150)
