import {
  debounceTime, distinctUntilChanged, filter, map, switchMap, takeUntil,
  type Observable
} from 'rxjs'
import type { Lookup } from './station-search.js'

// Chapter 1. A fresh press replaces any unfinished drag.
export function mouseDrag<T>(
  mouseDown$: Observable<unknown>,
  mouseMove$: Observable<T>,
  mouseUp$: Observable<unknown>
) {
  return mouseDown$.pipe(
    switchMap(() =>
      mouseMove$.pipe(
        takeUntil(mouseUp$)
      )
    )
  )
}

const normalize = (text: string) => text.trim().toLowerCase()
const isValid = (query: string) => query.length > 0

// Only a query that reaches switchMap can replace an active lookup.
export function dictionarySuggest(input$: Observable<string>, lookup: Lookup) {
  return input$.pipe(
    map(normalize),
    filter(isValid),
    distinctUntilChanged(),
    debounceTime(250),
    switchMap(lookup)
  )
}
