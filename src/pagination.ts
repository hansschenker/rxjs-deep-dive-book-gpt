import {
  EMPTY, expand, map, merge, scan, shareReplay, switchMap, type Observable
} from 'rxjs'

export type Page = {
  items: readonly string[]
  next: string | null
}

// Each URL describes one on-demand request that emits one page and completes.
export type LoadPage = (url: string) => Observable<Page>

const initialItems: readonly string[] = []
const appendItems = (items: readonly string[], page: Page) => [...items, ...page.items]
const countItems = (items: readonly string[]) => items.length

export const createResults = (
  searches$: Observable<string>,
  refreshes$: Observable<string>,
  loadPage: LoadPage
) => {
  const loadNextPage = (page: Page) =>
    page.next === null ? EMPTY : loadPage(page.next)

  const items$ = merge(searches$, refreshes$).pipe(
    switchMap(firstUrl => loadPage(firstUrl).pipe(
      expand(loadNextPage, 1),
      scan(appendItems, initialItems)
    )),
    shareReplay({ bufferSize: 1, refCount: true })
  )

  const count$ = items$.pipe(
    map(countItems)
  )

  return { items$, count$ }
}
