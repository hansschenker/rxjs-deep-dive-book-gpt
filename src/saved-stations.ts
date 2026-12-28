import { concatMap, groupBy, mergeMap, scan, type Observable } from 'rxjs'

export type Command =
  | { readonly kind: 'save', readonly station: string, readonly label: string }
  | { readonly kind: 'remove', readonly station: string }

export type Labels = Readonly<Partial<Record<string, string>>>
type Write = (command: Command) => Observable<Command>

// A write starts on connection and returns the accepted command once.
// The exercise has a finite number of stations and a finite input sequence.
const queueBy = (key: (command: Command) => string) =>
  (commands$: Observable<Command>, write: Write) => commands$.pipe(
    groupBy(key),
    mergeMap(group$ => group$.pipe(concatMap(write)))
  )

export const byKind = queueBy(command => command.kind)
export const byStation = queueBy(command => command.station)
export const together = (commands$: Observable<Command>, write: Write) =>
  commands$.pipe(concatMap(write))

export const applyReply = (labels: Labels, reply: Command): Labels => {
  if (reply.kind === 'save') return { ...labels, [reply.station]: reply.label }
  const { [reply.station]: removed, ...remaining } = labels
  return remaining
}

export const rememberLabels = (initial: Labels) => scan(applyReply, initial)
