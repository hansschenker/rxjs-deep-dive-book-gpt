import { EMPTY, concatMap, distinct, merge, scan, switchMap, type Observable } from 'rxjs'

type Chat = 'direct' | 'group'
export type Message = Readonly<{ chat: Chat, id: string, position: number }>
export type Connection = Readonly<{
  live$: Observable<Message>
  history$: Observable<Message>
}>

// null is an explicit disconnect. Replacing a connection closes both old inputs.
// A retry keeps its global message ID and its position within the chat.
export const receiveOnce = (connections$: Observable<Connection | null>) =>
  connections$.pipe(
    switchMap(link => link ? merge(link.live$, link.history$) : EMPTY),
    distinct(message => message.id)
  )

type Cursor = Readonly<{ next: number, waiting: ReadonlyMap<number, Message> }>
type Inbox = Readonly<{
  chats: Record<Chat, Cursor>
  ready: readonly Message[]
}>

const start = (): Cursor => ({ next: 1, waiting: new Map() })
const initial: Inbox = { chats: { direct: start(), group: start() }, ready: [] }

const accept = ({ chats }: Inbox, message: Message): Inbox => {
  const { chat, position } = message
  let { next } = chats[chat]
  const waiting = new Map(chats[chat].waiting)
  waiting.set(position, message)

  // Release only the uninterrupted run starting at the next expected position.
  const ready: Message[] = []
  while (waiting.has(next)) {
    ready.push(waiting.get(next)!)
    waiting.delete(next)
    next++
  }
  return { chats: { ...chats, [chat]: { next, waiting } }, ready }
}

// One subscription per reader. The inbox survives changes of connection.
export const displayInOrder = (connections$: Observable<Connection | null>) =>
  receiveOnce(connections$).pipe(
    scan(accept, initial),
    concatMap(inbox => inbox.ready)
  )
