import { channels, traceChannel, traceFirstAndLast } from './subjects.js'

const show = (log: readonly (number | string)[]) => log.join(' → ') || '—'

console.log('1 · Cranberry joins after completion')
for (const [name, create] of Object.entries(channels)) {
  const { apple, banana, cranberry } = traceChannel(create)
  console.log(name, '· Apple', show(apple), '· Banana', show(banana), '· Cranberry', show(cranberry))
}

console.log('\n2 · Cranberry joins just before the ending')
for (const [name, create] of Object.entries(channels)) {
  const { beforeEnd, cranberry } = traceChannel(create, 'before')
  const failure = traceChannel(create, 'before', 'error')
  console.log(name, '· on joining', show(beforeEnd.cranberry),
    '· full log if completed', show(cranberry), '· full log if failed', show(failure.cranberry))
}

console.log('\n3 · First and last from one run?')
for (const mode of ['share', 'connect'] as const) {
  const { starts, values } = traceFirstAndLast(mode)
  console.log(mode, '· source starts', starts, '· values', show(values))
}
