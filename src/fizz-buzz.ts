import { defer, map, scan, type Observable } from 'rxjs'

export type Answer = number | 'Fizz' | 'Buzz' | 'FizzBuzz'
export type History = readonly Answer[]

// The inputs in this exercise are positive integers.
export const fizzBuzz = (n: number): Answer => {
  if (n % 15 === 0) return 'FizzBuzz'
  if (n % 3 === 0) return 'Fizz'
  if (n % 5 === 0) return 'Buzz'
  return n
}

export const labelNumbers = map(fizzBuzz)

export const append = (previous: History, answer: Answer): History =>
  [...previous, answer]

// Keep the full history only for this short exercise.
export const keepSnapshots = (answers$: Observable<Answer>) =>
  answers$.pipe(scan<Answer, History>(append, []))

// Two deliberate counterexamples for Chapter 6.
const overwrite = (previous: Answer[], answer: Answer) => {
  previous.push(answer)
  return previous
}

export const reuseArray = (answers$: Observable<Answer>) =>
  answers$.pipe(scan<Answer, Answer[]>(overwrite, []))

export const reuseArrayPerReader = (answers$: Observable<Answer>) =>
  defer(() => reuseArray(answers$))
