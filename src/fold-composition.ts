import { reduce, scan, type Observable } from 'rxjs'

export type Rule = (x: number) => number
export const addOne: Rule = x => x + 1
export const double: Rule = x => x * 2
export const id: Rule = x => x

// Keep a number. The next rule receives the previous answer.
export const apply = (value: number, rule: Rule): number => rule(value)

export const runningValue = (rules$: Observable<Rule>, seed: number) =>
  rules$.pipe(scan(apply, seed))

export const finalValue = (rules$: Observable<Rule>, seed: number) =>
  rules$.pipe(reduce(apply, seed))

// Keep a function. The next rule will receive the original input first.
// For finite lists, associativity and identity give the same result as foldr (.) id.
export const compose = (soFar: Rule, next: Rule): Rule => x => soFar(next(x))

export const runningFunction = (rules$: Observable<Rule>) =>
  rules$.pipe(scan(compose, id))

export const finalFunction = (rules$: Observable<Rule>) =>
  rules$.pipe(reduce(compose, id))
