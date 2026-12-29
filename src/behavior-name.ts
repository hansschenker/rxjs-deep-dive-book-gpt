import {
  concatAll, concatMap, exhaustAll, exhaustMap, mergeAll, mergeMap, switchAll, switchMap,
  type Observable, type OperatorFunction
} from 'rxjs'

// A finite vocabulary for the eight default flattening forms.
const policies = ['merge', 'concat', 'switch', 'exhaust'] as const
type Policy = typeof policies[number]
type Input = 'branches' | 'project'
export type Plan = Readonly<{ policy: Policy, input: Input }>
type BranchName = `${Policy}All`
type ProjectName = `${Policy}MapAll`
type Projection<A, B> = (value: A, index: number) => Observable<B>

export function nameOf(plan: Plan & { input: 'branches' }): BranchName
export function nameOf(plan: Plan & { input: 'project' }): ProjectName
export function nameOf(plan: Plan): BranchName | ProjectName
export function nameOf({ policy, input }: Plan): BranchName | ProjectName {
  if (!policies.includes(policy) || (input !== 'branches' && input !== 'project')) {
    throw new RangeError('Unknown flattening plan')
  }
  return input === 'branches' ? `${policy}All` : `${policy}MapAll`
}

// Accept only complete, registered names. Never execute text as code.
export function planFor(name: string): Plan {
  for (const policy of policies) {
    for (const input of ['branches', 'project'] as const) {
      if (name === nameOf({ policy, input })) return { policy, input }
    }
  }
  throw new RangeError('Unknown flattening name ' + name)
}

// The project binding comes from the application. The builder supplies the policy.
export function buildStep<B>(name: BranchName): OperatorFunction<Observable<B>, B>
export function buildStep<A, B>(name: ProjectName, project: Projection<A, B>): OperatorFunction<A, B>
export function buildStep<A, B>(name: string, project?: Projection<A, B>):
  OperatorFunction<Observable<B>, B> | OperatorFunction<A, B> {
  const { policy, input } = planFor(name)
  if (input === 'project') {
    if (typeof project !== 'function') throw new TypeError(name + ' needs a projection')
    switch (policy) {
      case 'merge': return mergeMap(project)
      case 'concat': return concatMap(project)
      case 'switch': return switchMap(project)
      case 'exhaust': return exhaustMap(project)
    }
  }
  if (project !== undefined) throw new TypeError(name + ' expects Branches directly')
  switch (policy) {
    case 'merge': return mergeAll<Observable<B>>()
    case 'concat': return concatAll<Observable<B>>()
    case 'switch': return switchAll<Observable<B>>()
    case 'exhaust': return exhaustAll<Observable<B>>()
  }
}
