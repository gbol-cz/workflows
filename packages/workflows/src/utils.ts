import type {NormalizedStepDependency} from "./internal-types.js";
import type {
  OperationStep,
  Step,
  StepDependency,
  WorkflowStep,
} from "./public-types.js";

/**
 * Returns whether the step executes a reusable operation.
 *
 * The predicate is a type guard and can be used for discriminant narrowing.
 */
export function isOperationStep<
  Name extends string,
  Dependency extends string = string,
>(
  step: Step<Name, Dependency>,
): step is OperationStep<Name, unknown, unknown, Dependency> {
  return "kind" in step && step.kind === "operation";
}

/**
 * Returns whether the step executes a nested workflow.
 *
 * The predicate is a type guard and can be used for discriminant narrowing.
 */
export function isWorkflowStep<
  Name extends string,
  Dependency extends string = string,
>(
  step: Step<Name, Dependency>,
): step is WorkflowStep<Name, string, Record<string, any>, Record<string, any>, any, Dependency> {
  return "kind" in step && step.kind === "workflow";
}

/**
 * Converts a public dependency declaration to the representation used by the
 * workflow runner. String dependencies are required by default.
 */
export function normalizeDependency<Name extends string>(
  dependency: StepDependency<Name>,
): NormalizedStepDependency<Name> {
  return typeof dependency === "string"
    ? {step: dependency, required: true}
    : {step: dependency.step, required: dependency.required ?? true};
}

/**
 * Builds a lookup of step names to their normalized dependencies.
 */
export function buildDependencyMap<
  Name extends string,
>(
  steps: Step<Name>[],
): {[key in Name]: NormalizedStepDependency<Name>[]} {
  const dependencyMap = {} as {[key in Name]: NormalizedStepDependency<Name>[]};

  for (const step of steps) {
    dependencyMap[step.name] = (step.dependencies ?? []).map(normalizeDependency);
  }

  return dependencyMap;
}
