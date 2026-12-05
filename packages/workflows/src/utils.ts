import type {NormalizedStepDependency} from "./internal-types.js";
import type {Step, StepDependency} from "./public-types.js";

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
>(steps: Step<Name>[]): Map<Name, NormalizedStepDependency<Name>[]> {
  const dependencyMap = new Map<Name, NormalizedStepDependency<Name>[]>();

  for (const step of steps) {
    dependencyMap.set(
      step.name,
      (step.dependencies ?? []).map(normalizeDependency),
    );
  }

  return dependencyMap;
}
