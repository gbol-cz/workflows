import type {NormalizedStepDependency} from "./internal-types.js";
import type {StepDependency} from "./public-types.js";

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
