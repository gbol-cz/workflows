import type {StepDependency} from "./public-types.js";

/**
 * Runtime representation of a workflow step dependency.
 *
 * All dependencies are normalized before execution so the runner does not
 * need to handle the shorthand string form.
 */
export interface NormalizedStepDependency<Name extends string> {
  readonly step: Name;
  readonly required: boolean;
}
