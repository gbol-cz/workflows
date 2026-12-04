import {
  EnvironmentProviders,
  InjectionToken,
  makeEnvironmentProviders,
} from "@angular/core";
import { Workflow } from "@gbol/workflows";

/** The workflow registered with the Angular application. */
export const WORKFLOW = new InjectionToken<Workflow<unknown, unknown>>(
  "GBOL_WORKFLOW",
);

/** Register a workflow for injection in an Angular application or route. */
export function provideWorkflow<TInput, TOutput>(
  workflow: Workflow<TInput, TOutput>,
): EnvironmentProviders {
  return makeEnvironmentProviders([
    {
      provide: WORKFLOW,
      useValue: workflow as unknown as Workflow<unknown, unknown>,
    },
  ]);
}
