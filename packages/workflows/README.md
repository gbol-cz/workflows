# `@gbol/workflows`

A framework-agnostic, TypeScript workflow runner. Define a workflow as named operation steps, connect them with dependencies, then prepare and run a one-shot execution. Execution and operation progress are exposed as RxJS observables.

## Install

```sh
npm install @gbol/workflows rxjs
```

## Quick start

```ts
import { WorkflowBuilder } from "@gbol/workflows";
import { firstValueFrom, of } from "rxjs";
import { filter } from "rxjs/operators";

const workflow = WorkflowBuilder.new("calculate")
  .addOperationStep("subtotal", {
    execute: (amount: number) => of({ type: "complete", output: amount * 2 }),
  })
  .addOperationStep(
    "taxedTotal",
    {
      execute: (amount: number) =>
        of({ type: "complete", output: amount * 1.1 }),
    },
    {
      dependencies: ["subtotal"],
      // Use completed dependency output to prepare this step's input.
      preprocess: (amount, output) => amount + (output.subtotal as number),
    },
  )
  .build();

const execution = workflow.prepare({ subtotal: 50, taxedTotal: 0 });

// Subscribe before starting if you need to observe every execution event.
const completed = firstValueFrom(
  execution.progress$.pipe(filter((event) => event.type === "completed")),
);
execution.start();

const result = await completed;
// result.output: { subtotal: 100, taxedTotal: 110 }
```

Each step's input is supplied under its step name to `prepare()`. Its successful result is stored under that name in the workflow output. `preprocess` can adapt a step's input using outputs from earlier steps.

## Define steps

`WorkflowBuilder.new(id)` creates a builder. Add operation steps with `addOperationStep(name, operation, options?)`, then call `build()` to create the reusable workflow definition.

An operation implements `StepOperation<Input, Output>`:

```ts
import type { StepOperation } from "@gbol/workflows";
import { of } from "rxjs";

const saveRecord: StepOperation<{ id: string }, { saved: true }> = {
  execute: (input) =>
    of(
      { type: "progress", progress: 0.5, message: "Saving" },
      { type: "complete", output: { saved: true } },
    ),
  rollback: (input, output) => of({ type: "complete", output: undefined }),
};
```

Operations return RxJS `Observable<OperationProgress<Output>>`. They can emit `progress` messages, a `complete` message containing the result, or an `error` message. Rollback is optional and is called for completed operations when compensation is needed.

Step options:

- `dependencies`: names of prerequisite steps. A string dependency is required; use `{ step: "name", required: false }` to allow execution when that dependency did not complete. Dependencies also determine execution order. Cyclic or unresolved dependencies fail while preparing the execution plan.
- `preprocess(input, partialOutput)`: derive the operation input from the step's original input and outputs of preceding steps.
- `skipIf(inputData, outputData)`: return `true` to skip the step.
- `errorHandling`: `"rollback"` (default) stops execution and triggers rollback of completed steps; `"continue"` records the failure and continues to later steps. A dependent step still requires its required dependencies to have completed.

Steps run sequentially in dependency order. Independent steps are ordered by name. The current runner supports operation steps.

## Observe execution

`workflow.prepare(input)` creates a one-shot execution. Use its `progress$` observable to monitor status; it immediately emits the latest known event and then subsequent updates. Events include `progress`, `completed`, `error`, `rollback-completed`, and `rollback-error`. A `progress` event contains an `ExecutionStatus` with the workflow state, partial output, and per-step nodes (including state, progress, message, input, output, and error).

Call `execution.start()` once to begin. A successful run emits `completed`; a failed run emits `error` and, with the default error handling, automatically attempts rollback. Call `execution.rollback()` after a completed run to manually compensate completed steps in reverse execution order. Only operations that define `rollback` can be compensated. `getCurrentStatus()` returns the current status, and `complete()` closes the progress observable.

## Public API

The package exports `WorkflowBuilder` and the public types from `src/public-types.ts`, including `Workflow`, `ExecutedWorkflow`, `StepOperation`, `OperationProgress`, `StepDependency`, `StepErrorHandling`, `ExecutionStatus`, and execution/step state types.

## Development

From the repository root:

```sh
npm run build --workspace=@gbol/workflows
npm test --workspace=@gbol/workflows
```
