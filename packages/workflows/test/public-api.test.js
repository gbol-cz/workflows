import assert from "node:assert/strict";
import { firstValueFrom, of } from "rxjs";
import { filter } from "rxjs/operators";
import { test } from "node:test";
import { WorkflowBuilder } from "@gbol/workflows";

test("runs a two-step workflow and returns each step's output", async () => {
  const workflow = WorkflowBuilder.new("two-step-workflow")
    .addOperationStep("first", {
      execute: (input) => of({ type: "complete", output: input + 1 }),
    })
    .addOperationStep(
      "second",
      {
        execute: (input) => of({ type: "complete", output: input * 2 }),
      },
      { dependencies: ["first"] },
    )
    .build();

  const execution = workflow.prepare({ first: 2, second: 4 });
  const completed = await firstValueFrom(
    execution.start().pipe(filter((message) => message.type === "completed")),
  );

  assert.deepEqual(completed.output, { first: 3, second: 8 });
});

test("preprocesses operation input using outputs from completed dependencies", async () => {
  const workflow = WorkflowBuilder.new("workflow-with-preprocessing")
    .addOperationStep("first", {
      execute: (input) => of({ type: "complete", output: input + 1 }),
    })
    .addOperationStep(
      "second",
      {
        execute: (input) => of({ type: "complete", output: input * 2 }),
      },
      {
        dependencies: ["first"],
        preprocess: (input, partialOutput) => input + partialOutput.first,
      },
    )
    .build();

  const execution = workflow.prepare({ first: 2, second: 4 });
  const completed = await firstValueFrom(
    execution.start().pipe(filter((message) => message.type === "completed")),
  );

  assert.deepEqual(completed.output, { first: 3, second: 14 });
});

test("skips the second step when its skip condition matches", async () => {
  let secondStepExecuted = false;

  const workflow = WorkflowBuilder.new("workflow-with-skipped-step")
    .addOperationStep("first", {
      execute: (input) => of({ type: "complete", output: input + 1 }),
    })
    .addOperationStep(
      "second",
      {
        execute: (input) => {
          secondStepExecuted = true;
          return of({ type: "complete", output: input * 2 });
        },
      },
      {
        dependencies: ["first"],
        skipIf: () => true,
      },
    )
    .build();

  const execution = workflow.prepare({ first: 2, second: 4 });
  const completed = await firstValueFrom(
    execution.start().pipe(filter((message) => message.type === "completed")),
  );
  const secondStep = execution
    .getCurrentStatus()
    .nodes.find((node) => node.definition.step.name === "second");

  assert.deepEqual(completed.output, { first: 3 });
  assert.equal(secondStepExecuted, false);
  assert.equal(secondStep?.state, "skipped");
});

test("marks a dependent step unreachable after a continued error", async () => {
  let secondStepExecuted = false;

  const workflow = WorkflowBuilder.new("continued-error-workflow")
    .addOperationStep(
      "first",
      {
        execute: () => of({ type: "error", error: new Error("first step failed") }),
      },
      { errorHandling: "continue" },
    )
    .addOperationStep(
      "second",
      {
        execute: (input) => {
          secondStepExecuted = true;
          return of({ type: "complete", output: input * 2 });
        },
      },
      { dependencies: ["first"] },
    )
    .build();

  const execution = workflow.prepare({ first: 2, second: 4 });
  const completed = await firstValueFrom(
    execution.start().pipe(filter((message) => message.type === "completed")),
  );
  const status = execution.getCurrentStatus();
  const firstStep = status.nodes.find((node) => node.definition.step.name === "first");
  const secondStep = status.nodes.find((node) => node.definition.step.name === "second");

  assert.deepEqual(completed.output, {});
  assert.equal(firstStep?.state, "failed");
  assert.equal(secondStep?.state, "unreachable");
  assert.equal(secondStepExecuted, false);
});
