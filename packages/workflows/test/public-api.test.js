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

test("rolls back completed steps when the second step fails", async () => {
  const rollbackCalls = [];

  const workflow = WorkflowBuilder.new("workflow-with-rollback")
    .addOperationStep("first", {
      execute: (input) => of({ type: "complete", output: input + 1 }),
      rollback: (input, output) => {
        rollbackCalls.push({ input, output });
        return of({ type: "complete", output: undefined });
      },
    })
    .addOperationStep(
      "second",
      {
        execute: () => of({ type: "error", error: new Error("second step failed") }),
      },
      { dependencies: ["first"] },
    )
    .build();

  const execution = workflow.prepare({ first: 2, second: 4 });
  const rollbackCompleted = firstValueFrom(
    execution.progress$.pipe(filter((message) => message.type === "rollback-completed")),
  );

  execution.start();

  const result = await rollbackCompleted;
  const status = execution.getCurrentStatus();
  const firstStep = status.nodes.find((node) => node.definition.step.name === "first");
  const secondStep = status.nodes.find((node) => node.definition.step.name === "second");

  assert.equal(rollbackCalls.length, 1);
  assert.deepEqual(rollbackCalls[0].output, { first: 3 });
  assert.equal(firstStep?.state, "rolled-back");
  assert.equal(secondStep?.state, "failed");
  assert.equal(result.status.state, "rolled-back");
});

test("allows manual rollback after a workflow completes", async () => {
  const rollbackOrder = [];

  const workflow = WorkflowBuilder.new("workflow-with-manual-rollback")
    .addOperationStep("first", {
      execute: (input) => of({ type: "complete", output: input + 1 }),
      rollback: () => {
        rollbackOrder.push("first");
        return of({ type: "complete", output: undefined });
      },
    })
    .addOperationStep(
      "second",
      {
        execute: (input) => of({ type: "complete", output: input * 2 }),
        rollback: () => {
          rollbackOrder.push("second");
          return of({ type: "complete", output: undefined });
        },
      },
      { dependencies: ["first"] },
    )
    .build();

  const execution = workflow.prepare({ first: 2, second: 4 });
  const completed = await firstValueFrom(
    execution.start().pipe(filter((message) => message.type === "completed")),
  );
  const rollbackCompleted = await firstValueFrom(
    execution.rollback().pipe(filter((message) => message.type === "rollback-completed")),
  );

  assert.deepEqual(completed.output, { first: 3, second: 8 });
  assert.deepEqual(rollbackOrder, ["second", "first"]);
  assert.equal(rollbackCompleted.status.state, "rolled-back");
});

