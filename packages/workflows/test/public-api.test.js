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
