import {
  ArrayExecutionErrorPolicy,
  OperationStep,
  StepDependency,
  StepErrorHandling,
  StepOperation,
  StepMap,
  StepCardinality,
  Workflow,
  WorkflowStep,
} from "./public-types.js";


type StepOptions<Dependency extends string> = {
  readonly cardinality?: StepCardinality;
  readonly dependencies?: readonly StepDependency<Dependency>[];
  readonly errorHandling?: StepErrorHandling;
  readonly arrayExecutionErrorPolicy?: ArrayExecutionErrorPolicy;
};

export class WorkflowBuilder<
  StepName extends string,
  InputData extends Record<StepName, any>,
  OutputData extends Record<StepName, any>
> {
  private constructor(
    private readonly id: string,
    private readonly steps: StepMap<StepName>,
  ) {}

  /** Creates a new workflow builder. */
  static new(id: string): WorkflowBuilder<never, never, never> {
    return new WorkflowBuilder(id, {} as StepMap<never>);
  }

  /** Adds an operation step to the workflow. */
  addOperationStep<
    Name extends string,
    Input,
    Output,
    Dependency extends StepName = never,
  >(
    name: Name,
    operation: StepOperation<Input, Output>,
    options: StepOptions<Dependency> = {},
  ): WorkflowBuilder<
    StepName | Name,
    InputData & Record<Name, Input>,
    OutputData & Record<Name, Output>
  > {
    const step: OperationStep<Name, Input, Output, Dependency> = {
      name,
      kind: "operation",
      operation,
      cardinality: options.cardinality ?? "single",
      ...(options.dependencies === undefined ? {} : {dependencies: options.dependencies}),
      ...(options.errorHandling === undefined ? {} : {errorHandling: options.errorHandling}),
      ...(options.arrayExecutionErrorPolicy === undefined
        ? {}
        : {arrayExecutionErrorPolicy: options.arrayExecutionErrorPolicy}),
    };

    return new WorkflowBuilder(this.id, {
      ...this.steps,
      [name]: step,
    } as StepMap<StepName | Name>);
  }

  /** Adds a nested workflow step to the workflow. */
  addWorkflowStep<
    Name extends string,
    NestedStepName extends string,
    NestedInput extends Record<NestedStepName, any>,
    NestedOutput extends Record<NestedStepName, any>,
    NestedWorkflow extends Workflow<NestedStepName, NestedInput, NestedOutput>,
    Dependency extends StepName = never,
  >(
    name: Name,
    workflow: NestedWorkflow,
    options: StepOptions<Dependency> = {},
  ): WorkflowBuilder<
    StepName | Name,
    InputData & Record<Name, NestedInput>,
    OutputData & Record<Name, NestedOutput>
  > {
    const step: WorkflowStep<
      Name,
      NestedStepName,
      NestedInput,
      NestedOutput,
      NestedWorkflow,
      Dependency
    > = {
      name,
      kind: "workflow",
      workflow,
      cardinality: options.cardinality ?? "single",
      ...(options.dependencies === undefined ? {} : {dependencies: options.dependencies}),
      ...(options.errorHandling === undefined ? {} : {errorHandling: options.errorHandling}),
      ...(options.arrayExecutionErrorPolicy === undefined
        ? {}
        : {arrayExecutionErrorPolicy: options.arrayExecutionErrorPolicy}),
    };

    return new WorkflowBuilder(this.id, {
      ...this.steps,
      [name]: step,
    } as StepMap<StepName | Name>);
  }

  /** Builds the workflow definition. */
  build(): Workflow<StepName, InputData, OutputData> {
    const steps = this.steps;
    const id = this.id;

    return {
      id,
      steps,
      prepare(input: InputData) {
        throw new Error("Workflow execution is not implemented");
      },
    };
  }
}
