import {
  ArrayExecutionErrorPolicy,
  OperationStep,
  StepDependency,
  StepErrorHandling,
  StepOperation,
  StepMap,
  StepCardinality,
  Step,
  Workflow,
} from "./public-types.js";
import {WorkflowImpl} from "./workflow.js";


type StepOptions<Name extends string, Dependency extends string, Input> = {
  readonly cardinality?: StepCardinality;
  readonly preprocess?: (input: Input, partialOutput: Record<Dependency, unknown>) => Input;
  readonly skipIf?: Step<Name, Dependency>["skipIf"];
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
    options: StepOptions<Name, Dependency, Input> = {},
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
      ...(options.skipIf === undefined ? {} : {skipIf: options.skipIf}),
      ...(options.preprocess === undefined ? {} : {preprocess: options.preprocess}),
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
    return new WorkflowImpl(this.id, this.steps);
  }
}
