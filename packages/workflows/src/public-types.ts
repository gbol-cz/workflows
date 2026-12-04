import {Observable} from "rxjs";

export type OperationProgress<Output> =
  | {
    type: "progress",
    progress: number,
    message?: string,
  }
  | {
    type: "complete",
    output: Output
  }
  | {
    type: "error",
    error: unknown,
    message?: string,
  };

/**
 * Reusable operation-specific execution and optional compensation logic.
 *
 * A step execution is intentionally independent from a complete workflow.
 * A workflow step adapts its workflow context to the execution input.
 *
 * @typeParam ExecutionInput Input expected by the reusable operation.
 * @typeParam ExecutionResult Result produced by successful execution.
 */
export interface StepOperation<Input = unknown, Output = unknown> {
  /**
   * Executes the operation.
   *
   * Completion of the returned Observable is authoritative for successful
   * completion. The workflow runner may publish progress 1 when it completes,
   * even if the implementation did not explicitly report it.
   *
   * @param input Input prepared by the owning workflow step.
   * @param context Execution capabilities supplied by the workflow runner.
   */
  execute(
    input: Input,
  ): Observable<OperationProgress<Output>>;

  /**
   * Compensates a successfully completed operation.
   *
   * Rollback is optional because some operations cannot be safely reversed.
   *
   * @param result Result produced by the successful execution.
   * @param context Execution capabilities supplied by the workflow runner.
   */
  rollback?(
    input: Input,
    output: Partial<Output> | undefined,
  ): Observable<OperationProgress<never>>;
}

/**
 * the error behavior of workflow when step fails
 *
 * * `rollback` - rollback all succesors until first `continue` parent is reached
 * * `ignore` - the fail is ignored and workflow continues (e.g. useful for attachment upload when
 *   failing the upload process is not "too strong error" to revert whole workflow)
 */
export type StepErrorHandling = "rollback" | "continue";

/**
 * Describes how a step is executed.
 *
 * The discriminant ensures that a step has exactly one execution mechanism:
 * either a reusable operation or a nested workflow.
 */
export type StepAction<
  Input = unknown,
  Result = unknown,
  NestedWorkflow extends Workflow<string, any, any> = never,
> =
  | {
    readonly type: "operation";
    readonly operation: StepOperation<Input, Result>;
  }
  | {
    readonly type: "nested-workflow";
    readonly workflow: NestedWorkflow;
  };

/**
 * `value` - a single value is processed
 * `value-array` - a value array is processed
 * `workflow` - a sub-workflow is processed
 * `workflow-array` - a sub-workflow array is processed
 */
export type StepType = "value" | "value-array" | "workflow" | "workflow-array";

/**
 * Defines what happens when one item of a multi-data step fails.
 *
 * `continue` - mark the item as failed and continue with the remaining items.
 * `stop` - mark the item as failed, complete the step, and do not process remaining items.
 * `rollback` - stop processing new items and roll back completed items.
 */
export type ArrayExecutionErrorPolicy = "continue" | "stop" | "rollback";

/**
 * A named workflow stage that adapts a reusable operation to the workflow.
 *
 * @typeParam StepNames list of all step names.
 * @typeParam Name Literal name of this step.
 * @typeParam Input Workflow input type.
 * @typeParam Results Workflow results type.
 */
interface StepBase<
  Name extends string,
  Dependency extends string = never,
> {
  readonly type: StepType;
  /**
   * Unique step name used for dependencies, state, and result storage.
   */
  readonly name: Name;
  /**
   * Names of steps that must complete before this step can execute.
   */
  readonly dependencies?: readonly Dependency[];
  /**
   * subset of dependencies that can be skipped or fails and the current step can be still processed
   */
  readonly softDependencies?: readonly Dependency[];
  /**
   * error handling behavior when step fails
   */
  readonly errorHandling: StepErrorHandling;
}

export interface ValueStep<
  Name extends string,
  Input,
  Output,
  Dependency extends string = never,
  NestedWorkflow extends Workflow<string, any, any> = never
> extends StepBase<Name, Dependency> {

  readonly type: "value";

  /**
   * Action used to execute the step.
   *
   * A step uses either an operation or a nested workflow, never both. For a
   * nested workflow, its result object is stored under the parent step's
   * result key, `Results[Name]`.
   */
  readonly operation: StepOperation<Input, Output>;
}

export interface WorkflowStep<
  Name extends string,
  Input,
  Output,
  Dependency extends string = never,
  NestedWorkflow extends Workflow<string, any, any> = never
> extends StepBase<Name, Dependency> {

  readonly type: "workflow";

  /**
   * Action used to execute the step.
   *
   * A step uses either an operation or a nested workflow, never both. For a
   * nested workflow, its result object is stored under the parent step's
   * result key, `Results[Name]`.
   */
  readonly workflow: Workflow<any, any, any>;
}

export interface ValueArrayStep<
  Name extends string,
  Input,
  Output,
  Dependency extends string = never,
  NestedWorkflow extends Workflow<string, any, any> = never
> extends StepBase<Name, Dependency> {

  readonly type: "value-array";

  readonly arrayErrorPolicy: ArrayExecutionErrorPolicy;

  /**
   * Action used to execute the step.
   *
   * A step uses either an operation or a nested workflow, never both. For a
   * nested workflow, its result object is stored under the parent step's
   * result key, `Results[Name]`.
   */
  readonly operation: StepOperation<Input, Output>;
}

export interface WorkflowArrayStep<
  Name extends string,
  Input,
  Output,
  Dependency extends string = never,
  NestedWorkflow extends Workflow<string, any, any> = never
> extends StepBase<Name, Input, Output, Dependency, NestedWorkflow> {

  readonly type: "workflow-array";

  readonly arrayErrorPolicy: ArrayExecutionErrorPolicy;

  /**
   * Action used to execute the step.
   *
   * A step uses either an operation or a nested workflow, never both. For a
   * nested workflow, its result object is stored under the parent step's
   * result key, `Results[Name]`.
   */
  readonly workflow: Workflow<any, any, any>;
}

export type Step<
  Name extends string,
  Input,
  Output,
  Dependency extends string = never,
  NestedWorkflow extends Workflow<string, any, any> = never
> =
  | ValueStep<Name, Input, Output, Dependency, NestedWorkflow>
  | WorkflowStep<Name, Input, Output, Dependency, NestedWorkflow>
  | ValueArrayStep<Name, Input, Output, Dependency, NestedWorkflow>
  | WorkflowArrayStep<Name, Input, Output, Dependency, NestedWorkflow>;

/**
 * Life-cycle state of a workflow step.
 *
 * * `pending` - The step is waiting to be executed.
 * * `running` - The step is currently being executed.
 * * `completed` - The step completed successfully.
 * * `failed` - The step execution failed.
 * * `rolling-back` - The step's rollback operation is currently running.
 * * `rolled-back` - The step was successfully rolled back.
 * * `rollback-failed` - The step's rollback operation failed.
 * * `skipped` - The step was intentionally skipped.
 * * `unreachable` - The step could not be reached because a prerequisite prevented execution.
 */
export type StepState =
  | "pending"
  | "running"
  | "completed"
  | "failed"
  | "rolling-back"
  | "rolled-back"
  | "rollback-failed"
  | "skipped"
  | "unreachable";


/**
 * A workflow definition containing its steps and current states.
 *
 * The workflow runner is responsible for validating dependencies, executing
 * steps in dependency order, updating the context, and rolling back completed
 * steps when execution fails.
 *
 * @typeParam StepNames Union of valid step names in the workflow.
 * @typeParam InputData the input data object type
 * @typeParam OutputData mapping of the result data
 */
export interface Workflow<
  StepName extends string,
  InputData extends Record<StepName, any>,
  OutputData extends Record<StepName, any>,
> {
  /**
   * identifier of the workflow
   * the identifier is used for visuzal workflow representation
   */
  readonly id: string;
  /**
   * Steps indexed by their unique names.
   */
  readonly steps: StepMap<StepName, InputData, OutputData>;
  /**
   * Prepare the workflow execution
   */
  prepare(input: InputData): ExecutedWorkflow<StepName, OutputData>;
}

/**
 * Dictionary of workflow steps keyed by their unique names.
 *
 * Using a mapped type makes the set of allowed step names explicit and lets
 * TypeScript detect missing or unknown step keys. Object keys also prevent a
 * workflow definition from representing the same step name more than once.
 *
 * @typeParam Context Context shared by all workflow steps.
 * @typeParam StepNames Union of valid step names in the workflow.
 */
export type StepMap<StepName extends string, InputData, OutputData extends Record<StepName, unknown>> = {
  readonly [Name in StepName]: Step<StepName, Name, Input, Results>;
};

/**
 * the execution state of the whole workflow
 */
export type ExecutedWorkflowState =
  | "running"
  | "completed"
  | "error"
  | "rolling-back"
  | "rolled-back"
  | "rollback-failed";

/**
 * one-shot execution of the workflow. After usage it cannot be used again!
 */
export interface ExecutedWorkflow<
  StepName extends string,
  OutputData extends Record<StepName, unknown>
> {
  /**
   * stream the execution progress
   */
  readonly progress$: Observable<ExecutionProgressUpdate<StepNames, Results> | ExecutionRollbackProgressUpdate<StepNames, Results> | ExecutionResult<StepNames, Results> | ExecutionRollbackResult<StepNames, Results> | ExecutionRollbackError<StepNames, Results>>;
  /**
   * if the state is undefined, the execution was not started yet.
   */
  readonly state?: ExecutedWorkflowState;
  /**
   * execute the workflow with given input and return the Result.
   *
   * The notifications are streamed into the `progress$` observable.
   *
   * The stream is series of `ExecutionProgressUpdate`.
   *
   * The last item of the observable delivers `ExecutionResult`: the execution succeeded
   *
   * If the execution failed, the `ExecutionError` is thrown as the error.
   *
   * If the `started` flag is `true`, call of this methods ends with an `Error`.
   */
  start(): void;
  /**
   * rollback finished steps. The state update feed is sent into the `progress$` observable.
   */
  rollback(): void;

  /**
   * mark workflow as completed and close the `progress$` observable.
   */
  complete(): void;
  /**
   * get current step statuses
   */
  getCurrentStepStatuses(): StepStatuses<StepNames>;
}
