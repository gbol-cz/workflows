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
 * Defines whether a step processes one input or an input array.
 */
export type StepCardinality = "single" | "array";

/**
 * Defines what happens when one item of a multi-data step fails.
 *
 * `continue` - mark the item as failed and continue with the remaining items.
 * `stop` - mark the item as failed, complete the step, and do not process remaining items.
 * `rollback` - stop processing new items and roll back completed items.
 */
export type ArrayExecutionErrorPolicy = "continue" | "stop" | "rollback";

/**
 * A dependency on another workflow step.
 *
 * A string dependency is required. Use the object form to allow a dependency
 * to fail or be skipped without preventing this step from running.
 */
export type StepDependency<Name extends string> =
  | Name
  | {
    readonly step: Name;
    readonly required?: boolean;
  };

/**
 * A named workflow stage that adapts a reusable operation to the workflow.
 *
 * @typeParam StepNames list of all step names.
 * @typeParam Name Literal name of this step.
 * @typeParam Input Workflow input type.
 * @typeParam Results Workflow results type.
 */
export interface Step<
  Name extends string,
  Dependency extends string = never,
> {
  /**
   * Unique step name used for dependencies, state, and result storage.
   */
  readonly name: Name;
  /**
   * Steps that must resolve before this step can execute.
   *
   * String dependencies are required. Object dependencies can set
   * `required: false` to allow a failed or skipped dependency.
   */
  readonly dependencies?: readonly StepDependency<Dependency>[];
  /**
   * Error handling behavior when the step fails. Defaults to `rollback`.
   */
  readonly errorHandling?: StepErrorHandling;
  /**
   * optional callback for checking if the step should be skipped
   */
  readonly skipIf?: (inputData: Record<Name | Dependency, unknown>, outputData: Record<Name | Dependency, unknown>) => boolean;
}

export interface SingleStep {
  readonly cardinality: "single";
}

export interface ArrayStep {
  readonly cardinality: "array";
  /**
   * Defines item-level failure handling. Defaults to `rollback`.
   */
  readonly arrayExecutionErrorPolicy?: ArrayExecutionErrorPolicy;
}

export type StepExecutionMode = SingleStep | ArrayStep;

/**
 * A step that executes a reusable operation.
 */
export type OperationStep<
  Name extends string,
  Input,
  Output,
  Dependency extends string = never,
> = Step<Name, Dependency> & StepExecutionMode & {
  readonly kind: "operation";
  readonly operation: StepOperation<Input, Output>;
  /**
   * preprocess step before the operation is performed
   *
   * can initialize some deferred parts of initialization from output data of steps done before this one
   */
  readonly preprocess?: (input: Input, partialOutput: Record<Dependency, unknown>) => Input
};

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
export type StepMap<StepName extends string> = {
  readonly [Name in StepName]: Step<Name, StepName>;
};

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
  readonly steps: Readonly<StepMap<StepName>>;
  /**
   * Prepare the workflow execution
   */
  prepare(input: InputData): ExecutedWorkflow<StepName, OutputData>;
}

/**
 * the execution state of the whole workflow
 */
export type ExecutedWorkflowState =
  | "not-started"
  | "running"
  | "completed"
  | "error"
  | "rolling-back"
  | "rolled-back"
  | "rollback-error";

/**
 * when the workflow is in one of this states, it is considered as completed.
 * note: the `error` state is not considered as `complete` state because just after it the rollback is run.
 */
export const COMPLETED_WORKFLOW_STATES: ReadonlyArray<ExecutedWorkflowState> = ["completed", "rolled-back", "rollback-error"];

/**
 * one-shot execution of the workflow. After usage it cannot be used again but could be rollbacked.
 */
export interface ExecutedWorkflow<
  StepName extends string,
  OutputData extends Record<StepName, unknown>
> {
  /**
   * stream the execution progress. Always return last known state as the first item.
   */
  readonly progress$: Observable<ExecutionProgressMessage<OutputData>>;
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
   *
   * Returns copy of the `progress$`
   */
  start(): Observable<ExecutionProgressMessage<OutputData>>;
  /**
   * rollback finished steps. The state update feed is sent into the `progress$` observable.
   *
   * Returns copy of the `progress$`
   */
  rollback(): Observable<ExecutionProgressMessage<OutputData>>;

  /**
   * mark workflow as completed and close the `progress$` observable.
   */
  complete(): void;
  /**
   * return current state of the execution
   */
  getCurrentStatus(): ExecutionStatus<OutputData>;
}

/**
 * messages fed by the `progress$`
 */
export type ExecutionProgressMessage<OutputData> =
  | {
    type: "progress"
    status: ExecutionStatus<OutputData>,
  }
  | {
    type: "completed",
    status: ExecutionStatus<OutputData>,
    output: OutputData,
  }
  | {
    type: "error",
    status: ExecutionStatus<OutputData>,
    error: unknown,
    failedNode?: StepExecutionNode,
    message?: string,
  }
  | {
    type: "rollback-completed",
    status: ExecutionStatus<OutputData>,
  }
  | {
    type: "rollback-error",
    status: ExecutionStatus<OutputData>,
    error: unknown,
    message?: string,
  };


export interface ExecutionStatus<OutputData> {
  state: ExecutedWorkflowState;
  output: Partial<OutputData>
  nodes: StepExecutionNode[]
}

/** Definition reference used to represent an execution node in the UI. */
export interface StepExecutionDefinition {
  readonly workflow: Workflow<string, Record<string, any>, Record<string, any>>;
  readonly step: Step<string, string>;
}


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
export type NodeState =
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
 * a single execution step of executed workflow.
 * It has reference to the original step definition and workflow definition (a workflow execution
 * can has nodes from multiple workflows because of nesting).
 * A single step definition can has multiple `StepExecutionNode` when `cardinality` is `array`.
 */
export class StepExecutionNode {
  private static nextId = 1;

  /**
   * unique step id
   */
  readonly id: string;

  /**
   * Definition references used for UI representation.
   */
  readonly definition: StepExecutionDefinition;

  /**
   * Input prepared specifically for this execution node.
   */
  readonly input: unknown;

  /**
   * Output produced by this node, when available.
   */
  readonly output?: unknown;

  /**
   * Error produced by this node, when execution or rollback fails.
   */
  readonly error?: unknown;

  /**
   * current step state
   */
  readonly state: NodeState;

  /**
   * the current progress in range from 0 to 1
   */
  readonly progress: number;

  /**
   * optional message
   */
  readonly message?: string;

  /** Creates an execution node with the given values. */
  private constructor(
    id: string,
    definition: StepExecutionDefinition,
    input: unknown,
    state: NodeState = "pending",
    progress = 0,
    message?: string,
    result?: unknown,
    error?: unknown,
  ) {
    this.id = id;
    this.definition = definition;
    this.input = input;
    this.state = state;
    this.progress = progress;
    this.message = message;
    this.output = result;
    this.error = error;
  }

  /** Creates a new node for the given step. */
  static new(
    workflow: Workflow<string, Record<string, any>, Record<string, any>>,
    step: Step<string, string>,
    input: unknown,
  ): StepExecutionNode {
    return new StepExecutionNode(
      `${step.name}-${StepExecutionNode.nextId++}`,
      {workflow, step},
      input,
    );
  }

  /** Returns a copy with a changed state. */
  withState(state: NodeState): StepExecutionNode {
    return new StepExecutionNode(this.id, this.definition, this.input, state, this.progress, this.message, this.output, this.error);
  }

  /** Returns a copy with changed progress. */
  withProgress(progress: number): StepExecutionNode {
    return new StepExecutionNode(this.id, this.definition, this.input, this.state, progress, this.message, this.output, this.error);
  }

  /** Returns a copy with a changed message. */
  withMessage(message: string | undefined): StepExecutionNode {
    return new StepExecutionNode(this.id, this.definition, this.input, this.state, this.progress, message, this.output, this.error);
  }

  /** Returns a copy with output. */
  withOutput(output: unknown): StepExecutionNode {
    return new StepExecutionNode(this.id, this.definition, this.input, this.state, this.progress, this.message, output, this.error);
  }

  /** Returns a copy with an error. */
  withError(error: unknown): StepExecutionNode {
    return new StepExecutionNode(this.id, this.definition, this.input, this.state, this.progress, this.message, this.output, error);
  }
}
