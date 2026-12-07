import {BehaviorSubject, catchError, concatMap, defaultIfEmpty, defer, filter, first, last, map, Observable, of, OperatorFunction, take, takeLast, takeUntil, takeWhile, tap} from "rxjs";
import {ExecutedWorkflow, StepExecutionNode, ExecutionProgressMessage, StepMap, Workflow, ExecutionStatus, Step, StepCardinality, ExecutedWorkflowState, OperationProgress, COMPLETED_WORKFLOW_STATES} from "./public-types.js"
import {buildDependencyMap, isOperationStep, normalizeDependency} from "./utils.js";

export class WorkflowImpl<
  StepNames extends string,
  InputData extends Record<StepNames, any>,
  OutputData extends Record<StepNames, any>
> implements Workflow<StepNames, InputData, OutputData> {
  constructor(readonly id: string, readonly steps: Readonly<StepMap<StepNames>>) {
  }

  prepare(input: InputData): ExecutedWorkflow<StepNames, OutputData> {
    return new ExecutedWorkflowImpl(this, input);
  }
}


export class ExecutedWorkflowImpl<StepName extends string, InputData extends Record<StepName, any>, OutputData extends Record<StepName, any>> implements ExecutedWorkflow<StepName, OutputData> {

  readonly progress$: Observable<ExecutionProgressMessage<OutputData>>;

  private progressFeeder: BehaviorSubject<ExecutionProgressMessage<OutputData>>;

  constructor(private workflow: Workflow<StepName, InputData, OutputData>, private input: InputData) {
    const executionPlan = buildExecutionPlan(workflow, input);
    const initialStatus: ExecutionStatus<OutputData> = {
      state: "not-started",
      nodes: executionPlan,
      output: {}
    }
    const initialProgress: ExecutionProgressMessage<OutputData> = {
      type: "progress",
      status: initialStatus
    };
    this.progressFeeder = new BehaviorSubject<ExecutionProgressMessage<OutputData>>(initialProgress);
    this.progress$ = this.progressFeeder.asObservable();
  }

  start(): Observable<ExecutionProgressMessage<OutputData>> {
    if (this.progressFeeder.getValue().status.state !== "not-started") {
      throw new Error("Execution cannot be started twice");
    }
    this.notifyExecutionStateChange("running");

    let status = this.progressFeeder.getValue().status;
    let nodeExecutionOrder = status.nodes.map(n => n.id);
    let observable = of(status);

    for (const nodeId of nodeExecutionOrder) {
      observable = observable.pipe(
        this.buildStepExecution(nodeId),
      );
    }

    observable.pipe(
      last(),
    ).subscribe({
      next: result => {
        this.notifyCompletion(result.output as OutputData);
      },
      error: err => {
        console.error("Workflow execution error", err);
        if (err instanceof NodeError) {
          this.notifyError(err, err.node, err.message);
        } else {
          this.notifyError(err);
        }
        // execution compensation operation
        this.rollback();
      },
      complete: () => {
        console.log("Workflow execution is complete");
      }
    });

    return this.progressFeeder.asObservable().pipe(
      first(),
    );
  }

  rollback(): Observable<ExecutionProgressMessage<OutputData>> {
    const status = this.progressFeeder.getValue().status;
    const currentState = status.state;
    if (currentState !== "error" && currentState !== "completed") {
      throw new WorkflowRuntimeError(undefined, "Workflow must be in 'error' or 'completed' state to run the rollback");
    }

    const executionOrder = status.nodes.filter(s => s.state === "completed").reverse().map(n => n.id);
    let observable = of(status);

    for (const nodeId of executionOrder) {
      observable = observable.pipe(
        this.buildStepRollback(nodeId),
      );
    }

    observable.pipe(
      last(),
    ).subscribe({
      next: (status) => {
        this.notifyRollbackCompleted(!status.nodes.find(n => n.state === "rollback-failed"));
      },
      complete: () => {
        console.info("Rollback finished")
      },
      error: (err: Error) => {
        console.error("Rollback error", err);
        this.notifyRollbackError(err);
      }
    })
    return this.progressFeeder.asObservable().pipe(
      tap(console.log),
      takeWhile(m => !COMPLETED_WORKFLOW_STATES.includes(m.status.state), true),
    );
  }

  complete(): void {
    this.progressFeeder.complete();
  }

  getCurrentStatus(): ExecutionStatus<OutputData> {
    return this.progressFeeder.getValue().status;
  }

  /**
   * build the step exection pipe
   */
  private buildStepExecution(nodeId: string): OperatorFunction<ExecutionStatus<OutputData>, ExecutionStatus<OutputData>> {
    return inp => {
      return inp.pipe(
        concatMap(status => {
          // get the node from status
          let node = this.getNodeById(status.nodes, nodeId);
          const step = node.definition.step;

          // check the node type is supported (only operation node is supported now)
          if (!isOperationStep(step)) {
            throw new Error("Unsupported step type");
          }
          if (!checkDependencies(status.nodes, node)) {
            return of(this.notifyNodeProgress(node.withState("unreachable")));
          }
          // execute the operation
          node = node.withState("running");
          this.notifyNodeProgress(node);
          return of(status).pipe(
            concatMap(status => {
              let skip: boolean;
              try {
                skip = !!step.skipIf && step.skipIf(this.input, status.output);
              } catch (err) {
                throw new WorkflowRuntimeError(err);
              }
              if (skip) {
                return of(this.notifyNodeProgress(node.withState("skipped")));
              }

              return defer(() => {
                const operationInput = step.preprocess
                  ? step.preprocess(node!.input, status.output)
                  : node!.input;
                return step.operation.execute(operationInput);
              }).pipe(
                // notify progress
                tap(progress => {
                  if (progress.type === "progress") {
                    node = node!.withProgress(progress.progress).withMessage(progress.message);
                    this.notifyNodeProgress(node);
                  }
                }),
                // catch error
                tap(progress => {
                  if (progress.type === "error") {
                    throw new OperationError(progress.error, progress.message);
                  }
                }),
                // take the "complete" message
                filter(progress => progress.type === "complete"),
                // fix of operation does not emit any `complete` message
                defaultIfEmpty({
                  type: "complete",
                  output: undefined,
                } as OperationProgress<unknown>),
                // take the last message
                last(),
                map(progress => {
                  if (progress.type !== "complete") {
                    throw new WorkflowRuntimeError(undefined, "Invalid message received to the operation evailuation logic");
                  }
                  node = node!.withOutput(progress.output).withProgress(1).withState("completed");
                  this.notifyNodeProgress(node);
                  return this.notifyOutputUpdate(node.definition.step as Step<StepName>, progress.output)
                }),
                // if an error is thrown, decide what to do next
                catchError(err => {
                  // mark step as failed first
                  node = node.withState("failed");
                  let message: string | undefined = undefined;

                  if (err instanceof OperationError) {
                    node = node.withError(err.error).withMessage(err.message);
                    message = err.message;
                  } else {
                    node = node.withError(err);
                  }
                  const newStatus = this.notifyNodeProgress(node);
                  if ((step.errorHandling ?? "rollback") === "rollback") {
                    // do not contiue, propagate error. Logic upside of this level runs rollback
                    throw new NodeError(node, err, message);
                  }
                  return of(newStatus);
                })
              )
            })
          );
        })
      );
    }
  }

  private buildStepRollback(nodeId: string): OperatorFunction<ExecutionStatus<OutputData>, ExecutionStatus<OutputData>> {
    return inp => {
      return inp.pipe(
        concatMap(status => {
          const node = this.getNodeById(status.nodes, nodeId);
          if (node.state !== "completed") {
            console.warn(`State of node '${nodeId}' is not 'completed'! Skipping rollback`);
            return of(status);
          }
          const step = node.definition.step;
          // check the node type is supported (only operation node is supported now)
          if (!isOperationStep(step)) {
            // this should never happens!!!
            throw new Error("Unsupported step type");
          }
          if (!step.operation.rollback) {
            /// the step cannot be rollbacked
            console.info(`Node '${nodeId}' rollback cannot be performed. No rollback logic is defined`);
            return of(status);
          }
          return step.operation.rollback(this.input, status.output).pipe(
            defaultIfEmpty(undefined),
            last(),
            map(() => {
              return this.notifyNodeProgress(node.withState("rolled-back"))
            }),
            catchError(err => {
              return of(this.notifyNodeProgress(node.withState("rollback-failed").withError(err)))
            })
          )
        })
      )
    }
  }

  private getNodeById(nodes: StepExecutionNode[], nodeId: string): StepExecutionNode {
    let node = nodes.find(n => n.id === nodeId);
    if (!node) {
      throw new Error(`Critical error: node '${nodeId}' is not defined`);
    }
    return node;
  }

  private notifyOutputUpdate(step: Step<StepName, string>, data: any): ExecutionStatus<OutputData> {
    const output = {...this.progressFeeder.getValue().status.output};
    if (isOperationStep(step)) {
      if (step.cardinality === "single") {
        output[step.name] = data;
      } else if (step.cardinality === "array") {
        if (output[step.name] === undefined) {
          output[step.name] = [] as any;
        }
        output[step.name] = [...output[step.name] as any[], data] as any;
      }
    }
    return this.notifyProgressStatus({output});
  }

  /**
   * update the workflow execution state and emit the update
   */
  private notifyExecutionStateChange(state: ExecutedWorkflowState): ExecutionStatus<OutputData> {
    return this.notifyProgressStatus({state});
  }

  private notifyCompletion(output: OutputData): ExecutionStatus<OutputData> {
    const msg: ExecutionProgressMessage<OutputData> = {
      type: "completed",
      output,
      status: {
        ...this.progressFeeder.getValue().status,
        state: "completed",
      },
    };

    this.sendNotification(msg);
    return msg.status;
  }

  private notifyRollbackCompleted(withErrors: boolean): ExecutionStatus<OutputData> {
    const msg: ExecutionProgressMessage<OutputData> = {
      type: "rollback-completed",
      status: {
        ...this.progressFeeder.getValue().status,
        state: withErrors ? "rollback-error" : "rolled-back",
      },
    };
    this.sendNotification(msg);
    return msg.status;
  }

  private notifyRollbackError(error: Error): ExecutionStatus<OutputData> {
    const msg: ExecutionProgressMessage<OutputData> = {
      type: "rollback-error",
      status: {
        ...this.progressFeeder.getValue().status,
        state: "rollback-error",
      },
      error,
      message: error.message
    };
    this.sendNotification(msg);
    return msg.status;
  }

  private notifyError(error: unknown, failedNode?: StepExecutionNode, message?: string): ExecutionStatus<OutputData> {
    const msg: ExecutionProgressMessage<OutputData> = {
      type: "error",
      error,
      failedNode,
      message,
      status: {
        ...this.progressFeeder.getValue().status,
        state: "error",
      },
    };

    this.sendNotification(msg);
    return msg.status;
  }

  private notifyNodeProgress(node: StepExecutionNode): ExecutionStatus<OutputData> {
    const nodes = this.progressFeeder.getValue().status.nodes.map(n => n.id === node.id ? node : n);
    return this.notifyProgressStatus({nodes});
  }

  private notifyProgressStatus(statusUpdate: Partial<ExecutionStatus<OutputData>>): ExecutionStatus<OutputData> {
    let currentStatus: ExecutionStatus<OutputData>;
    try {
      currentStatus = this.progressFeeder.getValue().status;
    } catch (err) {
      throw new WorkflowRuntimeError(err);
    }
    const newStatus: ExecutionStatus<OutputData> = {
      ...currentStatus,
      ...statusUpdate,
    }
    this.sendNotification({
      type: "progress",
      status: newStatus
    });
    return newStatus;
  }

  private sendNotification(msg: ExecutionProgressMessage<OutputData>): void {
    try {
      this.progressFeeder.next(msg);
    } catch (err) {
      console.error("Cannot notify the feeder with new progress message", msg);
    }
  }
}


/**
 * local operation error wrapper for the error propagation
 */
class OperationError extends Error {
  constructor(readonly error: unknown, message?: string) {
    super(message);
  }
}

/**
 * node fail error
 */
class NodeError extends Error {
  constructor(readonly node: StepExecutionNode, readonly error: unknown, message?: string) {
    super(message);
  }
}

/**
 * whole workflow fails because of some horrible programming error
 */
class WorkflowRuntimeError extends Error {
  constructor(readonly error?: unknown, message?: string) {
    super(message);
  }
}


/**
 * build execution plan for a workflow.
 *
 * Steps with nested workflows are expanded into the single plan
 */
function buildExecutionPlan<
  StepName extends string,
  InputData extends Record<StepName, any>
>(
  workflow: Workflow<StepName, InputData, any>,
  input: InputData,
): StepExecutionNode[] {
  let result: StepExecutionNode[] = [];
  const orderedStepNames = getLinearizedStepNames(workflow.steps);

  for (const name of orderedStepNames) {
    const step = workflow.steps[name];

    if (isOperationStep(step)) {
      // the step is single operation
      const inputs = prepareInputData(input[step.name], step.cardinality);
      for (const singleInput of inputs) {
        result.push(StepExecutionNode.new(workflow, step, singleInput))
      }
    } else {
      throw new Error("Unsupported workflow operation definition object")
    }
  }

  return result;
}


function prepareInputData<Input, Cardinality extends StepCardinality>(
  inputData: Cardinality extends "single" ? Input : Input[],
  cardinality: Cardinality,
): Input[] {
  if (cardinality === "single") {
    return [inputData as Input];
  }

  return inputData as Input[];
}

/**
 * accepts a step map and return linearized step names
 */
function getLinearizedStepNames<StepName extends string>(
  stepMap: StepMap<StepName>,
): StepName[] {
  const toProcess: Step<StepName>[] = Object.values(stepMap);
  toProcess.sort((a, b) => a.name.localeCompare(b.name));

  const dependencies = buildDependencyMap(toProcess);
  const result: StepName[] = [];

  while (toProcess.length > 0) {
    const index = toProcess.findIndex(step =>
      dependencies[step.name].every(dependency =>
        result.includes(dependency.step),
      ),
    );

    if (index === -1) {
      throw new Error("Cannot resolve dependencies");
    }

    const [step] = toProcess.splice(index, 1);
    result.push(step.name);
  }

  return result;
}

/**
 * check node can be executed
 */
function checkDependencies(nodes: StepExecutionNode[], testedNode: StepExecutionNode): boolean {
  const dependencies = testedNode.definition.step.dependencies?.map(d => normalizeDependency(d)).filter(d => d.required) ?? [];
  const statusLookup: {[key: string]: boolean} = {};

  for (const node of nodes) {
    const name = node.definition.step.name;
    statusLookup[name] = node.state === "completed" || statusLookup[name];
  }
  return dependencies.every(d => !!statusLookup[d.step]);
}
