import {BehaviorSubject, catchError, concatMap, filter, last, map, Observable, of, OperatorFunction, take, takeLast, tap} from "rxjs";
import {ExecutedWorkflow, StepExecutionNode, ExecutionProgressMessage, StepMap, Workflow, ExecutionStatus, Step, StepCardinality, ExecutedWorkflowState} from "./public-types.js"
import {buildDependencyMap, isOperationStep} from "./utils.js";

export class WorkflowImpl<
  StepNames extends string,
  InputData extends Record<StepNames, any>,
  OutputData extends Record<StepNames, any>
> implements Workflow<StepNames, InputData, OutputData> {
  constructor(readonly id: string, readonly steps: Readonly<StepMap<StepNames>>) {
  }

  prepare(input: InputData): ExecutedWorkflow<StepNames, OutputData> {
    throw new Error("NotImplemented");
  }
}


export class ExecutedWorkflowImpl<StepName extends string, InputData extends Record<StepName, any>, OutputData extends Record<StepName, any>> implements ExecutedWorkflow<StepName, OutputData> {

  readonly progress$: Observable<ExecutionProgressMessage<OutputData>>;

  private progressFeeder: BehaviorSubject<ExecutionProgressMessage<OutputData>>;

  private constructor(private workflow: Workflow<StepName, InputData, OutputData>, private input: InputData) {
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
    this.updateExecutionState("running");

    let status = this.progressFeeder.getValue().status;
    let stepExecutionOrder = status.nodes.map(n => n.id);

    let observable = of(status);

    for (const stepName of stepExecutionOrder) {
      observable = observable.pipe(
        this.buildStepExecution(stepName)
      );
    }

    observable.subscribe({
      next: result => {
        throw new Error("NotImplemented");
      },
      error: err => {
        throw new Error("NotImplemented");
      },
      complete: () => {
        throw new Error("NotImplemented");
      }
    });

    return this.progressFeeder.asObservable();
  }

  rollback(): Observable<ExecutionProgressMessage<OutputData>> {
    throw new Error("NotImplemented");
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
          if (step.skipIf && step.skipIf(this.input, this.progressFeeder.getValue().status.output)) {
            return of(this.notifyNodeProgress(node.withState("skipped")));
          }
          if (!checkDependencies(this.progressFeeder.getValue().status.nodes, node)) {
            return of(this.notifyNodeProgress(node.withState("unreachable")));
          }
          // execute the operation
          node = node.withState("running");
          this.notifyNodeProgress(node);
          return step.operation.execute(node.input).pipe(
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
                node = node.withMessage(progress.message).withState("failed");
                this.notifyNodeProgress(node);
                throw progress.error
              }
            }),
            // take the "complete" message
            filter(progress => progress.type === "complete"),
            // At least one message MUST be emitted. This is contract.
            take(1),
            map(progress => {
              node = node!.withOutput(progress.output).withProgress(1).withState("completed");
              this.notifyNodeProgress(node);
              return this.notifyOutputUpdate(node.definition.step as Step<StepName>, progress.output)
            }),
            // if an error is thrown, decide what to do next
            catchError(err => {
              // mark step as failed first
              node = node.withState("failed").withError(err);
              const newStatus = this.notifyNodeProgress(node);
              if ((step.errorHandling ?? "rollback") === "rollback") {
                // do not contiue, propagate error. Logic upside of this level runs rollback
                throw err;
              }
              return of(newStatus);
            })
          )
        })
      );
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
    const output = this.progressFeeder.getValue().status.output;
    if (isOperationStep(step)) {
      if (step.cardinality === "single") {
        output[step.name] = data;
      } else if (step.cardinality === "array") {
        if (output[step.name] === undefined) {
          output[step.name] = [] as any;
        }
        output[step.name].push(data);
      }
    }
    return this.notifyProgressStatus({output});
  }

  /**
   * update the workflow execution state and emit the update
   */
  private updateExecutionState(state: ExecutedWorkflowState): ExecutionStatus<OutputData> {
    return this.notifyProgressStatus({state});
  }

  private notifyNodeProgress(node: StepExecutionNode): ExecutionStatus<OutputData> {
    const nodes = this.progressFeeder.getValue().status.nodes.map(n => n.id === node.id ? node : n);
    return this.notifyProgressStatus({nodes});
  }

  private notifyProgressStatus(statusUpdate: Partial<ExecutionStatus<OutputData>>): ExecutionStatus<OutputData> {
    let currentStatus = this.progressFeeder.getValue().status;
    const newStatus: ExecutionStatus<OutputData> = {
      ...currentStatus,
      ...statusUpdate,
    }

    this.progressFeeder.next({
      type: "progress",
      status: newStatus
    });
    return newStatus;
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
  throw new Error("NotImplemented");
}
