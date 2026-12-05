import {BehaviorSubject, concatMap, Observable, of, OperatorFunction} from "rxjs";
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
    this.updateProgressState("running");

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

  private buildStepExecution(nodeId: string): OperatorFunction<ExecutionStatus<OutputData>, ExecutionStatus<OutputData>> {
    return inp => {
      return inp.pipe(
        concatMap(status => {
          const node = status.nodes.find(n => n.id === nodeId);
          if (!node) {
            throw new Error("Critical error: node '${nodeId}' is not defined");
          }
          return of(status)
        })
      );
    }
  }

  private updateProgressState(state: ExecutedWorkflowState): void {
    const currentMsg = this.progressFeeder.getValue();
    if (currentMsg.type !== "progress") {
      throw Error("The last progress message is not type of 'progress'")
    }
    const newMsg: ExecutionProgressMessage<OutputData> = {
      type: "progress",
      status: {
        state,
        nodes: currentMsg.status.nodes,
        output: currentMsg.status.output
      }
    }
    this.progressFeeder.next(newMsg);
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
