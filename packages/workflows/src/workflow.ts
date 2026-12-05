import {BehaviorSubject, Observable, ReplaySubject} from "rxjs";
import {ExecutedWorkflow, StepExecutionNode, ExecutionProgressMessage, StepMap, Workflow, ExecutionStatus, Step, StepCardinality} from "./public-types.js"
import {buildDependencyMap, isOperationStep, isWorkflowStep} from "./utils.js";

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


type ExecutionPlan = (StepExecutionNode | ExecutionPlan)[]


export class ExecutedWorkflowImpl<StepName extends string, InputData extends Record<StepName, any>, OutputData extends Record<StepName, any>> implements ExecutedWorkflow<StepName, OutputData> {

  readonly progress$: Observable<ExecutionProgressMessage<OutputData>>;

  private progressFeeder: BehaviorSubject<ExecutionProgressMessage<OutputData>>;

  private constructor(private workflow: Workflow<StepName, InputData, OutputData>, private input: InputData) {
    const executionPlan = this.buildExecutionPlan();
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
    throw new Error("NotImplemented");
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

  private buildExecutionPlan(): StepExecutionNode[] {
    const orderedStepNames = getLinearizedStepNames(this.workflow.steps);
    const result: StepExecutionNode[] = [];

    return result;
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
): ExecutionPlan {
  let result: ExecutionPlan = [];
  const orderedStepNames = getLinearizedStepNames(workflow.steps);

  for (const name of orderedStepNames) {
    const step = workflow.steps[name];

    if (isOperationStep(step)) {
      // the step is single operation
      const inputs = prepareInputData(input[step.name], step.cardinality);
      for (const singleInput of inputs) {
        result.push(StepExecutionNode.new(workflow, step, singleInput))
      }
    } else if (isWorkflowStep(step)) {
      // the step is nested workflow
      const inputs: unknown[] = prepareInputData(input[step.name], step.cardinality);
      for (const singleInput of inputs) {
        const subWorkflowPlan = buildExecutionPlan(step.workflow, singleInput as Record<string, any>);
        result.push(subWorkflowPlan);
      }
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
