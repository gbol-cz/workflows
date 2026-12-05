import {BehaviorSubject, Observable, ReplaySubject} from "rxjs";
import {ExecutedWorkflow, StepExecutionNode, ExecutionProgressMessage, StepMap, Workflow, ExecutionStatus, Step} from "./public-types.js"
import {buildDependencyMap} from "./utils.js";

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
 * accepts a step map and return linearized step names
 */
function getLinearizedStepNames<StepName extends string>(steps: StepMap<StepName>): StepName[] {
  const dependencies = buildDependencyMap(Object.values(steps) as Step<StepName>[]);
  throw new Error("NotImplemented");
}
