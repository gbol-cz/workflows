/** Optional runtime information supplied while a workflow is executing. */
export interface WorkflowContext {
  readonly signal?: AbortSignal;
}

/** A framework-agnostic unit of work with typed input and output. */
export interface Workflow<TInput, TOutput> {
  readonly id: string;
  execute(input: TInput, context?: WorkflowContext): TOutput | Promise<TOutput>;
}

/** Create a workflow while preserving its input and output types. */
export function defineWorkflow<TInput, TOutput>(
  workflow: Workflow<TInput, TOutput>,
): Workflow<TInput, TOutput> {
  if (!workflow.id.trim()) {
    throw new Error("A workflow must have a non-empty id.");
  }

  return workflow;
}
