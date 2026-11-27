/** The worker no longer holds the task's lease; its work must be dropped. */
export class LeaseLostError extends Error {
  constructor(message = 'lease lost') {
    super(message);
    this.name = 'LeaseLostError';
  }
}

/**
 * Thrown by ctx.step when the step failed on its last attempt (or with a
 * non-retryable error). Replayed identically from history.
 */
export class StepError extends Error {
  readonly stepName: string;
  readonly attempts: number;
  constructor(stepName: string, attempts: number, message: string) {
    super(`step "${stepName}" failed after ${attempts} attempt(s): ${message}`);
    this.name = 'StepError';
    this.stepName = stepName;
    this.attempts = attempts;
  }
}

/**
 * Throw from a step to fail it immediately without retries.
 */
export class NonRetryableError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'NonRetryableError';
  }
}

/**
 * Throw from workflow code to fail the run on purpose. Any other error thrown
 * by workflow code (outside steps) is treated as a bug: the task is retried
 * and history is left untouched, so a fix can be deployed.
 * (StepError also fails the run, so a step that exhausted its retries ends the
 * run unless the workflow catches it.)
 */
export class WorkflowError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'WorkflowError';
  }
}

/** The workflow code no longer matches the run's recorded history. */
export class NondeterminismError extends Error {
  constructor(runId: string, commandId: number, recorded: string, code: string) {
    super(
      `nondeterminism in run ${runId} at command ${commandId}: history has ${recorded} but the workflow code now calls ${code} ` +
        '(the workflow definition changed while this run was in progress; deploy the previous version ' +
        'for in-flight runs or start new runs for the new version)',
    );
    this.name = 'NondeterminismError';
  }
}
