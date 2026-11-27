// Wire types (snake_case, as in proto/rewind/v1/rewind.proto) and the event
// payload shapes shared with the Go engine.

export interface TaskToken {
  run_id: string;
  job_id: number;
  lease_token: number;
}

export interface PbRun {
  id: string;
  workflow_type: string;
  task_queue: string;
  input_json: string;
  status: 'running' | 'completed' | 'failed' | 'cancelled';
  result_json: string;
  error: string;
  cancel_requested: boolean;
  cancel_reason: string;
  created_at: string;
  updated_at: string;
  completed_at: string;
}

export interface PbEvent {
  seq: number;
  type: string;
  /** Position of the workflow call; -1 for run-level events. */
  command_id: number;
  name: string;
  payload_json: string;
  lease_token: number;
  created_at: string;
}

export type EventType =
  | 'WorkflowStarted' | 'StepCompleted' | 'StepFailed' | 'TimerStarted' | 'TimerFired'
  | 'SignalReceived' | 'WorkflowCompleted' | 'WorkflowFailed' | 'WorkflowCancelled';

// Payload shapes (identical to internal/engine/events.go).
export interface StepCompletedPayload { output: unknown }
export interface StepFailedPayload { attempt: number; error: string; final: boolean; next_retry_at?: string }
export interface TimerStartedPayload { fire_at: string; duration_ms: number }
export interface SignalReceivedPayload { signal_id: number; value: unknown }
