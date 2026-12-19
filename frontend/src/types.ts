export interface Device {
  id: string;
  name: string;
  location: string;
  status: "online" | "stale" | "offline";
  last_seen_at: string | null;
  last_seq: number;
  created_at: string;
}

export interface DeviceEvent {
  id: number;
  event_id: string;
  device_id: string;
  seq: number;
  occurred_at: string;
  received_at?: string;
  type: string;
  payload: Record<string, unknown>;
}

export interface Rule {
  id: number;
  name: string;
  rule_type: "threshold" | "silence" | "event_type";
  enabled: boolean;
  severity: "info" | "warning" | "critical";
  scope_type: "all" | "location" | "device";
  scope_value: string | null;
  config: Record<string, unknown>;
  created_at: string;
}

export interface Incident {
  id: number;
  rule_id: number;
  rule_name?: string;
  rule_type?: string;
  device_id: string;
  device_location?: string;
  state: "open" | "acknowledged" | "resolved";
  severity: "info" | "warning" | "critical";
  summary: string;
  occurrence_count: number;
  opened_at: string;
  last_occurred_at: string;
  acknowledged_at: string | null;
  acknowledged_by: string | null;
  resolved_at: string | null;
  resolved_by: string | null;
}

export interface RuleEvaluation {
  id: number;
  rule_id: number;
  rule_name: string;
  event_id: number | null;
  device_id: string;
  matched: boolean;
  reason: string;
  outcome: string;
  incident_id: number | null;
  evaluated_at: string;
}

export interface Stats {
  events_per_min: number;
  open_incidents: number;
  queue_depth: number;
  failed_jobs: number;
  notification_failures: number;
}

export interface FailuresData {
  failed_jobs: Array<{
    id: number;
    event_row_id: number;
    event_id: string;
    device_id: string;
    type: string;
    attempts: number;
    max_attempts: number;
    last_error: string;
    updated_at: string;
  }>;
  notifications: Array<{
    id: number;
    incident_id: number;
    channel: string;
    target: string;
    status: "pending" | "sent" | "dead_letter";
    attempts: number;
    max_attempts: number;
    last_error: string | null;
    created_at: string;
    sent_at: string | null;
  }>;
}

export function nextBackoffMs(attempt: number): number {
  return Math.min(30000, 1000 * Math.pow(2, Math.min(attempt, 5)));
}
