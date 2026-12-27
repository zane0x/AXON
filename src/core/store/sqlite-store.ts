import type { CapabilityGrantStore, MonetaryAuthorizationRecord, MonetaryBudgetStore, MonetaryConflictRecord, MonetaryReceiptEvidenceRecord, MonetaryReservationRecord } from "./types.js";
import type { DispatchRecoveryStore, DispatchNoStartProof } from "./types.js";
import type { RecoverDispatchRejectionRequest, RecoverDispatchRejectionReceipt } from "../../protocol/index.js";
import type { ScopedInputReceipt, ScopedInputStore } from "../router/conversation-input.js";
import type {
  EventTriageCycleRecord,
  EventTriageEvidenceRecord,
  EventTriageKeyCounters,
  EventTriageLeaseRecord,
  EventTriageReceiptRecord,
  EventTriageStore,
} from "../router/event-triage.js";
import fs from "node:fs";
import { SqliteReturns } from "./return-channels.js";
import path from "node:path";
import Database from "better-sqlite3";
import type { ChildStartReceipt, ChildPlanLimits, ContinuationRecovery, TaskContinuationPolicy, TaskReworkPolicy } from "../../sdk/index.js";
import type {
  ArtifactRecord,
  AttemptRecord,
  AttemptStatus,
  ChildPlanControl,
  ChildPlanDispatch,
  ChildPlanRecord,
  ChildPlanStartGrant,
  ChildSlotRecord,
  EventRecord,
  EventRoutingStatus,
  ChildDispatchChoice,
  DeliveredResultRecovery,
  MessageDeliveryState,
  MessageRecord,
  MachineResultJournal,
  NotificationBinding,
  NotificationIncident,
  NotificationIncidentStore,
  NotificationRecord,
  NotificationStatus,
  Store,
  SubscriptionRecord,
  TaskDecisionRecord,
  TaskDecisionStatus,
  ContinuationCallRecord,
  ContinuationProgressRecord,
  ContinuationStore,
  GoalOwnerRecord,
  GoalOwnerStore,
  GoalArbitrationRecord,
  GoalParentHandoffRecord,
  GoalParentDecisionJob,
  GoalRootDecisionNotice,
  GoalParentNativeAssessment,
  GoalParentNativeHandoffRecord,
  GoalRootNativeDecisionJob,
  GoalReviewCase,
  TaskRecord,
  TaskReworkBinding,
  TaskReworkRebindRecord,
  TaskTimerRecord,
  TaskTimerStatus,
  TaskTriggerRecord,
  TaskTriggerStatus,
  WorkerRecord,
} from "./types.js";

function readMachineResults(db: Database.Database, after = 0, limit = 100): ReturnType<MachineResultJournal["read"]> {
  if (!Number.isSafeInteger(after) || after < 0 || !Number.isInteger(limit) || limit < 1 || limit > 1000) {
    throw new RangeError("machine results require a nonnegative safe cursor and page size 1–1000");
  }
  const events = db.prepare(`
    SELECT cursor, event_id AS eventId, task_id AS taskId, attempt_id AS attemptId,
      input_version AS inputVersion, verification_status AS verificationStatus, recorded_at AS recordedAt
    FROM machine_results WHERE cursor > ? ORDER BY cursor LIMIT ?
  `).all(after, limit) as ReturnType<MachineResultJournal["read"]>["events"];
  return { events, nextCursor: events.at(-1)?.cursor ?? after };
}

const SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS capability_grant_issuances (
  grant_id TEXT PRIMARY KEY, task_id TEXT NOT NULL, grant_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS capability_grant_task ON capability_grant_issuances(task_id);
CREATE TABLE IF NOT EXISTS capability_grant_clock (task_id TEXT PRIMARY KEY, observed_ms REAL NOT NULL);
CREATE TABLE IF NOT EXISTS capability_grant_bindings (
  grant_id TEXT PRIMARY KEY, binding_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS capability_grant_revocations (
  grant_id TEXT PRIMARY KEY, revocation_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS capability_grant_invalidations (grant_id TEXT PRIMARY KEY,invalidation_json TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS events (
  event_id TEXT PRIMARY KEY,
  source TEXT NOT NULL,
  kind TEXT NOT NULL,
  occurred_at TEXT NOT NULL,
  dedup_key TEXT UNIQUE,
  group_key TEXT,
  subscription_key TEXT,
  payload_json TEXT NOT NULL,
  raw_text TEXT,
  task_id TEXT,
  routing_status TEXT NOT NULL DEFAULT 'PENDING',
  created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS tasks (
  task_id TEXT PRIMARY KEY,
  plugin_name TEXT NOT NULL,
  title TEXT NOT NULL,
  goal TEXT NOT NULL,
  phase TEXT NOT NULL,
  status TEXT NOT NULL,
  input_version INTEGER NOT NULL,
  group_key TEXT,
  required_resources_json TEXT NOT NULL,
  required_capabilities_json TEXT NOT NULL,
  auth_scope_json TEXT NOT NULL,
  context_json TEXT NOT NULL,
  deliverable_spec_json TEXT NOT NULL,
  active_attempt_id TEXT,
  pending_input_request_json TEXT,
  approval_gate_json TEXT,
  approved_keys_json TEXT NOT NULL DEFAULT '[]',
  revoked_actions_json TEXT NOT NULL DEFAULT '[]',
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_tasks_group_status ON tasks(group_key, status);

CREATE TABLE IF NOT EXISTS child_plans (
  parent_task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
  parent_input_version INTEGER NOT NULL,
  spec_json TEXT NOT NULL,
  PRIMARY KEY (parent_task_id, parent_input_version)
);

CREATE TABLE IF NOT EXISTS child_slots (
  parent_task_id TEXT NOT NULL,
  parent_input_version INTEGER NOT NULL,
  child_key TEXT NOT NULL,
  task_id TEXT NOT NULL UNIQUE REFERENCES tasks(task_id) ON DELETE CASCADE,
  dependencies_json TEXT NOT NULL,
  approval_key TEXT,
  PRIMARY KEY (parent_task_id, parent_input_version, child_key),
  FOREIGN KEY (parent_task_id, parent_input_version)
    REFERENCES child_plans(parent_task_id, parent_input_version) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS task_child_plan_limits (
  task_id TEXT PRIMARY KEY REFERENCES tasks(task_id) ON DELETE CASCADE,
  limits_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS child_plan_control (
  parent_task_id TEXT NOT NULL,
  parent_input_version INTEGER NOT NULL,
  limits_json TEXT NOT NULL,
  source_json TEXT,
  PRIMARY KEY (parent_task_id, parent_input_version),
  FOREIGN KEY (parent_task_id, parent_input_version)
    REFERENCES child_plans(parent_task_id, parent_input_version) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS child_plan_start_grants (
  parent_task_id TEXT NOT NULL,
  parent_input_version INTEGER NOT NULL,
  idempotency_key TEXT NOT NULL,
  record_json TEXT NOT NULL,
  PRIMARY KEY (parent_task_id, parent_input_version, idempotency_key),
  FOREIGN KEY (parent_task_id, parent_input_version)
    REFERENCES child_plans(parent_task_id, parent_input_version) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS child_dispatch_exposure (
  attempt_id TEXT PRIMARY KEY REFERENCES attempts(attempt_id) ON DELETE CASCADE,
  exposed INTEGER NOT NULL DEFAULT 0 CHECK (exposed IN (0, 1))
);

CREATE TABLE IF NOT EXISTS child_start_clock (singleton INTEGER PRIMARY KEY CHECK(singleton=1), highwater INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS child_start_receipts (
  operation_id TEXT PRIMARY KEY REFERENCES attempts(attempt_id) ON DELETE CASCADE,
  task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
  receipt_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_child_start_receipt_task ON child_start_receipts(task_id);
CREATE TABLE IF NOT EXISTS child_write_resources (
  operation_id TEXT NOT NULL REFERENCES child_start_receipts(operation_id) ON DELETE CASCADE,
  resource TEXT NOT NULL,
  PRIMARY KEY (operation_id, resource)
);
CREATE INDEX IF NOT EXISTS idx_child_write_resource ON child_write_resources(resource);

CREATE TABLE IF NOT EXISTS delivered_result_recoveries (
  attempt_id TEXT PRIMARY KEY REFERENCES attempts(attempt_id) ON DELETE CASCADE,
  task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
  input_version INTEGER NOT NULL,
  status TEXT NOT NULL,
  record_json TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_result_recovery_one_adoption_per_version
  ON delivered_result_recoveries(task_id, input_version) WHERE status = 'adopted';

CREATE TABLE IF NOT EXISTS child_dispatch_choices (
  attempt_id TEXT PRIMARY KEY REFERENCES attempts(attempt_id) ON DELETE CASCADE,
  task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
  details_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_child_dispatch_choices_task ON child_dispatch_choices(task_id);

CREATE TABLE IF NOT EXISTS task_rework_policies (
  task_id TEXT PRIMARY KEY REFERENCES tasks(task_id) ON DELETE CASCADE,
  policy_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS task_rework_bindings (
  task_id TEXT PRIMARY KEY REFERENCES tasks(task_id) ON DELETE CASCADE,
  binding_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dispatch_no_start_proofs (
  attempt_id TEXT PRIMARY KEY REFERENCES attempts(attempt_id) ON DELETE CASCADE,
  proof_json TEXT,
  invalidated INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS dispatch_recovery_receipts (
  operator_id TEXT NOT NULL,
  task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
  request_key TEXT NOT NULL,
  request_json TEXT NOT NULL,
  receipt_json TEXT NOT NULL,
  dependencies_json TEXT NOT NULL,
  PRIMARY KEY (operator_id, task_id, request_key)
);

CREATE INDEX IF NOT EXISTS idx_dispatch_recovery_task ON dispatch_recovery_receipts(task_id);

CREATE TABLE IF NOT EXISTS task_rework_rebinds (
  task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
  idempotency_key TEXT NOT NULL,
  record_json TEXT NOT NULL,
  PRIMARY KEY (task_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS attempts (
  attempt_id TEXT PRIMARY KEY,
  task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
  worker_id TEXT NOT NULL,
  phase TEXT NOT NULL,
  status TEXT NOT NULL,
  execution_handle TEXT,
  dispatched_input_version INTEGER NOT NULL,
  accepted_input_version INTEGER NOT NULL,
  packet_json TEXT NOT NULL,
  last_heartbeat_at TEXT,
  last_progress_at TEXT,
  last_checkpoint_id TEXT,
  evidence_json TEXT NOT NULL,
  result_json TEXT,
  verification_json TEXT,
  error TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_attempts_worker_status ON attempts(worker_id, status);
CREATE INDEX IF NOT EXISTS idx_attempts_task ON attempts(task_id);

CREATE TABLE IF NOT EXISTS subscriptions (
  subscription_id TEXT PRIMARY KEY,
  task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
  match_type TEXT NOT NULL,
  match_key TEXT NOT NULL,
  active INTEGER NOT NULL,
  created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_subscriptions_lookup ON subscriptions(match_type, match_key, active);

CREATE TABLE IF NOT EXISTS messages (
  message_id TEXT PRIMARY KEY,
  direction TEXT NOT NULL,
  worker_id TEXT NOT NULL,
  task_id TEXT,
  attempt_id TEXT,
  msg_type TEXT NOT NULL,
  payload_json TEXT NOT NULL,
  delivery_state TEXT NOT NULL,
  detail TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_messages_outbound ON messages(direction, worker_id, delivery_state, created_at);
CREATE INDEX IF NOT EXISTS idx_messages_task ON messages(task_id, created_at);

CREATE TABLE IF NOT EXISTS workers (
  worker_id TEXT PRIMARY KEY,
  runtime TEXT NOT NULL,
  capabilities_json TEXT NOT NULL,
  online INTEGER NOT NULL,
  last_seen_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS artifacts (
  artifact_id TEXT PRIMARY KEY,
  task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
  attempt_id TEXT NOT NULL REFERENCES attempts(attempt_id) ON DELETE CASCADE,
  kind TEXT NOT NULL,
  uri TEXT NOT NULL,
  summary TEXT,
  sha256 TEXT,
  created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS machine_results (
  cursor INTEGER PRIMARY KEY AUTOINCREMENT,
  event_id TEXT NOT NULL UNIQUE,
  task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
  attempt_id TEXT NOT NULL,
  input_version INTEGER NOT NULL,
  verification_status TEXT NOT NULL CHECK (verification_status IN ('verified', 'needs_review', 'rejected')),
  recorded_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS scoped_goal_inputs (
  id TEXT PRIMARY KEY, outbound_id TEXT UNIQUE REFERENCES messages(message_id), attempt_id TEXT NOT NULL,
  version INTEGER NOT NULL, active INTEGER NOT NULL, expires_at TEXT NOT NULL,
  exposed INTEGER NOT NULL DEFAULT 0, accepted INTEGER NOT NULL DEFAULT 0, record_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS scoped_input_attempt ON scoped_goal_inputs(attempt_id,version);
CREATE INDEX IF NOT EXISTS scoped_input_expiry ON scoped_goal_inputs(expires_at) WHERE active = 1;

CREATE TABLE IF NOT EXISTS notifications (
  notification_id TEXT PRIMARY KEY,
  idempotency_key TEXT NOT NULL UNIQUE,
  task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
  attempt_id TEXT,
  kind TEXT NOT NULL,
  summary TEXT NOT NULL,
  payload_json TEXT NOT NULL,
  status TEXT NOT NULL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  binding_json TEXT
);

CREATE INDEX IF NOT EXISTS idx_notifications_pending
  ON notifications(created_at) WHERE status = 'pending';

CREATE TABLE IF NOT EXISTS notification_delivery_receipts (
  notification_id TEXT NOT NULL REFERENCES notifications(notification_id) ON DELETE CASCADE,
  notifier TEXT NOT NULL,
  PRIMARY KEY (notification_id, notifier)
);

CREATE TABLE IF NOT EXISTS notification_incidents (
  incident_id TEXT PRIMARY KEY,
  task_id TEXT NOT NULL UNIQUE REFERENCES tasks(task_id) ON DELETE CASCADE,
  record_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS task_triggers (
  trigger_id TEXT PRIMARY KEY,
  task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
  kind TEXT NOT NULL,
  dedup_key TEXT UNIQUE,
  summary TEXT,
  payload_json TEXT NOT NULL,
  status TEXT NOT NULL,
  error TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_task_triggers_status ON task_triggers(status, created_at);

CREATE TABLE IF NOT EXISTS task_timers (
  timer_id TEXT PRIMARY KEY,
  timer_key TEXT NOT NULL UNIQUE,
  task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
  fire_at TEXT NOT NULL,
  reason TEXT NOT NULL,
  payload_json TEXT NOT NULL,
  status TEXT NOT NULL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_task_timers_due ON task_timers(status, fire_at);

CREATE TABLE IF NOT EXISTS task_decisions (
  decision_id TEXT PRIMARY KEY,
  action_key TEXT UNIQUE,
  trigger_id TEXT NOT NULL,
  task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
  policy_name TEXT NOT NULL,
  trigger_kind TEXT NOT NULL,
  input_version INTEGER NOT NULL,
  proposed_action TEXT NOT NULL,
  status TEXT NOT NULL,
  reason TEXT,
  payload_json TEXT NOT NULL,
  error TEXT,
  created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_task_decisions_task ON task_decisions(task_id, created_at);

CREATE TABLE IF NOT EXISTS goal_owner_authority (
  task_id TEXT PRIMARY KEY,
  revision INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS goal_owner_bindings (
  task_id TEXT PRIMARY KEY REFERENCES tasks(task_id) ON DELETE CASCADE,
  binding_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS goal_deferred_verification (
  attempt_id TEXT PRIMARY KEY REFERENCES attempts(attempt_id) ON DELETE CASCADE,
  record_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS goal_review_cases (
  trigger_id TEXT PRIMARY KEY REFERENCES task_triggers(trigger_id) ON DELETE CASCADE,
  task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
  case_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_goal_review_cases_task ON goal_review_cases(task_id);

CREATE TABLE IF NOT EXISTS continuation_policies (
  task_id TEXT PRIMARY KEY REFERENCES tasks(task_id) ON DELETE CASCADE,
  policy_json TEXT NOT NULL,
  clock_ms REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS goal_arbitrations (
  trigger_id TEXT PRIMARY KEY REFERENCES task_triggers(trigger_id) ON DELETE CASCADE,
  case_id TEXT NOT NULL UNIQUE REFERENCES goal_review_cases(trigger_id) ON DELETE CASCADE,
  arbitration_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS goal_parent_handoffs (
  case_id TEXT PRIMARY KEY REFERENCES goal_review_cases(trigger_id) ON DELETE CASCADE,
  parent_task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
  parent_input_version INTEGER NOT NULL,
  child_task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
  child_input_version INTEGER NOT NULL,
  handoff_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_goal_parent_handoffs_inbox
  ON goal_parent_handoffs(parent_task_id, parent_input_version);

CREATE TABLE IF NOT EXISTS goal_parent_local_jobs (
  trigger_id TEXT PRIMARY KEY REFERENCES task_triggers(trigger_id) ON DELETE CASCADE,
  case_id TEXT NOT NULL UNIQUE REFERENCES goal_parent_handoffs(case_id) ON DELETE CASCADE,
  job_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS goal_parent_native_assessments (
  trigger_id TEXT PRIMARY KEY REFERENCES task_triggers(trigger_id) ON DELETE CASCADE,
  assessment_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS goal_parent_native_handoffs (
  assessment_id TEXT PRIMARY KEY REFERENCES goal_parent_native_assessments(trigger_id) ON DELETE CASCADE,
  parent_task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
  parent_input_version INTEGER NOT NULL,
  handoff_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_goal_parent_native_handoffs_inbox
  ON goal_parent_native_handoffs(parent_task_id, parent_input_version);

CREATE TABLE IF NOT EXISTS goal_root_native_local_jobs (
  trigger_id TEXT PRIMARY KEY REFERENCES task_triggers(trigger_id) ON DELETE CASCADE,
  assessment_id TEXT NOT NULL UNIQUE REFERENCES goal_parent_native_handoffs(assessment_id) ON DELETE CASCADE,
  job_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS goal_root_decision_notices (
  notice_key TEXT PRIMARY KEY,
  state TEXT NOT NULL,
  notice_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS continuation_calls (
  trigger_id TEXT PRIMARY KEY REFERENCES task_triggers(trigger_id) ON DELETE CASCADE,
  task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
  root_task_id TEXT NOT NULL REFERENCES continuation_policies(task_id) ON DELETE CASCADE,
  input_version INTEGER NOT NULL,
  attempt_id TEXT NOT NULL,
  snapshot_sha256 TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('reserved', 'returned', 'reconcile_pending', 'rejected')),
  proposal_json TEXT,
  expires_at_ms REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS continuation_recovery (
  task_id TEXT PRIMARY KEY REFERENCES tasks(task_id) ON DELETE CASCADE,
  recovery_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS continuation_progress (
  task_id TEXT PRIMARY KEY REFERENCES tasks(task_id) ON DELETE CASCADE,
  progress_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_continuation_calls_budget ON continuation_calls(root_task_id);
CREATE INDEX IF NOT EXISTS idx_continuation_calls_expiry ON continuation_calls(state, expires_at_ms);
CREATE INDEX IF NOT EXISTS idx_continuation_calls_snapshot ON continuation_calls(task_id, attempt_id, input_version, snapshot_sha256, state);

CREATE TABLE IF NOT EXISTS event_triage_clock (
  singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
  highwater_ms REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS event_triage_keys (
  scope_id TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  last_cycle INTEGER NOT NULL DEFAULT 0,
  last_fencing_token INTEGER NOT NULL DEFAULT 0,
  updated_at TEXT NOT NULL,
  PRIMARY KEY (scope_id, fingerprint)
);

CREATE TABLE IF NOT EXISTS event_triage_cycles (
  cycle_id TEXT PRIMARY KEY,
  scope_id TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  task_id TEXT NOT NULL UNIQUE REFERENCES tasks(task_id) ON DELETE CASCADE,
  cycle_number INTEGER NOT NULL,
  active INTEGER NOT NULL CHECK (active IN (0, 1)),
  initial_revision_json TEXT,
  latest_revision_json TEXT,
  evidence_count INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  closed_at TEXT,
  closed_status TEXT,
  UNIQUE (scope_id, fingerprint, cycle_number)
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_event_triage_one_active
  ON event_triage_cycles(scope_id, fingerprint) WHERE active = 1;
CREATE INDEX IF NOT EXISTS idx_event_triage_cycles_lookup
  ON event_triage_cycles(scope_id, fingerprint, cycle_number DESC);

CREATE TABLE IF NOT EXISTS event_triage_evidence (
  evidence_id TEXT PRIMARY KEY,
  cycle_id TEXT NOT NULL REFERENCES event_triage_cycles(cycle_id) ON DELETE CASCADE,
  scope_id TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
  event_id TEXT NOT NULL,
  dedup_key TEXT,
  source TEXT NOT NULL,
  kind TEXT NOT NULL,
  occurred_at TEXT NOT NULL,
  summary TEXT,
  revision_json TEXT,
  payload_sha256 TEXT NOT NULL,
  fencing_token INTEGER,
  holder_id TEXT,
  recorded_at TEXT NOT NULL,
  UNIQUE (scope_id, event_id)
);
CREATE INDEX IF NOT EXISTS idx_event_triage_evidence_cycle
  ON event_triage_evidence(cycle_id, recorded_at ASC);

CREATE TABLE IF NOT EXISTS event_triage_receipts (
  scope_id TEXT NOT NULL,
  event_id TEXT NOT NULL,
  dedup_key TEXT,
  fingerprint TEXT NOT NULL,
  request_sha256 TEXT NOT NULL,
  outcome TEXT NOT NULL CHECK (outcome IN ('created', 'adopted')),
  cycle_id TEXT NOT NULL,
  cycle_number INTEGER NOT NULL,
  task_id TEXT NOT NULL,
  evidence_id TEXT NOT NULL,
  input_version INTEGER NOT NULL,
  fencing_token INTEGER,
  recorded_at TEXT NOT NULL,
  PRIMARY KEY (scope_id, event_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_event_triage_receipts_dedup
  ON event_triage_receipts(scope_id, dedup_key) WHERE dedup_key IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_event_triage_receipts_scope
  ON event_triage_receipts(scope_id);

CREATE TABLE IF NOT EXISTS event_triage_leases (
  cycle_id TEXT PRIMARY KEY REFERENCES event_triage_cycles(cycle_id) ON DELETE CASCADE,
  scope_id TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  task_id TEXT NOT NULL UNIQUE REFERENCES tasks(task_id) ON DELETE CASCADE,
  fencing_token INTEGER NOT NULL,
  holder_id TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('active', 'released', 'closed')),
  acquired_at TEXT NOT NULL,
  renewed_at TEXT NOT NULL,
  expires_at TEXT NOT NULL,
  expires_at_ms REAL NOT NULL,
  in_flight_op_id TEXT,
  in_flight_op_state TEXT,
  in_flight_attempt_id TEXT,
  in_flight_op_detail TEXT,
  last_queried_op_id TEXT,
  last_queried_outcome TEXT,
  last_queried_at TEXT,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS monetary_authorizations (
  root_task_id TEXT NOT NULL,
  version INTEGER NOT NULL,
  authorization_id TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  request_sha256 TEXT NOT NULL,
  principal_id TEXT NOT NULL,
  cost_unit TEXT NOT NULL,
  cap_amount INTEGER NOT NULL,
  expires_at TEXT NOT NULL,
  metering_adapter TEXT NOT NULL,
  metering_principal_id TEXT NOT NULL,
  metering_revision TEXT NOT NULL,
  default_attempt_max_spend INTEGER,
  continuation_call_max_spend INTEGER,
  strategy_max_spend_json TEXT,
  status TEXT NOT NULL,
  goal_digest TEXT NOT NULL,
  scope_digest TEXT NOT NULL,
  issued_at TEXT NOT NULL,
  issued_by TEXT NOT NULL,
  reason TEXT,
  revoked_at TEXT,
  revoked_by TEXT,
  revoke_reason TEXT,
  revoke_decision_ref TEXT,
  revoke_idempotency_key TEXT,
  revoke_request_sha256 TEXT,
  PRIMARY KEY (root_task_id, version),
  UNIQUE (root_task_id, authorization_id),
  UNIQUE (root_task_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS monetary_reservations (
  reservation_id TEXT PRIMARY KEY,
  root_task_id TEXT NOT NULL,
  task_id TEXT NOT NULL,
  operation_kind TEXT NOT NULL,
  operation_id TEXT NOT NULL,
  request_sha256 TEXT NOT NULL,
  input_version INTEGER NOT NULL,
  authorization_id TEXT NOT NULL,
  authorization_version INTEGER NOT NULL,
  cost_unit TEXT NOT NULL,
  reserved_amount INTEGER NOT NULL,
  status TEXT NOT NULL,
  exposed INTEGER NOT NULL,
  reserved_at TEXT NOT NULL,
  expires_at TEXT NOT NULL,
  actual_amount INTEGER,
  overrun_amount INTEGER,
  provider_receipt_id TEXT,
  receipt_sha256 TEXT,
  metered_at TEXT,
  settled_at TEXT,
  provisional_amount INTEGER,
  provisional_receipt_id TEXT,
  provisional_metered_at TEXT,
  late_after_expiry INTEGER NOT NULL DEFAULT 0,
  late_after_revocation INTEGER NOT NULL DEFAULT 0,
  pending_reason TEXT,
  updated_at TEXT NOT NULL,
  UNIQUE (root_task_id, operation_kind, operation_id)
);

CREATE INDEX IF NOT EXISTS idx_monetary_reservations_root ON monetary_reservations(root_task_id, status);
CREATE INDEX IF NOT EXISTS idx_monetary_reservations_receipt ON monetary_reservations(root_task_id, provider_receipt_id);

CREATE TABLE IF NOT EXISTS monetary_conflicts (
  conflict_id TEXT PRIMARY KEY,
  root_task_id TEXT NOT NULL,
  reservation_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  provider_receipt_id TEXT,
  receipt_sha256 TEXT,
  incoming_amount INTEGER,
  incoming_cost_unit TEXT,
  incoming_metered_at TEXT,
  detail TEXT NOT NULL,
  recorded_at TEXT NOT NULL,
  resolved INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_monetary_conflicts_root ON monetary_conflicts(root_task_id, resolved);

CREATE TABLE IF NOT EXISTS monetary_receipt_evidence (
  reservation_id TEXT NOT NULL,
  root_task_id TEXT NOT NULL,
  provider_receipt_id TEXT NOT NULL,
  is_final INTEGER NOT NULL,
  receipt_sha256 TEXT NOT NULL,
  actual_amount INTEGER NOT NULL,
  cost_unit TEXT NOT NULL,
  metered_at TEXT NOT NULL,
  recorded_at TEXT NOT NULL,
  PRIMARY KEY (reservation_id, provider_receipt_id, is_final)
);

CREATE INDEX IF NOT EXISTS idx_monetary_receipt_evidence_root_receipt
  ON monetary_receipt_evidence(root_task_id, provider_receipt_id);

CREATE TABLE IF NOT EXISTS monetary_budget_clocks (
  root_task_id TEXT PRIMARY KEY,
  highwater_ms INTEGER NOT NULL
);
`;

const continuationColumns = `trigger_id AS triggerId, task_id AS taskId, root_task_id AS rootTaskId,
  input_version AS inputVersion, attempt_id AS attemptId, snapshot_sha256 AS snapshotSha256,
  state, proposal_json AS proposalJson, expires_at_ms AS expiresAtMs`;

export class SqliteStore implements Store {
  private readonly db: Database.Database;
  readonly returns: SqliteReturns;

  constructor(dbPath: string) {
    if (dbPath !== ":memory:") {
      fs.mkdirSync(path.dirname(path.resolve(dbPath)), { recursive: true });
    }
    this.db = new Database(dbPath);
    this.db.pragma("journal_mode = WAL");
    this.db.pragma("foreign_keys = ON");
    this.db.pragma("busy_timeout = 5000");
    this.db.exec(SCHEMA_SQL);
    const notificationCols = this.db.prepare("PRAGMA table_info(notifications)").all() as Array<{ name: string }>;
    if (!notificationCols.some((col) => col.name === "binding_json")) {
      this.db.exec("ALTER TABLE notifications ADD COLUMN binding_json TEXT");
    }
    const eventCols = this.db
      .prepare("PRAGMA table_info(events)")
      .all() as Array<{ name: string }>;
    if (!eventCols.some((c) => c.name === "routing_status")) {
      this.db.exec(
        "ALTER TABLE events ADD COLUMN routing_status TEXT NOT NULL DEFAULT 'ROUTED'",
      );
    }
    this.db.exec(
      "CREATE INDEX IF NOT EXISTS idx_events_routing_status ON events(routing_status, created_at)",
    );
    this.returns = new SqliteReturns(this.db);
    const taskCols = this.db
      .prepare("PRAGMA table_info(tasks)")
      .all() as Array<{ name: string }>;
    if (!taskCols.some((c) => c.name === "approval_gate_json")) {
      this.db.exec("ALTER TABLE tasks ADD COLUMN approval_gate_json TEXT");
    }
    if (!taskCols.some((c) => c.name === "approved_keys_json")) {
      this.db.exec(
        "ALTER TABLE tasks ADD COLUMN approved_keys_json TEXT NOT NULL DEFAULT '[]'",
      );
    }
    if (!taskCols.some((c) => c.name === "revoked_actions_json")) {
      this.db.exec(
        "ALTER TABLE tasks ADD COLUMN revoked_actions_json TEXT NOT NULL DEFAULT '[]'",
      );
    }
  }

  transaction<T>(fn: () => T): T {
    return this.db.transaction(fn)();
  }

  close(): void {
    this.db.close();
  }

  // ── Events ─────────────────────────────────────────────────────────────────

  getEventById(eventId: string): EventRecord | undefined {
    const row = this.db
      .prepare("SELECT * FROM events WHERE event_id = ?")
      .get(eventId) as Record<string, unknown> | undefined;
    return row ? mapEvent(row) : undefined;
  }

  getEventByDedupKey(dedupKey: string): EventRecord | undefined {
    const row = this.db
      .prepare("SELECT * FROM events WHERE dedup_key = ?")
      .get(dedupKey) as Record<string, unknown> | undefined;
    return row ? mapEvent(row) : undefined;
  }

  insertEvent(r: EventRecord): void {
    this.db
      .prepare(
        `INSERT INTO events (
          event_id, source, kind, occurred_at, dedup_key, group_key,
          subscription_key, payload_json, raw_text, task_id, routing_status, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      )
      .run(
        r.eventId,
        r.source,
        r.kind,
        r.occurredAt,
        r.dedupKey,
        r.groupKey,
        r.subscriptionKey,
        r.payloadJson,
        r.rawText,
        r.taskId,
        r.routingStatus,
        r.createdAt,
      );
  }

  updateEventRouting(
    eventId: string,
    routingStatus: EventRoutingStatus,
    taskId: string | null,
  ): void {
    this.db
      .prepare(
        "UPDATE events SET routing_status = ?, task_id = ? WHERE event_id = ?",
      )
      .run(routingStatus, taskId, eventId);
  }

  updateEventTaskId(eventId: string, taskId: string): void {
    this.db
      .prepare("UPDATE events SET task_id = ?, routing_status = 'ROUTED' WHERE event_id = ?")
      .run(taskId, eventId);
  }

  listPendingEvents(): EventRecord[] {
    const rows = this.db
      .prepare(
        "SELECT * FROM events WHERE routing_status IN ('PENDING', 'RETURN_PENDING') ORDER BY created_at ASC",
      )
      .all() as Record<string, unknown>[];
    return rows.map(mapEvent);
  }

  listEventsByTask(taskId: string): EventRecord[] {
    const rows = this.db
      .prepare("SELECT * FROM events WHERE task_id = ? ORDER BY created_at ASC")
      .all(taskId) as Record<string, unknown>[];
    return rows.map(mapEvent);
  }

  // ── Tasks ──────────────────────────────────────────────────────────────────

  getTask(taskId: string): TaskRecord | undefined {
    const row = this.db
      .prepare("SELECT * FROM tasks WHERE task_id = ?")
      .get(taskId) as Record<string, unknown> | undefined;
    return row ? mapTask(row) : undefined;
  }

  findOpenTaskByGroupKey(groupKey: string): TaskRecord | undefined {
    const row = this.db
      .prepare(
        `SELECT * FROM tasks
         WHERE group_key = ?
           AND status NOT IN ('COMPLETED', 'FAILED', 'CANCELLED')
         ORDER BY created_at DESC LIMIT 1`,
      )
      .get(groupKey) as Record<string, unknown> | undefined;
    return row ? mapTask(row) : undefined;
  }

  listTasks(): TaskRecord[] {
    const rows = this.db
      .prepare("SELECT * FROM tasks ORDER BY created_at DESC")
      .all() as Record<string, unknown>[];
    return rows.map(mapTask);
  }

  listOpenSchedulableTasks(): TaskRecord[] {
    const rows = this.db
      .prepare(
        `SELECT * FROM tasks
         WHERE status = 'OPEN' AND active_attempt_id IS NULL
         ORDER BY created_at ASC, rowid ASC`,
      )
      .all() as Record<string, unknown>[];
    return rows.map(mapTask);
  }

  getChildPlan(parentTaskId: string, version: number): ChildPlanRecord | undefined {
    return this.db.prepare(`SELECT parent_task_id AS parentTaskId,
      parent_input_version AS parentInputVersion, spec_json AS specJson
      FROM child_plans WHERE parent_task_id = ? AND parent_input_version = ?`)
      .get(parentTaskId, version) as ChildPlanRecord | undefined;
  }

  listChildPlans(parentTaskId: string): ChildPlanRecord[] {
    return this.db.prepare(`SELECT parent_task_id AS parentTaskId,
      parent_input_version AS parentInputVersion, spec_json AS specJson
      FROM child_plans WHERE parent_task_id = ? ORDER BY parent_input_version`)
      .all(parentTaskId) as ChildPlanRecord[];
  }

  listActiveChildPlans(): ChildPlanRecord[] {
    return this.db.prepare(`SELECT p.parent_task_id AS parentTaskId,
      p.parent_input_version AS parentInputVersion, p.spec_json AS specJson
      FROM child_plans p JOIN tasks t ON t.task_id = p.parent_task_id
      AND t.input_version = p.parent_input_version
      WHERE t.status NOT IN ('COMPLETED', 'FAILED', 'CANCELLED')`).all() as ChildPlanRecord[];
  }

  insertChildPlan(plan: ChildPlanRecord): void {
    this.db.prepare("INSERT INTO child_plans VALUES (?, ?, ?)")
      .run(plan.parentTaskId, plan.parentInputVersion, plan.specJson);
  }

  setTaskChildPlanLimits(taskId: string, limits: ChildPlanLimits): void {
    this.db.prepare("INSERT INTO task_child_plan_limits VALUES (?, ?)").run(taskId, JSON.stringify(limits));
  }

  getTaskChildPlanLimits(taskId: string): ChildPlanLimits | undefined {
    const row = this.db.prepare("SELECT limits_json FROM task_child_plan_limits WHERE task_id = ?")
      .get(taskId) as { limits_json: string } | undefined;
    return row ? JSON.parse(row.limits_json) : undefined;
  }

  insertChildPlanControl(r: ChildPlanControl): void {
    this.db.prepare("INSERT INTO child_plan_control VALUES (?, ?, ?, ?)").run(
      r.parentTaskId, r.parentInputVersion, JSON.stringify(r.limits), r.source ? JSON.stringify(r.source) : null,
    );
  }

  getChildPlanControl(parentTaskId: string, version: number): ChildPlanControl | undefined {
    const row = this.db.prepare(`SELECT limits_json, source_json FROM child_plan_control
      WHERE parent_task_id = ? AND parent_input_version = ?`).get(parentTaskId, version) as
      { limits_json: string; source_json: string | null } | undefined;
    return row ? { parentTaskId, parentInputVersion: version, limits: JSON.parse(row.limits_json),
      source: row.source_json ? JSON.parse(row.source_json) : null } : undefined;
  }

  updateChildPlanControlLimits(parentTaskId: string, version: number, limits: ChildPlanLimits): void {
    this.db.prepare(`INSERT INTO child_plan_control VALUES (?, ?, ?, NULL)
      ON CONFLICT(parent_task_id, parent_input_version) DO UPDATE SET limits_json = excluded.limits_json`)
      .run(parentTaskId, version, JSON.stringify(limits));
  }

  getChildPlanStartGrant(parentTaskId: string, version: number, idempotencyKey: string): ChildPlanStartGrant | undefined {
    const row = this.db.prepare(`SELECT record_json FROM child_plan_start_grants
      WHERE parent_task_id = ? AND parent_input_version = ? AND idempotency_key = ?`)
      .get(parentTaskId, version, idempotencyKey) as { record_json: string } | undefined;
    return row ? JSON.parse(row.record_json) as ChildPlanStartGrant : undefined;
  }

  listChildPlanStartGrants(parentTaskId: string, version: number): ChildPlanStartGrant[] {
    const rows = this.db.prepare(`SELECT record_json FROM child_plan_start_grants
      WHERE parent_task_id = ? AND parent_input_version = ? ORDER BY rowid`)
      .all(parentTaskId, version) as Array<{ record_json: string }>;
    return rows.map((row) => JSON.parse(row.record_json) as ChildPlanStartGrant);
  }

  insertChildPlanStartGrant(grant: ChildPlanStartGrant): void {
    this.db.prepare("INSERT INTO child_plan_start_grants VALUES (?, ?, ?, ?)")
      .run(grant.parentTaskId, grant.parentInputVersion, grant.idempotencyKey, JSON.stringify(grant));
  }

  listChildPlanDispatches(parentTaskId: string, version: number): ChildPlanDispatch[] {
    const rows = this.db.prepare(`SELECT a.attempt_id AS attemptId, a.task_id AS taskId, a.worker_id AS workerId,
      a.status, e.exposed FROM child_slots c JOIN attempts a ON a.task_id = c.task_id
      LEFT JOIN child_dispatch_exposure e ON e.attempt_id = a.attempt_id
      WHERE c.parent_task_id = ? AND c.parent_input_version = ? ORDER BY a.created_at, a.attempt_id`)
      .all(parentTaskId, version) as Array<Omit<ChildPlanDispatch, "exposed"> & { exposed: number | null }>;
    return rows.map((row) => ({ ...row, exposed: row.exposed === null ? null : row.exposed === 1 }));
  }

  recordChildDispatchChoice(choice: ChildDispatchChoice): void {
    this.db.prepare("INSERT INTO child_dispatch_choices VALUES (?, ?, ?)")
      .run(choice.attemptId, choice.taskId, JSON.stringify(choice));
  }

  getLatestChildDispatchChoice(taskId: string): ChildDispatchChoice | undefined {
    const row = this.db.prepare(`SELECT details_json FROM child_dispatch_choices
      WHERE task_id = ? ORDER BY rowid DESC LIMIT 1`).get(taskId) as { details_json: string } | undefined;
    return row ? JSON.parse(row.details_json) as ChildDispatchChoice : undefined;
  }

  deliveredResultRecoveryTransaction<T>(fn:()=>T):T { return this.db.transaction(fn).immediate(); }

  getDeliveredResultRecovery(attemptId: string): DeliveredResultRecovery | undefined {
    const row = this.db.prepare("SELECT record_json FROM delivered_result_recoveries WHERE attempt_id = ?")
      .get(attemptId) as { record_json: string } | undefined;
    return row ? JSON.parse(row.record_json) as DeliveredResultRecovery : undefined;
  }

  getAdoptedDeliveredResultRecovery(taskId: string, inputVersion: number): DeliveredResultRecovery | undefined {
    const row = this.db.prepare("SELECT record_json FROM delivered_result_recoveries WHERE task_id = ? AND input_version = ? AND status = 'adopted'")
      .get(taskId, inputVersion) as { record_json: string } | undefined;
    return row ? JSON.parse(row.record_json) as DeliveredResultRecovery : undefined;
  }

  insertDeliveredResultRecovery(record: DeliveredResultRecovery): void {
    this.db.prepare("INSERT INTO delivered_result_recoveries VALUES (?, ?, ?, ?, ?)")
      .run(record.binding.attemptId, record.binding.taskId, record.binding.inputVersion, record.status, JSON.stringify(record));
  }

  updateDeliveredResultRecovery(record: DeliveredResultRecovery): void {
    const update = this.db.prepare("UPDATE delivered_result_recoveries SET status = ?, record_json = ? WHERE attempt_id = ?")
      .run(record.status, JSON.stringify(record), record.binding.attemptId);
    if (update.changes !== 1) throw new Error("missing delivered result recovery");
  }

  recordChildDispatch(attemptId: string): void {
    this.db.prepare("INSERT INTO child_dispatch_exposure (attempt_id) VALUES (?)").run(attemptId);
  }

  getChildDispatchExposure(attemptId: string): boolean | null {
    const row = this.db.prepare("SELECT exposed FROM child_dispatch_exposure WHERE attempt_id = ?")
      .get(attemptId) as { exposed: number } | undefined;
    return row === undefined ? null : row.exposed === 1;
  }

  setChildDispatchExposure(attemptId: string, exposed: boolean): void {
    this.db.prepare("UPDATE child_dispatch_exposure SET exposed = ? WHERE attempt_id = ?").run(exposed ? 1 : 0, attemptId);
  }

  readonly childStarts = {
    transaction: <T>(fn: () => T): T => this.db.transaction(fn).immediate(),
    insert: (receipt: ChildStartReceipt): void => {
      this.db.prepare("INSERT INTO child_start_receipts VALUES (?, ?, ?)").run(
        receipt.operationId, receipt.taskId, JSON.stringify(receipt));
      for (const resource of receipt.writeLease?.resources ?? []) {
        this.db.prepare("INSERT INTO child_write_resources VALUES (?, ?)").run(receipt.operationId, resource);
      }
    },
    get: (operationId: string): ChildStartReceipt | undefined => {
      const row = this.db.prepare("SELECT receipt_json FROM child_start_receipts WHERE operation_id=?").get(operationId) as {receipt_json:string}|undefined;
      return row ? JSON.parse(row.receipt_json) : undefined;
    },
    list: (taskId: string): ChildStartReceipt[] => {
      const rows = this.db.prepare("SELECT receipt_json FROM child_start_receipts WHERE task_id=? ORDER BY rowid").all(taskId) as {receipt_json:string}[];
      return rows.map(row=>JSON.parse(row.receipt_json));
    },
    clock: (now: number, observe = false): number => {
      if (observe) this.db.prepare("INSERT INTO child_start_clock VALUES(1, ?) ON CONFLICT(singleton) DO UPDATE SET highwater=max(highwater, excluded.highwater)").run(now);
      const row = this.db.prepare("SELECT highwater FROM child_start_clock WHERE singleton=1").get() as {highwater:number}|undefined;
      return Math.max(now, row?.highwater ?? now);
    },
    conflicts: (resources: string[], includeUnleased = false): string[] => resources.filter(resource => {
      const leased = this.db.prepare(
        `SELECT 1 FROM child_write_resources r JOIN attempts a ON a.attempt_id=r.operation_id
         WHERE r.resource=? AND a.status NOT IN ('FAILED','COMPLETED','CANCELLED') LIMIT 1`).get(resource);
      if (leased || !includeUnleased) return !!leased;
      // A legacy write-scoped child may write any authorized resource. It
      // doesn't acquire a new lease implicitly, but cannot overlap a lease.
      return !!this.db.prepare(`SELECT 1 FROM attempts a JOIN child_slots c ON c.task_id=a.task_id
        JOIN json_each(a.packet_json, '$.authScope.allowedResources') r
        WHERE r.value=? AND json_extract(a.packet_json, '$.authScope.mode')='write_scoped'
        AND json_extract(a.packet_json, '$.childWriteLease') IS NULL
        AND a.status NOT IN ('FAILED','COMPLETED','CANCELLED') LIMIT 1`).get(resource);
    }),
  };

  getChildSlot(taskId: string): ChildSlotRecord | undefined {
    return this.db.prepare(`SELECT parent_task_id AS parentTaskId, parent_input_version AS parentInputVersion,
      child_key AS childKey, task_id AS taskId, dependencies_json AS dependenciesJson,
      approval_key AS approvalKey FROM child_slots WHERE task_id = ?`).get(taskId) as ChildSlotRecord | undefined;
  }

  listChildSlots(parentTaskId: string, version: number): ChildSlotRecord[] {
    return this.db.prepare(`SELECT parent_task_id AS parentTaskId, parent_input_version AS parentInputVersion,
      child_key AS childKey, task_id AS taskId, dependencies_json AS dependenciesJson,
      approval_key AS approvalKey FROM child_slots WHERE parent_task_id = ? AND parent_input_version = ?
      ORDER BY child_key`).all(parentTaskId, version) as ChildSlotRecord[];
  }

  insertChildSlot(slot: ChildSlotRecord): void {
    this.db.prepare("INSERT INTO child_slots VALUES (?, ?, ?, ?, ?, ?)")
      .run(slot.parentTaskId, slot.parentInputVersion, slot.childKey, slot.taskId,
        slot.dependenciesJson, slot.approvalKey);
  }

  setTaskReworkPolicy(taskId: string, policy: TaskReworkPolicy): void {
    this.db.prepare(`INSERT INTO task_rework_policies (task_id, policy_json) VALUES (?, ?)
      ON CONFLICT(task_id) DO UPDATE SET policy_json = excluded.policy_json`)
      .run(taskId, JSON.stringify(policy));
  }

  getTaskReworkPolicy(taskId: string): TaskReworkPolicy | undefined {
    const row = this.db.prepare("SELECT policy_json FROM task_rework_policies WHERE task_id = ?")
      .get(taskId) as { policy_json: string } | undefined;
    return row ? (JSON.parse(row.policy_json) as TaskReworkPolicy) : undefined;
  }

  upsertTaskReworkBinding(taskId: string, binding: TaskReworkBinding): void {
    this.db.prepare(`INSERT INTO task_rework_bindings (task_id, binding_json) VALUES (?, ?)
      ON CONFLICT(task_id) DO UPDATE SET binding_json = excluded.binding_json`)
      .run(taskId, JSON.stringify(binding));
  }

  getTaskReworkBinding(taskId: string): TaskReworkBinding | undefined {
    const row = this.db.prepare("SELECT binding_json FROM task_rework_bindings WHERE task_id = ?")
      .get(taskId) as { binding_json: string } | undefined;
    return row ? (JSON.parse(row.binding_json) as TaskReworkBinding) : undefined;
  }

  deleteTaskReworkBinding(taskId: string): void {
    this.db.prepare("DELETE FROM task_rework_bindings WHERE task_id = ?").run(taskId);
  }

  getTaskReworkRebind(taskId: string, idempotencyKey: string): TaskReworkRebindRecord | undefined {
    const row = this.db.prepare(`SELECT record_json FROM task_rework_rebinds
      WHERE task_id = ? AND idempotency_key = ?`).get(taskId, idempotencyKey) as { record_json: string } | undefined;
    return row ? (JSON.parse(row.record_json) as TaskReworkRebindRecord) : undefined;
  }

  listTaskReworkRebinds(taskId: string): TaskReworkRebindRecord[] {
    const rows = this.db.prepare(`SELECT record_json FROM task_rework_rebinds
      WHERE task_id = ? ORDER BY rowid ASC`).all(taskId) as Array<{ record_json: string }>;
    return rows.map((row) => JSON.parse(row.record_json) as TaskReworkRebindRecord);
  }

  insertTaskReworkRebind(record: TaskReworkRebindRecord): void {
    this.db.prepare("INSERT INTO task_rework_rebinds (task_id, idempotency_key, record_json) VALUES (?, ?, ?)")
      .run(record.taskId, record.idempotencyKey, JSON.stringify(record));
  }

  insertTask(r: TaskRecord): void {
    this.db
      .prepare(
        `INSERT INTO tasks (
          task_id, plugin_name, title, goal, phase, status, input_version,
          group_key, required_resources_json, required_capabilities_json,
          auth_scope_json, context_json, deliverable_spec_json,
          active_attempt_id, pending_input_request_json,
          approval_gate_json, approved_keys_json, revoked_actions_json,
          created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      )
      .run(
        r.taskId,
        r.pluginName,
        r.title,
        r.goal,
        r.phase,
        r.status,
        r.inputVersion,
        r.groupKey,
        r.requiredResourcesJson,
        r.requiredCapabilitiesJson,
        r.authScopeJson,
        r.contextJson,
        r.deliverableSpecJson,
        r.activeAttemptId,
        r.pendingInputRequestJson,
        r.approvalGateJson ?? null,
        r.approvedKeysJson ?? "[]",
        r.revokedActionsJson ?? "[]",
        r.createdAt,
        r.updatedAt,
      );
  }

  updateTask(
    taskId: string,
    patch: Partial<
      Pick<
        TaskRecord,
        | "title"
        | "goal"
        | "phase"
        | "status"
        | "inputVersion"
        | "requiredResourcesJson"
        | "authScopeJson"
        | "contextJson"
        | "deliverableSpecJson"
        | "activeAttemptId"
        | "pendingInputRequestJson"
        | "approvalGateJson"
        | "approvedKeysJson"
        | "revokedActionsJson"
        | "updatedAt"
      >
    >,
  ): void {
    const sets: string[] = [];
    const values: unknown[] = [];
    const map: Record<string, string> = {
      title: "title",
      goal: "goal",
      phase: "phase",
      status: "status",
      inputVersion: "input_version",
      requiredResourcesJson: "required_resources_json",
      authScopeJson: "auth_scope_json",
      contextJson: "context_json",
      deliverableSpecJson: "deliverable_spec_json",
      activeAttemptId: "active_attempt_id",
      pendingInputRequestJson: "pending_input_request_json",
      approvalGateJson: "approval_gate_json",
      approvedKeysJson: "approved_keys_json",
      revokedActionsJson: "revoked_actions_json",
      updatedAt: "updated_at",
    };
    for (const [k, col] of Object.entries(map)) {
      if (k in patch) {
        sets.push(`${col} = ?`);
        values.push((patch as Record<string, unknown>)[k]);
      }
    }
    if (sets.length === 0) return;
    const hasStatusPatch = "status" in patch && patch.status !== undefined;
    const isTerminalStatus =
      patch.status === "COMPLETED" ||
      patch.status === "FAILED" ||
      patch.status === "CANCELLED";
    this.db.transaction(() => {
      if (hasStatusPatch && !isTerminalStatus) {
        const closed = this.db
          .prepare("SELECT 1 FROM event_triage_cycles WHERE task_id = ? AND active = 0 LIMIT 1")
          .get(taskId);
        if (closed) {
          throw new Error(`cannot transition closed event triage task '${taskId}' to '${patch.status}'`);
        }
      }
      this.db
        .prepare(`UPDATE tasks SET ${sets.join(", ")} WHERE task_id = ?`)
        .run(...values, taskId);
      if (hasStatusPatch && isTerminalStatus) {
        const closedAt = patch.updatedAt ?? new Date().toISOString();
        this.db
          .prepare(
            `UPDATE event_triage_cycles
             SET active = 0, closed_at = ?, closed_status = ?, updated_at = ?
             WHERE task_id = ? AND active = 1`,
          )
          .run(closedAt, patch.status, closedAt, taskId);
        this.db
          .prepare(
            `UPDATE event_triage_leases
             SET state = 'closed', updated_at = ?
             WHERE task_id = ? AND state != 'closed'`,
          )
          .run(closedAt, taskId);
      }
    })();
  }

  readonly eventTriage: EventTriageStore = {
    writeTransaction: <T>(fn: () => T): T => this.db.transaction(fn).immediate(),
    clock: (nowMs: number, observe: boolean): number => {
      if (observe) {
        this.db
          .prepare(
            `INSERT INTO event_triage_clock (singleton, highwater_ms) VALUES (1, ?)
             ON CONFLICT(singleton) DO UPDATE SET highwater_ms = max(highwater_ms, excluded.highwater_ms)`,
          )
          .run(nowMs);
      }
      const row = this.db
        .prepare("SELECT highwater_ms FROM event_triage_clock WHERE singleton = 1")
        .get() as { highwater_ms: number } | undefined;
      return Math.max(nowMs, row?.highwater_ms ?? nowMs);
    },
    getKeyCounters: (scopeId: string, fingerprint: string): EventTriageKeyCounters | undefined => {
      const row = this.db
        .prepare(
          `SELECT scope_id, fingerprint, last_cycle, last_fencing_token, updated_at
           FROM event_triage_keys WHERE scope_id = ? AND fingerprint = ?`,
        )
        .get(scopeId, fingerprint) as Record<string, unknown> | undefined;
      return row ? mapTriageKeyCounters(row) : undefined;
    },
    advanceCycle: (scopeId: string, fingerprint: string, nowIso: string): number => {
      this.db
        .prepare(
          `INSERT INTO event_triage_keys (scope_id, fingerprint, last_cycle, last_fencing_token, updated_at)
           VALUES (?, ?, 1, 0, ?)
           ON CONFLICT(scope_id, fingerprint) DO UPDATE SET
             last_cycle = last_cycle + 1,
             updated_at = excluded.updated_at`,
        )
        .run(scopeId, fingerprint, nowIso);
      const row = this.db
        .prepare("SELECT last_cycle FROM event_triage_keys WHERE scope_id = ? AND fingerprint = ?")
        .get(scopeId, fingerprint) as { last_cycle: number };
      return Number(row.last_cycle);
    },
    advanceFencingToken: (scopeId: string, fingerprint: string, nowIso: string): number => {
      this.db
        .prepare(
          `INSERT INTO event_triage_keys (scope_id, fingerprint, last_cycle, last_fencing_token, updated_at)
           VALUES (?, ?, 0, 1, ?)
           ON CONFLICT(scope_id, fingerprint) DO UPDATE SET
             last_fencing_token = last_fencing_token + 1,
             updated_at = excluded.updated_at`,
        )
        .run(scopeId, fingerprint, nowIso);
      const row = this.db
        .prepare("SELECT last_fencing_token FROM event_triage_keys WHERE scope_id = ? AND fingerprint = ?")
        .get(scopeId, fingerprint) as { last_fencing_token: number };
      return Number(row.last_fencing_token);
    },
    getActiveCycle: (scopeId: string, fingerprint: string): EventTriageCycleRecord | undefined => {
      const row = this.db
        .prepare(
          `SELECT * FROM event_triage_cycles
           WHERE scope_id = ? AND fingerprint = ? AND active = 1
           LIMIT 1`,
        )
        .get(scopeId, fingerprint) as Record<string, unknown> | undefined;
      return row ? mapTriageCycle(row) : undefined;
    },
    getLatestCycle: (scopeId: string, fingerprint: string): EventTriageCycleRecord | undefined => {
      const row = this.db
        .prepare(
          `SELECT * FROM event_triage_cycles
           WHERE scope_id = ? AND fingerprint = ?
           ORDER BY cycle_number DESC LIMIT 1`,
        )
        .get(scopeId, fingerprint) as Record<string, unknown> | undefined;
      return row ? mapTriageCycle(row) : undefined;
    },
    getCycleByTaskId: (taskId: string): EventTriageCycleRecord | undefined => {
      const row = this.db
        .prepare("SELECT * FROM event_triage_cycles WHERE task_id = ? LIMIT 1")
        .get(taskId) as Record<string, unknown> | undefined;
      return row ? mapTriageCycle(row) : undefined;
    },
    insertCycle: (r: EventTriageCycleRecord): void => {
      this.db
        .prepare(
          `INSERT INTO event_triage_cycles (
            cycle_id, scope_id, fingerprint, task_id, cycle_number, active,
            initial_revision_json, latest_revision_json, evidence_count,
            created_at, updated_at, closed_at, closed_status
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(
          r.cycleId,
          r.scopeId,
          r.fingerprint,
          r.taskId,
          r.cycleNumber,
          r.active ? 1 : 0,
          r.initialRevisionJson,
          r.latestRevisionJson,
          r.evidenceCount,
          r.createdAt,
          r.updatedAt,
          r.closedAt,
          r.closedStatus,
        );
    },
    updateCycleEvidence: (
      cycleId: string,
      latestRevisionJson: string | null,
      evidenceCount: number,
      updatedAt: string,
    ): void => {
      this.db
        .prepare(
          `UPDATE event_triage_cycles
           SET latest_revision_json = ?, evidence_count = ?, updated_at = ?
           WHERE cycle_id = ?`,
        )
        .run(latestRevisionJson, evidenceCount, updatedAt, cycleId);
    },
    insertEvidence: (r: EventTriageEvidenceRecord): void => {
      this.db
        .prepare(
          `INSERT INTO event_triage_evidence (
            evidence_id, cycle_id, scope_id, fingerprint, task_id,
            event_id, dedup_key, source, kind, occurred_at, summary,
            revision_json, payload_sha256, fencing_token, holder_id, recorded_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(
          r.evidenceId,
          r.cycleId,
          r.scopeId,
          r.fingerprint,
          r.taskId,
          r.eventId,
          r.dedupKey,
          r.source,
          r.kind,
          r.occurredAt,
          r.summary,
          r.revisionJson,
          r.payloadSha256,
          r.fencingToken,
          r.holderId,
          r.recordedAt,
        );
    },
    listEvidenceByCycle: (cycleId: string, limit: number): EventTriageEvidenceRecord[] => {
      const rows = this.db
        .prepare(
          `SELECT * FROM event_triage_evidence
           WHERE cycle_id = ?
           ORDER BY rowid ASC LIMIT ?`,
        )
        .all(cycleId, limit) as Record<string, unknown>[];
      return rows.map(mapTriageEvidence);
    },
    countReceiptsByScope: (scopeId: string): number => {
      const row = this.db
        .prepare("SELECT COUNT(*) AS cnt FROM event_triage_receipts WHERE scope_id = ?")
        .get(scopeId) as { cnt: number };
      return Number(row.cnt);
    },
    getReceiptByEventId: (scopeId: string, eventId: string): EventTriageReceiptRecord | undefined => {
      const row = this.db
        .prepare("SELECT * FROM event_triage_receipts WHERE scope_id = ? AND event_id = ?")
        .get(scopeId, eventId) as Record<string, unknown> | undefined;
      return row ? mapTriageReceipt(row) : undefined;
    },
    getReceiptByDedupKey: (scopeId: string, dedupKey: string): EventTriageReceiptRecord | undefined => {
      const row = this.db
        .prepare(
          "SELECT * FROM event_triage_receipts WHERE scope_id = ? AND dedup_key = ?",
        )
        .get(scopeId, dedupKey) as Record<string, unknown> | undefined;
      return row ? mapTriageReceipt(row) : undefined;
    },
    insertReceipt: (r: EventTriageReceiptRecord): void => {
      this.db
        .prepare(
          `INSERT INTO event_triage_receipts (
            scope_id, event_id, dedup_key, fingerprint, request_sha256, outcome,
            cycle_id, cycle_number, task_id, evidence_id, input_version, fencing_token, recorded_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(
          r.scopeId,
          r.eventId,
          r.dedupKey,
          r.fingerprint,
          r.requestSha256,
          r.outcome,
          r.cycleId,
          r.cycleNumber,
          r.taskId,
          r.evidenceId,
          r.inputVersion,
          r.fencingToken,
          r.recordedAt,
        );
    },
    getLeaseByCycleId: (cycleId: string): EventTriageLeaseRecord | undefined => {
      const row = this.db
        .prepare("SELECT * FROM event_triage_leases WHERE cycle_id = ?")
        .get(cycleId) as Record<string, unknown> | undefined;
      return row ? mapTriageLease(row) : undefined;
    },
    getLeaseByTaskId: (taskId: string): EventTriageLeaseRecord | undefined => {
      const row = this.db
        .prepare("SELECT * FROM event_triage_leases WHERE task_id = ?")
        .get(taskId) as Record<string, unknown> | undefined;
      return row ? mapTriageLease(row) : undefined;
    },
    upsertLease: (r: EventTriageLeaseRecord): void => {
      this.db
        .prepare(
          `INSERT INTO event_triage_leases (
            cycle_id, scope_id, fingerprint, task_id, fencing_token, holder_id, state,
            acquired_at, renewed_at, expires_at, expires_at_ms,
            in_flight_op_id, in_flight_op_state, in_flight_attempt_id, in_flight_op_detail,
            last_queried_op_id, last_queried_outcome, last_queried_at, updated_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
          ON CONFLICT(cycle_id) DO UPDATE SET
            fencing_token = excluded.fencing_token,
            holder_id = excluded.holder_id,
            state = excluded.state,
            acquired_at = excluded.acquired_at,
            renewed_at = excluded.renewed_at,
            expires_at = excluded.expires_at,
            expires_at_ms = excluded.expires_at_ms,
            in_flight_op_id = excluded.in_flight_op_id,
            in_flight_op_state = excluded.in_flight_op_state,
            in_flight_attempt_id = excluded.in_flight_attempt_id,
            in_flight_op_detail = excluded.in_flight_op_detail,
            last_queried_op_id = excluded.last_queried_op_id,
            last_queried_outcome = excluded.last_queried_outcome,
            last_queried_at = excluded.last_queried_at,
            updated_at = excluded.updated_at`,
        )
        .run(
          r.cycleId,
          r.scopeId,
          r.fingerprint,
          r.taskId,
          r.fencingToken,
          r.holderId,
          r.state,
          r.acquiredAt,
          r.renewedAt,
          r.expiresAt,
          r.expiresAtMs,
          r.inFlightOpId,
          r.inFlightOpState,
          r.inFlightAttemptId,
          r.inFlightOpDetail,
          r.lastQueriedOpId,
          r.lastQueriedOutcome,
          r.lastQueriedAt,
          r.updatedAt,
        );
    },
    updateLease: (cycleId, patch): void => {
      const sets: string[] = [];
      const values: unknown[] = [];
      const map: Record<string, string> = {
        fencingToken: "fencing_token",
        holderId: "holder_id",
        state: "state",
        acquiredAt: "acquired_at",
        renewedAt: "renewed_at",
        expiresAt: "expires_at",
        expiresAtMs: "expires_at_ms",
        inFlightOpId: "in_flight_op_id",
        inFlightOpState: "in_flight_op_state",
        inFlightAttemptId: "in_flight_attempt_id",
        inFlightOpDetail: "in_flight_op_detail",
        lastQueriedOpId: "last_queried_op_id",
        lastQueriedOutcome: "last_queried_outcome",
        lastQueriedAt: "last_queried_at",
        updatedAt: "updated_at",
      };
      for (const [k, col] of Object.entries(map)) {
        if (k in patch) {
          sets.push(`${col} = ?`);
          values.push((patch as Record<string, unknown>)[k]);
        }
      }
      if (sets.length === 0) return;
      values.push(cycleId);
      this.db
        .prepare(`UPDATE event_triage_leases SET ${sets.join(", ")} WHERE cycle_id = ?`)
        .run(...values);
    },
  };

  // ── Attempts ───────────────────────────────────────────────────────────────

  getAttempt(attemptId: string): AttemptRecord | undefined {
    const row = this.db
      .prepare("SELECT * FROM attempts WHERE attempt_id = ?")
      .get(attemptId) as Record<string, unknown> | undefined;
    return row ? mapAttempt(row) : undefined;
  }

  listAttemptsByTask(taskId: string): AttemptRecord[] {
    const rows = this.db
      .prepare(
        "SELECT * FROM attempts WHERE task_id = ? ORDER BY created_at ASC, rowid ASC",
      )
      .all(taskId) as Record<string, unknown>[];
    return rows.map(mapAttempt);
  }

  listAttemptsByWorker(workerId: string): AttemptRecord[] {
    const rows = this.db
      .prepare(
        "SELECT * FROM attempts WHERE worker_id = ? ORDER BY created_at ASC",
      )
      .all(workerId) as Record<string, unknown>[];
    return rows.map(mapAttempt);
  }

  listAttemptsByStatuses(statuses: AttemptStatus[]): AttemptRecord[] {
    if (statuses.length === 0) return [];
    const placeholders = statuses.map(() => "?").join(", ");
    const rows = this.db
      .prepare(
        `SELECT * FROM attempts WHERE status IN (${placeholders}) ORDER BY created_at ASC`,
      )
      .all(...statuses) as Record<string, unknown>[];
    return rows.map(mapAttempt);
  }

  listActiveAttemptsForWorker(workerId: string): AttemptRecord[] {
    const rows = this.db
      .prepare(
        `SELECT * FROM attempts
         WHERE worker_id = ?
           AND status NOT IN ('COMPLETED', 'FAILED', 'CANCELLED')
         ORDER BY created_at ASC`,
      )
      .all(workerId) as Record<string, unknown>[];
    return rows.map(mapAttempt);
  }

  insertAttempt(r: AttemptRecord): void {
    this.db
      .prepare(
        `INSERT INTO attempts (
          attempt_id, task_id, worker_id, phase, status, execution_handle,
          dispatched_input_version, accepted_input_version, packet_json,
          last_heartbeat_at, last_progress_at, last_checkpoint_id,
          evidence_json, result_json, verification_json, error, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      )
      .run(
        r.attemptId,
        r.taskId,
        r.workerId,
        r.phase,
        r.status,
        r.executionHandle,
        r.dispatchedInputVersion,
        r.acceptedInputVersion,
        r.packetJson,
        r.lastHeartbeatAt,
        r.lastProgressAt,
        r.lastCheckpointId,
        r.evidenceJson,
        r.resultJson,
        r.verificationJson,
        r.error,
        r.createdAt,
        r.updatedAt,
      );
  }

  updateAttempt(
    attemptId: string,
    patch: Partial<
      Pick<
        AttemptRecord,
        | "status"
        | "executionHandle"
        | "dispatchedInputVersion"
        | "acceptedInputVersion"
        | "lastHeartbeatAt"
        | "lastProgressAt"
        | "lastCheckpointId"
        | "evidenceJson"
        | "resultJson"
        | "verificationJson"
        | "error"
        | "updatedAt"
      >
    >,
  ): void {
    const sets: string[] = [];
    const values: unknown[] = [];
    const map: Record<string, string> = {
      status: "status",
      executionHandle: "execution_handle",
      dispatchedInputVersion: "dispatched_input_version",
      acceptedInputVersion: "accepted_input_version",
      lastHeartbeatAt: "last_heartbeat_at",
      lastProgressAt: "last_progress_at",
      lastCheckpointId: "last_checkpoint_id",
      evidenceJson: "evidence_json",
      resultJson: "result_json",
      verificationJson: "verification_json",
      error: "error",
      updatedAt: "updated_at",
    };
    for (const [k, col] of Object.entries(map)) {
      if (k in patch) {
        sets.push(`${col} = ?`);
        values.push((patch as Record<string, unknown>)[k]);
      }
    }
    if (sets.length === 0) return;
    values.push(attemptId);
    this.db
      .prepare(`UPDATE attempts SET ${sets.join(", ")} WHERE attempt_id = ?`)
      .run(...values);
  }

  // ── Subscriptions ──────────────────────────────────────────────────────────

  findActiveTaskIdBySubscription(
    matchType: string,
    matchKey: string,
  ): string | undefined {
    const row = this.db
      .prepare(
        `SELECT s.task_id FROM subscriptions s
         JOIN tasks t ON t.task_id = s.task_id
         WHERE s.match_type = ? AND s.match_key = ? AND s.active = 1
           AND t.status NOT IN ('COMPLETED', 'FAILED', 'CANCELLED')
         ORDER BY s.created_at DESC LIMIT 1`,
      )
      .get(matchType, matchKey) as { task_id: string } | undefined;
    return row?.task_id;
  }

  insertSubscription(r: SubscriptionRecord): void {
    this.db
      .prepare(
        `INSERT INTO subscriptions (
          subscription_id, task_id, match_type, match_key, active, created_at
        ) VALUES (?, ?, ?, ?, ?, ?)`,
      )
      .run(
        r.subscriptionId,
        r.taskId,
        r.matchType,
        r.matchKey,
        r.active ? 1 : 0,
        r.createdAt,
      );
  }

  listSubscriptionsByTask(taskId: string): SubscriptionRecord[] {
    const rows = this.db
      .prepare(
        "SELECT * FROM subscriptions WHERE task_id = ? ORDER BY created_at ASC",
      )
      .all(taskId) as Record<string, unknown>[];
    return rows.map((row) => ({
      subscriptionId: String(row.subscription_id),
      taskId: String(row.task_id),
      matchType: String(row.match_type),
      matchKey: String(row.match_key),
      active: Boolean(row.active),
      createdAt: String(row.created_at),
    }));
  }

  readonly capabilityGrants: CapabilityGrantStore = {
    transaction: fn => this.db.transaction(fn).immediate(),
    get: id => {
      const row = this.db.prepare(`SELECT i.grant_json,b.binding_json,r.revocation_json,v.invalidation_json
        FROM capability_grant_issuances i LEFT JOIN capability_grant_bindings b USING(grant_id)
        LEFT JOIN capability_grant_revocations r USING(grant_id) LEFT JOIN capability_grant_invalidations v USING(grant_id) WHERE i.grant_id=?`).get(id) as
        {grant_json:string;binding_json:string|null;revocation_json:string|null;invalidation_json:string|null}|undefined;
      return row ? {grant:JSON.parse(row.grant_json),
        ...(row.binding_json ? {binding:JSON.parse(row.binding_json)} : {}),
        ...(row.revocation_json ? {revocation:JSON.parse(row.revocation_json)} : {}),
        ...(row.invalidation_json ? {invalidation:JSON.parse(row.invalidation_json)} : {})} : undefined;
    },
    list: taskId => (this.db.prepare("SELECT grant_id FROM capability_grant_issuances WHERE task_id=? ORDER BY rowid")
      .all(taskId) as {grant_id:string}[]).map(row=>this.capabilityGrants.get(row.grant_id)!),
    nominatedTask: attemptId => (this.db.prepare("SELECT task_id FROM capability_grant_issuances WHERE json_extract(grant_json,'$.request.attemptId')=? LIMIT 1")
      .get(attemptId) as {task_id:string}|undefined)?.task_id,
    observeClock: (taskId,nowMs) => (this.db.prepare(`INSERT INTO capability_grant_clock VALUES (?,?)
      ON CONFLICT(task_id) DO UPDATE SET observed_ms=max(observed_ms,excluded.observed_ms) RETURNING observed_ms`)
      .get(taskId,nowMs) as {observed_ms:number}).observed_ms,
    insert: grant => { this.db.prepare("INSERT INTO capability_grant_issuances VALUES (?,?,?)")
      .run(grant.request.grantId,grant.taskId,JSON.stringify(grant)); },
    bind: (id,binding) => { this.db.prepare("INSERT INTO capability_grant_bindings VALUES (?,?)").run(id,JSON.stringify(binding)); },
    revoke: (id,revocation) => { this.db.prepare("INSERT INTO capability_grant_revocations VALUES (?,?)").run(id,JSON.stringify(revocation)); },
    invalidate: (id,invalidation) => { this.db.prepare("INSERT OR IGNORE INTO capability_grant_invalidations VALUES (?,?)").run(id,JSON.stringify(invalidation)); },
  };

  readonly dispatchRecovery: DispatchRecoveryStore = {
    transaction: fn => this.db.transaction(fn).immediate(),
    proof: attemptId => {
      const row = this.db.prepare("SELECT proof_json FROM dispatch_no_start_proofs WHERE attempt_id = ? AND invalidated=0").get(attemptId) as
        { proof_json: string } | undefined;
      return row ? JSON.parse(row.proof_json) as DispatchNoStartProof : undefined;
    },
    insertProof: proof => {
      this.db.prepare("INSERT OR IGNORE INTO dispatch_no_start_proofs (attempt_id,proof_json) VALUES (?,?)")
        .run(proof.attemptId, JSON.stringify(proof));
    },
    invalidateProof: attemptId => {
      this.db.prepare(`INSERT INTO dispatch_no_start_proofs(attempt_id,invalidated) VALUES (?,1)
        ON CONFLICT(attempt_id) DO UPDATE SET invalidated=1`).run(attemptId);
    },
    hasRecoveredInput: (taskId,version) => !!this.db.prepare(`SELECT 1 FROM dispatch_recovery_receipts
      WHERE task_id=? AND json_extract(receipt_json,'$.inputVersion')=? LIMIT 1`).get(taskId,version),
    recoveredDependencies: (taskId,version) => {
      const rows = this.db.prepare(`SELECT dependencies_json FROM dispatch_recovery_receipts WHERE task_id=?
        AND json_extract(receipt_json,'$.inputVersion')=?`).all(taskId,version) as {dependencies_json:string}[];
      return [...new Set(rows.flatMap(row=>{
        const values:unknown=JSON.parse(row.dependencies_json);
        if (!Array.isArray(values) || !values.length || values.some(v=>typeof v!=="string" || !v))
          throw new Error("invalid dispatch recovery dependencies");
        return values as string[];
      }))];
    },
    receipt: (operatorId, taskId, key) => {
      const row = this.db.prepare(`SELECT request_json,receipt_json FROM dispatch_recovery_receipts
        WHERE operator_id=? AND task_id=? AND request_key=?`).get(operatorId,taskId,key) as
          {request_json:string;receipt_json:string} | undefined;
      return row ? {request:JSON.parse(row.request_json) as RecoverDispatchRejectionRequest,
        receipt:JSON.parse(row.receipt_json) as RecoverDispatchRejectionReceipt} : undefined;
    },
    insertReceipt: (operatorId,taskId,key,request,receipt,dependencies) => {
      this.db.prepare(`INSERT INTO dispatch_recovery_receipts
        (operator_id,task_id,request_key,request_json,receipt_json,dependencies_json) VALUES (?,?,?,?,?,?)`)
        .run(operatorId,taskId,key,JSON.stringify(request),JSON.stringify(receipt),JSON.stringify(dependencies));
    },
  };

  readonly scopedInputs: ScopedInputStore = {
    byId: id => this.readScopedInput("id", id),
    byOutbound: id => this.readScopedInput("outbound_id", id),
    count: () => (this.db.prepare("SELECT count(*) AS n FROM scoped_goal_inputs").get() as {n:number}).n,
    insert: r => { this.db.prepare("INSERT INTO scoped_goal_inputs(id,outbound_id,attempt_id,version,active,expires_at,record_json) VALUES(?,?,?,?,?,?,?)")
      .run(r.id, r.outboundId, r.authority.attemptId, r.version, Number(r.content !== null), r.authority.expiresAt, JSON.stringify(r)); },
    activeForAttempt: attempt => (this.db.prepare("SELECT record_json FROM scoped_goal_inputs WHERE attempt_id = ? AND active = 1")
      .all(attempt) as {record_json:string}[]).map(row => JSON.parse(row.record_json) as ScopedInputReceipt),
    expired: now => (this.db.prepare("SELECT record_json FROM scoped_goal_inputs WHERE active = 1 AND expires_at <= ? ORDER BY expires_at LIMIT 128")
      .all(now) as {record_json:string}[]).map(row => JSON.parse(row.record_json) as ScopedInputReceipt),
    proposedVersion: (attempt, version) => !!this.db.prepare(
      "SELECT 1 FROM scoped_goal_inputs WHERE attempt_id = ? AND version = ? AND outbound_id IS NOT NULL LIMIT 1").get(attempt, version),
    redact: (r, accepted=false) => { this.db.prepare(
      "UPDATE scoped_goal_inputs SET active = 0, accepted = MAX(accepted, ?), record_json = ? WHERE id = ?")
      .run(Number(accepted),JSON.stringify({...r,content:null}),r.id); },
    markExposed: id => { this.db.prepare(
      "UPDATE scoped_goal_inputs SET exposed = 1 WHERE id = ? AND exposed = 0 AND active = 1").run(id); },
    quarantined: attempt => !!this.db.prepare(
      "SELECT 1 FROM scoped_goal_inputs WHERE attempt_id = ? AND exposed = 1 AND accepted = 0 LIMIT 1").get(attempt),
  };

  private readScopedInput(column: "id" | "outbound_id", id: string): ScopedInputReceipt | undefined {
    const row = this.db.prepare(`SELECT record_json FROM scoped_goal_inputs WHERE ${column} = ?`)
      .get(id) as {record_json: string} | undefined;
    return row ? JSON.parse(row.record_json) as ScopedInputReceipt : undefined;
  }

  // ── Messages ───────────────────────────────────────────────────────────────

  getMessage(messageId: string): MessageRecord | undefined {
    const row = this.db
      .prepare("SELECT * FROM messages WHERE message_id = ?")
      .get(messageId) as Record<string, unknown> | undefined;
    return row ? mapMessage(row) : undefined;
  }

  insertMessage(r: MessageRecord): void {
    this.db
      .prepare(
        `INSERT INTO messages (
          message_id, direction, worker_id, task_id, attempt_id, msg_type,
          payload_json, delivery_state, detail, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      )
      .run(
        r.messageId,
        r.direction,
        r.workerId,
        r.taskId,
        r.attemptId,
        r.msgType,
        r.payloadJson,
        r.deliveryState,
        r.detail,
        r.createdAt,
        r.updatedAt,
      );
  }

  updateMessageDelivery(
    messageId: string,
    deliveryState: MessageDeliveryState,
    detail: string | null,
    updatedAt: string,
  ): void {
    this.db
      .prepare(
        `UPDATE messages
         SET delivery_state = ?, detail = ?, updated_at = ?
         WHERE message_id = ?`,
      )
      .run(deliveryState, detail, updatedAt, messageId);
  }

  listPendingOutboundMessages(workerId: string): MessageRecord[] {
    const rows = this.db
      .prepare(
        `SELECT * FROM messages
         WHERE direction = 'outbound'
           AND worker_id = ?
           AND delivery_state IN ('pending', 'sent')
         ORDER BY created_at ASC`,
      )
      .all(workerId) as Record<string, unknown>[];
    return rows.map(mapMessage);
  }

  listMessagesByTask(taskId: string): MessageRecord[] {
    const rows = this.db
      .prepare(
        "SELECT * FROM messages WHERE task_id = ? ORDER BY created_at ASC, rowid ASC",
      )
      .all(taskId) as Record<string, unknown>[];
    return rows.map(mapMessage);
  }

  // ── Workers ────────────────────────────────────────────────────────────────

  getWorker(workerId: string): WorkerRecord | undefined {
    const row = this.db
      .prepare("SELECT * FROM workers WHERE worker_id = ?")
      .get(workerId) as Record<string, unknown> | undefined;
    return row ? mapWorker(row) : undefined;
  }

  listWorkers(): WorkerRecord[] {
    const rows = this.db
      .prepare("SELECT * FROM workers ORDER BY worker_id ASC")
      .all() as Record<string, unknown>[];
    return rows.map(mapWorker);
  }

  upsertWorker(r: WorkerRecord): void {
    this.db
      .prepare(
        `INSERT INTO workers (
          worker_id, runtime, capabilities_json, online, last_seen_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT(worker_id) DO UPDATE SET
          runtime = excluded.runtime,
          capabilities_json = excluded.capabilities_json,
          online = excluded.online,
          last_seen_at = excluded.last_seen_at,
          updated_at = excluded.updated_at`,
      )
      .run(
        r.workerId,
        r.runtime,
        r.capabilitiesJson,
        r.online ? 1 : 0,
        r.lastSeenAt,
        r.updatedAt,
      );
  }

  markAllWorkersOffline(updatedAt: string): void {
    this.db
      .prepare("UPDATE workers SET online = 0, updated_at = ?")
      .run(updatedAt);
  }

  setWorkerOnline(workerId: string, online: boolean, updatedAt: string): void {
    this.db
      .prepare(
        "UPDATE workers SET online = ?, last_seen_at = ?, updated_at = ? WHERE worker_id = ?",
      )
      .run(online ? 1 : 0, updatedAt, updatedAt, workerId);
  }

  // ── Artifacts ──────────────────────────────────────────────────────────────

  insertArtifact(r: ArtifactRecord): void {
    this.db
      .prepare(
        `INSERT OR REPLACE INTO artifacts (
          artifact_id, task_id, attempt_id, kind, uri, summary, sha256, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
      )
      .run(
        r.artifactId,
        r.taskId,
        r.attemptId,
        r.kind,
        r.uri,
        r.summary,
        r.sha256,
        r.createdAt,
      );
  }

  listArtifactsByTask(taskId: string): ArtifactRecord[] {
    const rows = this.db
      .prepare(
        "SELECT * FROM artifacts WHERE task_id = ? ORDER BY created_at ASC",
      )
      .all(taskId) as Record<string, unknown>[];
    return rows.map((row) => ({
      artifactId: String(row.artifact_id),
      taskId: String(row.task_id),
      attemptId: String(row.attempt_id),
      kind: String(row.kind),
      uri: String(row.uri),
      summary: row.summary == null ? null : String(row.summary),
      sha256: row.sha256 == null ? null : String(row.sha256),
      createdAt: String(row.created_at),
    }));
  }

  // ── Notifications ──────────────────────────────────────────────────────────

  readonly machineResults: MachineResultJournal = {
    append: (event) => {
      this.db.prepare(`
        INSERT INTO machine_results (event_id, task_id, attempt_id, input_version, verification_status, recorded_at)
        VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(event_id) DO NOTHING
      `).run(event.eventId, event.taskId, event.attemptId, event.inputVersion, event.verificationStatus, event.recordedAt);
    },
    read: (after, limit) => readMachineResults(this.db, after, limit),
  };

  /** Local host only; never creates or migrates a database. */
  static readMachineResults(dbPath: string, after?: number, limit?: number): ReturnType<MachineResultJournal["read"]> {
    const db = new Database(dbPath, { readonly: true, fileMustExist: true, timeout: 5000 });
    try {
      return readMachineResults(db, after, limit);
    } finally {
      db.close();
    }
  }

  readonly notificationIncidents: NotificationIncidentStore = {
    hasActive: () => !!this.db.prepare("SELECT 1 FROM notification_incidents LIMIT 1").get(),
    listActive: () =>
      (this.db.prepare("SELECT record_json FROM notification_incidents ORDER BY rowid").all() as Array<{ record_json: string }>)
        .map((row) => JSON.parse(row.record_json) as NotificationIncident),
    getActive: (taskId) => {
      const row = this.db.prepare("SELECT record_json FROM notification_incidents WHERE task_id = ?").get(taskId) as
        { record_json: string } | undefined;
      return row ? JSON.parse(row.record_json) as NotificationIncident : undefined;
    },
    save: (incident) => {
      this.db.prepare(`
        INSERT INTO notification_incidents (incident_id, task_id, record_json)
        VALUES (?, ?, ?) ON CONFLICT(incident_id) DO UPDATE SET record_json = excluded.record_json
      `).run(incident.incidentId, incident.taskId, JSON.stringify(incident));
    },
    refreshPending: (id, summary, payloadJson, now) => {
      this.db.prepare(`
        UPDATE notifications SET summary = ?, payload_json = ?, updated_at = ?
        WHERE notification_id = ? AND status = 'pending'
      `).run(summary, payloadJson, now, id);
    },
    deliveredTo: (id) => (this.db.prepare("SELECT notifier FROM notification_delivery_receipts WHERE notification_id = ?")
      .all(id) as Array<{ notifier: string }>).map((row) => row.notifier),
    markDelivered: (id, notifier) => {
      this.db.prepare("INSERT OR IGNORE INTO notification_delivery_receipts (notification_id, notifier) VALUES (?, ?)")
        .run(id, notifier);
    },
    close: (incidentId) => {
      this.db.prepare("DELETE FROM notification_incidents WHERE incident_id = ?").run(incidentId);
    },
  };

  getNotificationByIdempotencyKey(
    idempotencyKey: string,
  ): NotificationRecord | undefined {
    const row = this.db
      .prepare("SELECT * FROM notifications WHERE idempotency_key = ?")
      .get(idempotencyKey) as Record<string, unknown> | undefined;
    return row ? mapNotification(row) : undefined;
  }

  insertNotification(r: NotificationRecord): void {
    this.db
      .prepare(
        `INSERT OR IGNORE INTO notifications (
          notification_id, idempotency_key, task_id, attempt_id,
          kind, summary, payload_json, status, created_at, updated_at, binding_json
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      )
      .run(
        r.notificationId,
        r.idempotencyKey,
        r.taskId,
        r.attemptId,
        r.kind,
        r.summary,
        r.payloadJson,
        r.status,
        r.createdAt,
        r.updatedAt,
        r.binding ? JSON.stringify(r.binding) : null,
      );
  }

  updateNotificationStatus(
    notificationId: string,
    status: NotificationStatus,
    updatedAt: string,
  ): void {
    this.db
      .prepare(
        "UPDATE notifications SET status = ?, updated_at = ? WHERE notification_id = ?",
      )
      .run(status, updatedAt, notificationId);
  }

  listPendingNotifications(): NotificationRecord[] {
    const rows = this.db
      .prepare(
        `SELECT * FROM notifications n WHERE n.status = 'pending' AND n.task_id NOT GLOB 'tsk_ret_*'
          AND NOT EXISTS (SELECT 1 FROM goal_root_decision_notices g
            WHERE g.notice_key = n.idempotency_key AND g.state <> 'ready')
          ORDER BY n.created_at ASC`,
      )
      .all() as Record<string, unknown>[];
    return rows.map(mapNotification);
  }

  listNotificationsByTask(taskId: string): NotificationRecord[] {
    const rows = this.db
      .prepare(
        "SELECT * FROM notifications WHERE task_id = ? ORDER BY created_at ASC",
      )
      .all(taskId) as Record<string, unknown>[];
    return rows.map(mapNotification);
  }

  readonly goalOwners: GoalOwnerStore = {
    getDeferredVerification: (attemptId) => {
      const row = this.db.prepare("SELECT record_json FROM goal_deferred_verification WHERE attempt_id = ?")
        .get(attemptId) as { record_json: string } | undefined;
      return row ? JSON.parse(row.record_json) : undefined;
    },
    putDeferredVerification: (attemptId, record) => {
      this.db.prepare(`INSERT INTO goal_deferred_verification VALUES (?, ?)
        ON CONFLICT(attempt_id) DO UPDATE SET record_json = excluded.record_json`)
        .run(attemptId, JSON.stringify(record));
    },
    authorityRevision: (taskId) => (this.db.prepare("SELECT revision FROM goal_owner_authority WHERE task_id = ?")
      .get(taskId) as { revision: number } | undefined)?.revision ?? 0,
    advanceAuthorityRevision: (taskId) => {
      this.db.prepare(`INSERT INTO goal_owner_authority (task_id, revision) VALUES (?, 1)
        ON CONFLICT(task_id) DO UPDATE SET revision = revision + 1`).run(taskId);
    },
    setBinding: (taskId, owner) => {
      this.db.prepare("INSERT INTO goal_owner_bindings VALUES (?, ?)").run(taskId, JSON.stringify(owner));
    },
    getBinding: (taskId) => {
      const row = this.db.prepare("SELECT binding_json FROM goal_owner_bindings WHERE task_id = ?")
        .get(taskId) as { binding_json: string } | undefined;
      return row ? JSON.parse(row.binding_json) as GoalOwnerRecord : undefined;
    },
    insertCase: (reviewCase) => {
      this.db.prepare("INSERT INTO goal_review_cases VALUES (?, ?, ?)")
        .run(reviewCase.triggerId, reviewCase.taskId, JSON.stringify(reviewCase));
    },
    insertArbitration: (arbitration) => {
      this.db.prepare("INSERT INTO goal_arbitrations VALUES (?, ?, ?)")
        .run(arbitration.triggerId, arbitration.caseId, JSON.stringify(arbitration));
    },
    getArbitration: (triggerId) => {
      const row = this.db.prepare("SELECT arbitration_json FROM goal_arbitrations WHERE trigger_id = ?")
        .get(triggerId) as { arbitration_json: string } | undefined;
      return row ? JSON.parse(row.arbitration_json) as GoalArbitrationRecord : undefined;
    },
    getArbitrationForCase: (caseId) => {
      const row = this.db.prepare("SELECT arbitration_json FROM goal_arbitrations WHERE case_id = ?")
        .get(caseId) as { arbitration_json: string } | undefined;
      return row ? JSON.parse(row.arbitration_json) as GoalArbitrationRecord : undefined;
    },
    insertParentHandoff: (handoff) => {
      this.db.prepare("INSERT INTO goal_parent_handoffs VALUES (?, ?, ?, ?, ?, ?)")
        .run(handoff.caseId, handoff.edge.parentTaskId, handoff.edge.parentInputVersion,
          handoff.childTaskId, handoff.childInputVersion, JSON.stringify(handoff));
    },
    getParentHandoff: (caseId) => {
      const row = this.db.prepare("SELECT handoff_json FROM goal_parent_handoffs WHERE case_id = ?")
        .get(caseId) as { handoff_json: string } | undefined;
      return row ? JSON.parse(row.handoff_json) as GoalParentHandoffRecord : undefined;
    },
    insertParentDecision: (job) => {
      this.db.prepare("INSERT INTO goal_parent_local_jobs VALUES (?, ?, ?)")
        .run(job.triggerId, job.caseId, JSON.stringify(job));
    },
    getParentDecision: (triggerId) => {
      const row = this.db.prepare("SELECT job_json FROM goal_parent_local_jobs WHERE trigger_id = ?")
        .get(triggerId) as { job_json: string } | undefined;
      return row ? JSON.parse(row.job_json) as GoalParentDecisionJob : undefined;
    },
    getParentDecisionForCase: (caseId) => {
      const row = this.db.prepare("SELECT job_json FROM goal_parent_local_jobs WHERE case_id = ?")
        .get(caseId) as { job_json: string } | undefined;
      return row ? JSON.parse(row.job_json) as GoalParentDecisionJob : undefined;
    },
    insertParentNativeAssessment: (record) => {
      this.db.prepare("INSERT INTO goal_parent_native_assessments VALUES (?, ?)")
        .run(record.triggerId, JSON.stringify(record));
    },
    getParentNativeAssessment: (triggerId) => {
      const row = this.db.prepare("SELECT assessment_json FROM goal_parent_native_assessments WHERE trigger_id = ?")
        .get(triggerId) as { assessment_json: string } | undefined;
      return row ? JSON.parse(row.assessment_json) as GoalParentNativeAssessment : undefined;
    },
    insertParentNativeHandoff: (record) => {
      this.db.prepare("INSERT INTO goal_parent_native_handoffs VALUES (?, ?, ?, ?)")
        .run(record.assessmentId, record.edge.parentTaskId, record.edge.parentInputVersion, JSON.stringify(record));
    },
    getParentNativeHandoff: (assessmentId) => {
      const row = this.db.prepare("SELECT handoff_json FROM goal_parent_native_handoffs WHERE assessment_id = ?")
        .get(assessmentId) as { handoff_json: string } | undefined;
      return row ? JSON.parse(row.handoff_json) as GoalParentNativeHandoffRecord : undefined;
    },
    insertRootNativeDecision: (job) => {
      this.db.prepare("INSERT INTO goal_root_native_local_jobs VALUES (?, ?, ?)")
        .run(job.triggerId, job.assessmentId, JSON.stringify(job));
    },
    getRootNativeDecision: (triggerId) => {
      const row = this.db.prepare("SELECT job_json FROM goal_root_native_local_jobs WHERE trigger_id = ?")
        .get(triggerId) as { job_json: string } | undefined;
      return row ? JSON.parse(row.job_json) as GoalRootNativeDecisionJob : undefined;
    },
    getRootNativeDecisionForAssessment: (assessmentId) => {
      const row = this.db.prepare("SELECT job_json FROM goal_root_native_local_jobs WHERE assessment_id = ?")
        .get(assessmentId) as { job_json: string } | undefined;
      return row ? JSON.parse(row.job_json) as GoalRootNativeDecisionJob : undefined;
    },
    listParentNativeHandoffs: (parentTaskId, parentInputVersion) => (this.db.prepare(`
      SELECT handoff_json FROM goal_parent_native_handoffs WHERE parent_task_id = ? AND parent_input_version = ?
      ORDER BY rowid DESC LIMIT 128
    `).all(parentTaskId, parentInputVersion) as { handoff_json: string }[])
      .map((row) => JSON.parse(row.handoff_json) as GoalParentNativeHandoffRecord),
    insertRootDecisionNotice: (notice) => {
      this.db.prepare("INSERT INTO goal_root_decision_notices VALUES (?, ?, ?)")
        .run(notice.key, notice.state, JSON.stringify(notice));
    },
    getRootDecisionNotice: (key) => {
      const row = this.db.prepare("SELECT state, notice_json FROM goal_root_decision_notices WHERE notice_key = ?")
        .get(key) as { state: GoalRootDecisionNotice["state"]; notice_json: string } | undefined;
      return row ? { ...JSON.parse(row.notice_json) as GoalRootDecisionNotice, state: row.state } : undefined;
    },
    advanceRootDecisionNotice: (key, expected, next) => this.db.prepare(
      "UPDATE goal_root_decision_notices SET state = ? WHERE notice_key = ? AND state = ?",
    ).run(next, key, expected).changes === 1,
    listParentHandoffs: (parentTaskId, parentInputVersion) => (this.db.prepare(`
      SELECT handoff_json FROM goal_parent_handoffs h
      JOIN tasks child ON child.task_id = h.child_task_id AND child.input_version = h.child_input_version
      WHERE h.parent_task_id = ? AND h.parent_input_version = ?
      ORDER BY h.rowid DESC LIMIT 128
    `).all(parentTaskId, parentInputVersion) as { handoff_json: string }[])
      .map((row) => JSON.parse(row.handoff_json) as GoalParentHandoffRecord),
    getCase: (triggerId) => {
      const row = this.db.prepare("SELECT case_json FROM goal_review_cases WHERE trigger_id = ?")
        .get(triggerId) as { case_json: string } | undefined;
      return row ? JSON.parse(row.case_json) as GoalReviewCase : undefined;
    },
    getLatestCase: (taskId) => {
      const row = this.db.prepare("SELECT case_json FROM goal_review_cases WHERE task_id = ? ORDER BY rowid DESC LIMIT 1")
        .get(taskId) as { case_json: string } | undefined;
      return row ? JSON.parse(row.case_json) as GoalReviewCase : undefined;
    },
  };

  readonly continuation: ContinuationStore = {
    transaction: (fn) => this.db.transaction(fn).immediate(),
    setContinuationPolicy: (taskId, policy: TaskContinuationPolicy) => {
      this.db.prepare("INSERT INTO continuation_policies VALUES (?, ?, 0)").run(taskId, JSON.stringify(policy));
    },
    getContinuationPolicy: (taskId) => {
      const row = this.db.prepare("SELECT policy_json FROM continuation_policies WHERE task_id = ?")
        .get(taskId) as { policy_json: string } | undefined;
      return row ? JSON.parse(row.policy_json) as TaskContinuationPolicy : undefined;
    },
    getContinuationClock: (taskId) =>
      (this.db.prepare("SELECT clock_ms FROM continuation_policies WHERE task_id = ?")
        .get(taskId) as { clock_ms: number } | undefined)?.clock_ms ?? 0,
    observeContinuationClock: (taskId, observedMs) => {
      this.db.prepare("UPDATE continuation_policies SET clock_ms = max(clock_ms, ?) WHERE task_id = ?")
        .run(observedMs, taskId);
    },
    countContinuationCalls: (rootTaskId, state) =>
      (this.db.prepare("SELECT count(*) AS n FROM continuation_calls WHERE root_task_id = ?" + (state ? " AND state = ?" : ""))
        .get(...(state ? [rootTaskId, state] : [rootTaskId])) as { n: number }).n,
    getContinuationCall: (triggerId) =>
      this.db.prepare("SELECT " + continuationColumns + " FROM continuation_calls WHERE trigger_id = ?")
        .get(triggerId) as ContinuationCallRecord | undefined,
    findUnresolvedContinuation: (snapshot, exceptTriggerId) => this.db.prepare(`
      SELECT ${continuationColumns} FROM continuation_calls WHERE task_id = @taskId AND attempt_id = @attemptId
        AND input_version = @inputVersion AND snapshot_sha256 = @snapshotSha256
        AND (@exceptTriggerId IS NULL OR trigger_id <> @exceptTriggerId)
        AND (state IN ('reserved', 'reconcile_pending') OR
          (state = 'returned' AND EXISTS (
            SELECT 1 FROM task_triggers AS t WHERE t.trigger_id = continuation_calls.trigger_id AND t.status = 'PENDING'
          ))) LIMIT 1
    `).get({ ...snapshot, exceptTriggerId: exceptTriggerId ?? null }) as ContinuationCallRecord | undefined,
    reserveContinuationCall: (call) => {
      this.db.prepare(`INSERT INTO continuation_calls (
        trigger_id, task_id, root_task_id, input_version, attempt_id, snapshot_sha256,
        state, proposal_json, expires_at_ms
      ) VALUES (@triggerId, @taskId, @rootTaskId, @inputVersion, @attemptId, @snapshotSha256,
        @state, @proposalJson, @expiresAtMs)`).run(call);
    },
    markContinuationReturned: (triggerId, proposalJson) =>
      this.db.prepare("UPDATE continuation_calls SET state = 'returned', proposal_json = ? WHERE trigger_id = ? AND state = 'reserved'")
        .run(proposalJson, triggerId).changes === 1,
    markContinuationReconcilePending: (triggerId) => {
      this.db.prepare("UPDATE continuation_calls SET state = 'reconcile_pending' WHERE trigger_id = ? AND state = 'reserved'")
        .run(triggerId);
    },
    markContinuationRejected: (triggerId) => {
      this.db.prepare("UPDATE continuation_calls SET state = 'rejected' WHERE trigger_id = ? AND state = 'reserved'")
        .run(triggerId);
    },
    listExpiredContinuationReservations: (nowMs) =>
      this.db.prepare("SELECT " + continuationColumns + " FROM continuation_calls WHERE state = 'reserved' AND expires_at_ms <= ?")
        .all(nowMs) as ContinuationCallRecord[],
    getContinuationProgress: (taskId) => {
      const row = this.db.prepare("SELECT progress_json FROM continuation_progress WHERE task_id = ?")
        .get(taskId) as { progress_json: string } | undefined;
      return row ? JSON.parse(row.progress_json) as ContinuationProgressRecord : undefined;
    },
    putContinuationProgress: (taskId, progress) => {
      this.db.prepare(`
        INSERT INTO continuation_progress (task_id, progress_json) VALUES (?, ?)
        ON CONFLICT(task_id) DO UPDATE SET progress_json = excluded.progress_json
      `).run(taskId, JSON.stringify(progress));
    },
    getContinuationRecovery: (taskId) => {
      const row = this.db.prepare("SELECT recovery_json FROM continuation_recovery WHERE task_id = ?")
        .get(taskId) as { recovery_json: string } | undefined;
      return row ? JSON.parse(row.recovery_json) as ContinuationRecovery : undefined;
    },
    putContinuationRecovery: (taskId, recovery) => {
      this.db.prepare(`
        INSERT INTO continuation_recovery (task_id, recovery_json) VALUES (?, ?)
        ON CONFLICT(task_id) DO UPDATE SET recovery_json = excluded.recovery_json
      `).run(taskId, JSON.stringify(recovery));
    },
    clearContinuationRecovery: (taskId) => {
      this.db.prepare("DELETE FROM continuation_recovery WHERE task_id = ?").run(taskId);
    },
  };

  // ── Decision Triggers, Timers & Audit ──────────────────────────────────────

  getTriggerById(triggerId: string): TaskTriggerRecord | undefined {
    const row = this.db
      .prepare("SELECT * FROM task_triggers WHERE trigger_id = ?")
      .get(triggerId) as Record<string, unknown> | undefined;
    return row ? mapTrigger(row) : undefined;
  }

  getTriggerByDedupKey(dedupKey: string): TaskTriggerRecord | undefined {
    const row = this.db
      .prepare("SELECT * FROM task_triggers WHERE dedup_key = ?")
      .get(dedupKey) as Record<string, unknown> | undefined;
    return row ? mapTrigger(row) : undefined;
  }

  insertTrigger(r: TaskTriggerRecord): void {
    this.db
      .prepare(
        `INSERT INTO task_triggers (
          trigger_id, task_id, kind, dedup_key, summary,
          payload_json, status, error, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      )
      .run(
        r.triggerId,
        r.taskId,
        r.kind,
        r.dedupKey,
        r.summary,
        r.payloadJson,
        r.status,
        r.error,
        r.createdAt,
        r.updatedAt,
      );
  }

  updateTriggerStatus(
    triggerId: string,
    status: TaskTriggerStatus,
    error: string | null,
    updatedAt: string,
  ): void {
    this.db
      .prepare(
        "UPDATE task_triggers SET status = ?, error = ?, updated_at = ? WHERE trigger_id = ?",
      )
      .run(status, error, updatedAt, triggerId);
  }

  listPendingTriggers(): TaskTriggerRecord[] {
    const rows = this.db
      .prepare(
        "SELECT * FROM task_triggers WHERE status = 'PENDING' ORDER BY created_at ASC",
      )
      .all() as Record<string, unknown>[];
    return rows.map(mapTrigger);
  }

  getTimerByKey(timerKey: string): TaskTimerRecord | undefined {
    const row = this.db
      .prepare("SELECT * FROM task_timers WHERE timer_key = ?")
      .get(timerKey) as Record<string, unknown> | undefined;
    return row ? mapTimer(row) : undefined;
  }

  upsertTimer(r: TaskTimerRecord): void {
    this.db
      .prepare(
        `INSERT INTO task_timers (
          timer_id, timer_key, task_id, fire_at, reason,
          payload_json, status, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(timer_key) DO UPDATE SET
          fire_at = excluded.fire_at,
          reason = excluded.reason,
          payload_json = excluded.payload_json,
          status = excluded.status,
          updated_at = excluded.updated_at`,
      )
      .run(
        r.timerId,
        r.timerKey,
        r.taskId,
        r.fireAt,
        r.reason,
        r.payloadJson,
        r.status,
        r.createdAt,
        r.updatedAt,
      );
  }

  listDueTimers(nowIso: string): TaskTimerRecord[] {
    const rows = this.db
      .prepare(
        "SELECT * FROM task_timers WHERE status = 'SCHEDULED' AND fire_at <= ? ORDER BY fire_at ASC",
      )
      .all(nowIso) as Record<string, unknown>[];
    return rows.map(mapTimer);
  }

  updateTimerStatus(
    timerId: string,
    status: TaskTimerStatus,
    updatedAt: string,
  ): void {
    this.db
      .prepare(
        "UPDATE task_timers SET status = ?, updated_at = ? WHERE timer_id = ?",
      )
      .run(status, updatedAt, timerId);
  }

  getDecisionByActionKey(actionKey: string): TaskDecisionRecord | undefined {
    const row = this.db
      .prepare("SELECT * FROM task_decisions WHERE action_key = ?")
      .get(actionKey) as Record<string, unknown> | undefined;
    return row ? mapDecision(row) : undefined;
  }

  insertDecision(r: TaskDecisionRecord): void {
    this.db
      .prepare(
        `INSERT INTO task_decisions (
          decision_id, action_key, trigger_id, task_id, policy_name,
          trigger_kind, input_version, proposed_action, status,
          reason, payload_json, error, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      )
      .run(
        r.decisionId,
        r.actionKey,
        r.triggerId,
        r.taskId,
        r.policyName,
        r.triggerKind,
        r.inputVersion,
        r.proposedAction,
        r.status,
        r.reason,
        r.payloadJson,
        r.error,
        r.createdAt,
      );
  }

  countAppliedReworks(taskId: string): number {
    const row = this.db.prepare(
      "SELECT count(*) AS count FROM task_decisions WHERE task_id = ? AND proposed_action = 'rework' AND status = 'applied'",
    ).get(taskId) as { count: number };
    return row.count;
  }

  readonly monetaryBudget: MonetaryBudgetStore = {
    transaction: <T>(fn: () => T): T => this.db.transaction(fn).immediate(),
    getLatestAuthorization: (rootTaskId: string): MonetaryAuthorizationRecord | undefined => {
      const row = this.db
        .prepare("SELECT * FROM monetary_authorizations WHERE root_task_id = ? ORDER BY version DESC LIMIT 1")
        .get(rootTaskId) as Record<string, unknown> | undefined;
      return row ? mapMonetaryAuthorization(row) : undefined;
    },
    getAuthorizationVersion: (rootTaskId: string, version: number): MonetaryAuthorizationRecord | undefined => {
      const row = this.db
        .prepare("SELECT * FROM monetary_authorizations WHERE root_task_id = ? AND version = ?")
        .get(rootTaskId, version) as Record<string, unknown> | undefined;
      return row ? mapMonetaryAuthorization(row) : undefined;
    },
    getAuthorizationByIdempotencyKey: (rootTaskId: string, idempotencyKey: string): MonetaryAuthorizationRecord | undefined => {
      const row = this.db
        .prepare("SELECT * FROM monetary_authorizations WHERE root_task_id = ? AND idempotency_key = ?")
        .get(rootTaskId, idempotencyKey) as Record<string, unknown> | undefined;
      return row ? mapMonetaryAuthorization(row) : undefined;
    },
    getRevocationByIdempotencyKey: (rootTaskId: string, idempotencyKey: string): MonetaryAuthorizationRecord | undefined => {
      const row = this.db
        .prepare("SELECT * FROM monetary_authorizations WHERE root_task_id = ? AND revoke_idempotency_key = ?")
        .get(rootTaskId, idempotencyKey) as Record<string, unknown> | undefined;
      return row ? mapMonetaryAuthorization(row) : undefined;
    },
    listAuthorizations: (rootTaskId: string): MonetaryAuthorizationRecord[] => {
      const rows = this.db
        .prepare("SELECT * FROM monetary_authorizations WHERE root_task_id = ? ORDER BY version ASC")
        .all(rootTaskId) as Record<string, unknown>[];
      return rows.map(mapMonetaryAuthorization);
    },
    insertAuthorization: (record: MonetaryAuthorizationRecord): void => {
      this.db
        .prepare(
          `INSERT INTO monetary_authorizations (
            root_task_id, version, authorization_id, idempotency_key, request_sha256,
            principal_id, cost_unit, cap_amount, expires_at,
            metering_adapter, metering_principal_id, metering_revision,
            default_attempt_max_spend, continuation_call_max_spend, strategy_max_spend_json,
            status, goal_digest, scope_digest, issued_at, issued_by, reason,
            revoked_at, revoked_by, revoke_reason, revoke_decision_ref,
            revoke_idempotency_key, revoke_request_sha256
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(
          record.rootTaskId,
          record.version,
          record.authorizationId,
          record.idempotencyKey,
          record.requestSha256,
          record.principalId,
          record.costUnit,
          record.capAmount,
          record.expiresAt,
          record.meteringAdapter,
          record.meteringPrincipalId,
          record.meteringRevision,
          record.defaultAttemptMaxSpend,
          record.continuationCallMaxSpend,
          record.strategyMaxSpendJson,
          record.status,
          record.goalDigest,
          record.scopeDigest,
          record.issuedAt,
          record.issuedBy,
          record.reason,
          record.revokedAt,
          record.revokedBy,
          record.revokeReason,
          record.revokeDecisionRef,
          record.revokeIdempotencyKey,
          record.revokeRequestSha256,
        );
    },
    markAuthorizationSuperseded: (rootTaskId: string, version: number): boolean => {
      const info = this.db
        .prepare(
          "UPDATE monetary_authorizations SET status = 'superseded' WHERE root_task_id = ? AND version = ? AND status = 'active'",
        )
        .run(rootTaskId, version);
      return info.changes > 0;
    },
    revokeAuthorization: (rootTaskId, version, revocation): boolean => {
      const info = this.db
        .prepare(
          `UPDATE monetary_authorizations
           SET status = 'revoked', revoked_at = ?, revoked_by = ?, revoke_reason = ?,
               revoke_decision_ref = ?, revoke_idempotency_key = ?, revoke_request_sha256 = ?
           WHERE root_task_id = ? AND version = ? AND status = 'active'`,
        )
        .run(
          revocation.revokedAt,
          revocation.revokedBy,
          revocation.revokeReason,
          revocation.revokeDecisionRef,
          revocation.revokeIdempotencyKey,
          revocation.revokeRequestSha256,
          rootTaskId,
          version,
        );
      return info.changes > 0;
    },
    getReservation: (reservationId: string): MonetaryReservationRecord | undefined => {
      const row = this.db
        .prepare("SELECT * FROM monetary_reservations WHERE reservation_id = ?")
        .get(reservationId) as Record<string, unknown> | undefined;
      return row ? mapMonetaryReservation(row) : undefined;
    },
    getReservationByOperation: (rootTaskId, operationKind, operationId): MonetaryReservationRecord | undefined => {
      const row = this.db
        .prepare(
          "SELECT * FROM monetary_reservations WHERE root_task_id = ? AND operation_kind = ? AND operation_id = ?",
        )
        .get(rootTaskId, operationKind, operationId) as Record<string, unknown> | undefined;
      return row ? mapMonetaryReservation(row) : undefined;
    },
    findSettledByProviderReceipt: (rootTaskId, providerReceiptId): MonetaryReservationRecord | undefined => {
      const row = this.db
        .prepare(
          "SELECT * FROM monetary_reservations WHERE root_task_id = ? AND provider_receipt_id = ? AND status = 'settled' LIMIT 1",
        )
        .get(rootTaskId, providerReceiptId) as Record<string, unknown> | undefined;
      return row ? mapMonetaryReservation(row) : undefined;
    },
    getReceiptEvidence: (reservationId, providerReceiptId, isFinal): MonetaryReceiptEvidenceRecord | undefined => {
      const row = this.db
        .prepare(
          `SELECT * FROM monetary_receipt_evidence
           WHERE reservation_id = ? AND provider_receipt_id = ? AND is_final = ?`,
        )
        .get(reservationId, providerReceiptId, isFinal ? 1 : 0) as Record<string, unknown> | undefined;
      return row ? mapMonetaryReceiptEvidence(row) : undefined;
    },
    findReceiptEvidenceByProviderId: (rootTaskId, providerReceiptId): MonetaryReceiptEvidenceRecord | undefined => {
      const row = this.db
        .prepare(
          `SELECT * FROM monetary_receipt_evidence
           WHERE root_task_id = ? AND provider_receipt_id = ?
           ORDER BY is_final DESC, rowid ASC LIMIT 1`,
        )
        .get(rootTaskId, providerReceiptId) as Record<string, unknown> | undefined;
      return row ? mapMonetaryReceiptEvidence(row) : undefined;
    },
    countReceiptEvidence: (reservationId): number => {
      const row = this.db
        .prepare("SELECT COUNT(*) AS cnt FROM monetary_receipt_evidence WHERE reservation_id = ?")
        .get(reservationId) as { cnt: number };
      return row.cnt;
    },
    insertReceiptEvidence: (record: MonetaryReceiptEvidenceRecord): void => {
      this.db
        .prepare(
          `INSERT INTO monetary_receipt_evidence (
            reservation_id, root_task_id, provider_receipt_id, is_final,
            receipt_sha256, actual_amount, cost_unit, metered_at, recorded_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(
          record.reservationId,
          record.rootTaskId,
          record.providerReceiptId,
          record.isFinal ? 1 : 0,
          record.receiptSha256,
          record.actualAmount,
          record.costUnit,
          record.meteredAt,
          record.recordedAt,
        );
    },
    listReservations: (rootTaskId: string): MonetaryReservationRecord[] => {
      const rows = this.db
        .prepare("SELECT * FROM monetary_reservations WHERE root_task_id = ? ORDER BY rowid ASC")
        .all(rootTaskId) as Record<string, unknown>[];
      return rows.map(mapMonetaryReservation);
    },
    insertReservation: (record: MonetaryReservationRecord): void => {
      this.db
        .prepare(
          `INSERT INTO monetary_reservations (
            reservation_id, root_task_id, task_id, operation_kind, operation_id,
            request_sha256, input_version, authorization_id, authorization_version,
            cost_unit, reserved_amount, status, exposed, reserved_at, expires_at,
            actual_amount, overrun_amount, provider_receipt_id, receipt_sha256,
            metered_at, settled_at, provisional_amount, provisional_receipt_id,
            provisional_metered_at, late_after_expiry, late_after_revocation,
            pending_reason, updated_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(
          record.reservationId,
          record.rootTaskId,
          record.taskId,
          record.operationKind,
          record.operationId,
          record.requestSha256,
          record.inputVersion,
          record.authorizationId,
          record.authorizationVersion,
          record.costUnit,
          record.reservedAmount,
          record.status,
          record.exposed ? 1 : 0,
          record.reservedAt,
          record.expiresAt,
          record.actualAmount,
          record.overrunAmount,
          record.providerReceiptId,
          record.receiptSha256,
          record.meteredAt,
          record.settledAt,
          record.provisionalAmount,
          record.provisionalReceiptId,
          record.provisionalMeteredAt,
          record.lateAfterExpiry ? 1 : 0,
          record.lateAfterRevocation ? 1 : 0,
          record.pendingReason,
          record.updatedAt,
        );
    },
    markReservationExposed: (reservationId, updatedAt): boolean => {
      const info = this.db
        .prepare("UPDATE monetary_reservations SET exposed = 1, updated_at = ? WHERE reservation_id = ? AND exposed = 0")
        .run(updatedAt, reservationId);
      return info.changes > 0;
    },
    markReservationReconcilePending: (reservationId, reason, updatedAt): boolean => {
      const info = this.db
        .prepare(
          `UPDATE monetary_reservations
           SET status = 'reconcile_pending', pending_reason = ?, updated_at = ?
           WHERE reservation_id = ? AND status = 'reserved'`,
        )
        .run(reason, updatedAt, reservationId);
      return info.changes > 0;
    },
    markReservationCancelledUnexposed: (reservationId, reason, updatedAt): boolean => {
      const info = this.db
        .prepare(
          `UPDATE monetary_reservations
           SET status = 'cancelled_unexposed', pending_reason = ?, updated_at = ?
           WHERE reservation_id = ? AND status = 'reserved' AND exposed = 0`,
        )
        .run(reason, updatedAt, reservationId);
      return info.changes > 0;
    },
    recordProvisionalUsage: (reservationId, provisional): boolean => {
      const info = this.db
        .prepare(
          `UPDATE monetary_reservations
           SET provisional_amount = ?, provisional_receipt_id = ?, provisional_metered_at = ?, updated_at = ?
           WHERE reservation_id = ?
             AND status IN ('reserved', 'reconcile_pending')
             AND (provisional_amount IS NULL OR provisional_amount <= ?)`,
        )
        .run(
          provisional.provisionalAmount,
          provisional.provisionalReceiptId,
          provisional.provisionalMeteredAt,
          provisional.updatedAt,
          reservationId,
          provisional.provisionalAmount,
        );
      return info.changes > 0;
    },
    settleReservation: (reservationId, settlement): boolean => {
      const info = this.db
        .prepare(
          `UPDATE monetary_reservations
           SET status = 'settled', actual_amount = ?, overrun_amount = ?,
               provider_receipt_id = ?, receipt_sha256 = ?, metered_at = ?,
               settled_at = ?, late_after_expiry = ?, late_after_revocation = ?,
               pending_reason = NULL, updated_at = ?
           WHERE reservation_id = ?
             AND status IN ('reserved', 'reconcile_pending')
             AND (provisional_amount IS NULL OR provisional_amount <= ?)`,
        )
        .run(
          settlement.actualAmount,
          settlement.overrunAmount,
          settlement.providerReceiptId,
          settlement.receiptSha256,
          settlement.meteredAt,
          settlement.settledAt,
          settlement.lateAfterExpiry ? 1 : 0,
          settlement.lateAfterRevocation ? 1 : 0,
          settlement.settledAt,
          reservationId,
          settlement.actualAmount,
        );
      return info.changes > 0;
    },
    listConflicts: (rootTaskId: string): MonetaryConflictRecord[] => {
      const rows = this.db
        .prepare("SELECT * FROM monetary_conflicts WHERE root_task_id = ? ORDER BY rowid ASC")
        .all(rootTaskId) as Record<string, unknown>[];
      return rows.map(mapMonetaryConflict);
    },
    insertConflict: (record: MonetaryConflictRecord): void => {
      this.db
        .prepare(
          `INSERT INTO monetary_conflicts (
            conflict_id, root_task_id, reservation_id, kind, provider_receipt_id,
            receipt_sha256, incoming_amount, incoming_cost_unit, incoming_metered_at,
            detail, recorded_at, resolved
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(
          record.conflictId,
          record.rootTaskId,
          record.reservationId,
          record.kind,
          record.providerReceiptId,
          record.receiptSha256,
          record.incomingAmount,
          record.incomingCostUnit,
          record.incomingMeteredAt,
          record.detail,
          record.recordedAt,
          record.resolved ? 1 : 0,
        );
    },
    getClock: (rootTaskId: string): number => {
      const row = this.db
        .prepare("SELECT highwater_ms FROM monetary_budget_clocks WHERE root_task_id = ?")
        .get(rootTaskId) as { highwater_ms: number } | undefined;
      return row?.highwater_ms ?? 0;
    },
    observeClock: (rootTaskId: string, observedMs: number): number => {
      this.db
        .prepare(
          `INSERT INTO monetary_budget_clocks (root_task_id, highwater_ms)
           VALUES (?, ?)
           ON CONFLICT(root_task_id) DO UPDATE SET highwater_ms = max(highwater_ms, excluded.highwater_ms)`,
        )
        .run(rootTaskId, observedMs);
      const row = this.db
        .prepare("SELECT highwater_ms FROM monetary_budget_clocks WHERE root_task_id = ?")
        .get(rootTaskId) as { highwater_ms: number };
      return row.highwater_ms;
    },
  };

  listDecisionsByTask(taskId: string): TaskDecisionRecord[] {
    const rows = this.db
      .prepare(
        "SELECT * FROM task_decisions WHERE task_id = ? ORDER BY created_at ASC",
      )
      .all(taskId) as Record<string, unknown>[];
    return rows.map(mapDecision);
  }
}

function mapEvent(row: Record<string, unknown>): EventRecord {
  return {
    eventId: String(row.event_id),
    source: String(row.source),
    kind: String(row.kind),
    occurredAt: String(row.occurred_at),
    dedupKey: row.dedup_key == null ? null : String(row.dedup_key),
    groupKey: row.group_key == null ? null : String(row.group_key),
    subscriptionKey:
      row.subscription_key == null ? null : String(row.subscription_key),
    payloadJson: String(row.payload_json),
    rawText: row.raw_text == null ? null : String(row.raw_text),
    taskId: row.task_id == null ? null : String(row.task_id),
    routingStatus: row.routing_status === "RETURN_PENDING" ? "PENDING" : String(row.routing_status ?? "ROUTED") as EventRoutingStatus,
    createdAt: String(row.created_at),
  };
}

function mapTask(row: Record<string, unknown>): TaskRecord {
  return {
    taskId: String(row.task_id),
    pluginName: String(row.plugin_name),
    title: String(row.title),
    goal: String(row.goal),
    phase: String(row.phase),
    status: String(row.status) as TaskRecord["status"],
    inputVersion: Number(row.input_version),
    groupKey: row.group_key == null ? null : String(row.group_key),
    requiredResourcesJson: String(row.required_resources_json),
    requiredCapabilitiesJson: String(row.required_capabilities_json),
    authScopeJson: String(row.auth_scope_json),
    contextJson: String(row.context_json),
    deliverableSpecJson: String(row.deliverable_spec_json),
    activeAttemptId:
      row.active_attempt_id == null ? null : String(row.active_attempt_id),
    pendingInputRequestJson:
      row.pending_input_request_json == null
        ? null
        : String(row.pending_input_request_json),
    approvalGateJson:
      row.approval_gate_json == null ? null : String(row.approval_gate_json),
    approvedKeysJson:
      row.approved_keys_json == null ? "[]" : String(row.approved_keys_json),
    revokedActionsJson:
      row.revoked_actions_json == null ? "[]" : String(row.revoked_actions_json),
    createdAt: String(row.created_at),
    updatedAt: String(row.updated_at),
  };
}

function mapAttempt(row: Record<string, unknown>): AttemptRecord {
  return {
    attemptId: String(row.attempt_id),
    taskId: String(row.task_id),
    workerId: String(row.worker_id),
    phase: String(row.phase),
    status: String(row.status) as AttemptRecord["status"],
    executionHandle:
      row.execution_handle == null ? null : String(row.execution_handle),
    dispatchedInputVersion: Number(row.dispatched_input_version),
    acceptedInputVersion: Number(row.accepted_input_version),
    packetJson: String(row.packet_json),
    lastHeartbeatAt:
      row.last_heartbeat_at == null ? null : String(row.last_heartbeat_at),
    lastProgressAt:
      row.last_progress_at == null ? null : String(row.last_progress_at),
    lastCheckpointId:
      row.last_checkpoint_id == null ? null : String(row.last_checkpoint_id),
    evidenceJson: String(row.evidence_json),
    resultJson: row.result_json == null ? null : String(row.result_json),
    verificationJson:
      row.verification_json == null ? null : String(row.verification_json),
    error: row.error == null ? null : String(row.error),
    createdAt: String(row.created_at),
    updatedAt: String(row.updated_at),
  };
}

function mapMessage(row: Record<string, unknown>): MessageRecord {
  return {
    messageId: String(row.message_id),
    direction: String(row.direction) as MessageRecord["direction"],
    workerId: String(row.worker_id),
    taskId: row.task_id == null ? null : String(row.task_id),
    attemptId: row.attempt_id == null ? null : String(row.attempt_id),
    msgType: String(row.msg_type),
    payloadJson: String(row.payload_json),
    deliveryState: String(row.delivery_state) as MessageDeliveryState,
    detail: row.detail == null ? null : String(row.detail),
    createdAt: String(row.created_at),
    updatedAt: String(row.updated_at),
  };
}

function mapWorker(row: Record<string, unknown>): WorkerRecord {
  return {
    workerId: String(row.worker_id),
    runtime: String(row.runtime),
    capabilitiesJson: String(row.capabilities_json),
    online: Boolean(row.online),
    lastSeenAt: String(row.last_seen_at),
    updatedAt: String(row.updated_at),
  };
}

function mapNotification(row: Record<string, unknown>): NotificationRecord {
  return {
    notificationId: String(row.notification_id),
    ...(row.binding_json == null ? {} : { binding: JSON.parse(String(row.binding_json)) as NotificationBinding }),
    idempotencyKey: String(row.idempotency_key),
    taskId: String(row.task_id),
    attemptId: row.attempt_id == null ? null : String(row.attempt_id),
    kind: String(row.kind) as NotificationRecord["kind"],
    summary: String(row.summary),
    payloadJson: String(row.payload_json),
    status: row.status === "return_pending" ? "pending" : String(row.status) as NotificationStatus,
    createdAt: String(row.created_at),
    updatedAt: String(row.updated_at),
  };
}

function mapTrigger(row: Record<string, unknown>): TaskTriggerRecord {
  return {
    triggerId: String(row.trigger_id),
    taskId: String(row.task_id),
    kind: String(row.kind) as TaskTriggerRecord["kind"],
    dedupKey: row.dedup_key == null ? null : String(row.dedup_key),
    summary: row.summary == null ? null : String(row.summary),
    payloadJson: String(row.payload_json),
    status: String(row.status) as TaskTriggerStatus,
    error: row.error == null ? null : String(row.error),
    createdAt: String(row.created_at),
    updatedAt: String(row.updated_at),
  };
}

function mapTimer(row: Record<string, unknown>): TaskTimerRecord {
  return {
    timerId: String(row.timer_id),
    timerKey: String(row.timer_key),
    taskId: String(row.task_id),
    fireAt: String(row.fire_at),
    reason: String(row.reason),
    payloadJson: String(row.payload_json),
    status: String(row.status) as TaskTimerStatus,
    createdAt: String(row.created_at),
    updatedAt: String(row.updated_at),
  };
}

function mapDecision(row: Record<string, unknown>): TaskDecisionRecord {
  return {
    decisionId: String(row.decision_id),
    actionKey: row.action_key == null ? null : String(row.action_key),
    triggerId: String(row.trigger_id),
    taskId: String(row.task_id),
    policyName: String(row.policy_name),
    triggerKind: String(row.trigger_kind) as TaskDecisionRecord["triggerKind"],
    inputVersion: Number(row.input_version),
    proposedAction: String(row.proposed_action),
    status: String(row.status) as TaskDecisionStatus,
    reason: row.reason == null ? null : String(row.reason),
    payloadJson: String(row.payload_json),
    error: row.error == null ? null : String(row.error),
    createdAt: String(row.created_at),
  };
}

function mapTriageKeyCounters(row: Record<string, unknown>): EventTriageKeyCounters {
  return {
    scopeId: String(row.scope_id),
    fingerprint: String(row.fingerprint),
    lastCycle: Number(row.last_cycle),
    lastFencingToken: Number(row.last_fencing_token),
    updatedAt: String(row.updated_at),
  };
}

function mapTriageCycle(row: Record<string, unknown>): EventTriageCycleRecord {
  return {
    cycleId: String(row.cycle_id),
    scopeId: String(row.scope_id),
    fingerprint: String(row.fingerprint),
    taskId: String(row.task_id),
    cycleNumber: Number(row.cycle_number),
    active: Boolean(row.active),
    initialRevisionJson: row.initial_revision_json == null ? null : String(row.initial_revision_json),
    latestRevisionJson: row.latest_revision_json == null ? null : String(row.latest_revision_json),
    evidenceCount: Number(row.evidence_count),
    createdAt: String(row.created_at),
    updatedAt: String(row.updated_at),
    closedAt: row.closed_at == null ? null : String(row.closed_at),
    closedStatus: row.closed_status == null ? null : String(row.closed_status),
  };
}

function mapTriageEvidence(row: Record<string, unknown>): EventTriageEvidenceRecord {
  return {
    evidenceId: String(row.evidence_id),
    cycleId: String(row.cycle_id),
    scopeId: String(row.scope_id),
    fingerprint: String(row.fingerprint),
    taskId: String(row.task_id),
    eventId: String(row.event_id),
    dedupKey: row.dedup_key == null ? null : String(row.dedup_key),
    source: String(row.source),
    kind: String(row.kind),
    occurredAt: String(row.occurred_at),
    summary: row.summary == null ? null : String(row.summary),
    revisionJson: row.revision_json == null ? null : String(row.revision_json),
    payloadSha256: String(row.payload_sha256),
    fencingToken: row.fencing_token == null ? null : Number(row.fencing_token),
    holderId: row.holder_id == null ? null : String(row.holder_id),
    recordedAt: String(row.recorded_at),
  };
}

function mapTriageReceipt(row: Record<string, unknown>): EventTriageReceiptRecord {
  return {
    scopeId: String(row.scope_id),
    eventId: String(row.event_id),
    dedupKey: row.dedup_key == null ? null : String(row.dedup_key),
    fingerprint: String(row.fingerprint),
    requestSha256: String(row.request_sha256),
    outcome: String(row.outcome) as EventTriageReceiptRecord["outcome"],
    cycleId: String(row.cycle_id),
    cycleNumber: Number(row.cycle_number),
    taskId: String(row.task_id),
    evidenceId: String(row.evidence_id),
    inputVersion: Number(row.input_version),
    fencingToken: row.fencing_token == null ? null : Number(row.fencing_token),
    recordedAt: String(row.recorded_at),
  };
}

function mapTriageLease(row: Record<string, unknown>): EventTriageLeaseRecord {
  return {
    cycleId: String(row.cycle_id),
    scopeId: String(row.scope_id),
    fingerprint: String(row.fingerprint),
    taskId: String(row.task_id),
    fencingToken: Number(row.fencing_token),
    holderId: String(row.holder_id),
    state: String(row.state) as EventTriageLeaseRecord["state"],
    acquiredAt: String(row.acquired_at),
    renewedAt: String(row.renewed_at),
    expiresAt: String(row.expires_at),
    expiresAtMs: Number(row.expires_at_ms),
    inFlightOpId: row.in_flight_op_id == null ? null : String(row.in_flight_op_id),
    inFlightOpState:
      row.in_flight_op_state == null
        ? null
        : (String(row.in_flight_op_state) as EventTriageLeaseRecord["inFlightOpState"]),
    inFlightAttemptId: row.in_flight_attempt_id == null ? null : String(row.in_flight_attempt_id),
    inFlightOpDetail: row.in_flight_op_detail == null ? null : String(row.in_flight_op_detail),
    lastQueriedOpId: row.last_queried_op_id == null ? null : String(row.last_queried_op_id),
    lastQueriedOutcome:
      row.last_queried_outcome == null
        ? null
        : (String(row.last_queried_outcome) as EventTriageLeaseRecord["lastQueriedOutcome"]),
    lastQueriedAt: row.last_queried_at == null ? null : String(row.last_queried_at),
    updatedAt: String(row.updated_at),
  };
}

function mapMonetaryAuthorization(row: Record<string, unknown>): MonetaryAuthorizationRecord {
  return {
    rootTaskId: String(row.root_task_id),
    version: Number(row.version),
    authorizationId: String(row.authorization_id),
    idempotencyKey: String(row.idempotency_key),
    requestSha256: String(row.request_sha256),
    principalId: String(row.principal_id),
    costUnit: String(row.cost_unit),
    capAmount: Number(row.cap_amount),
    expiresAt: String(row.expires_at),
    meteringAdapter: String(row.metering_adapter),
    meteringPrincipalId: String(row.metering_principal_id),
    meteringRevision: String(row.metering_revision),
    defaultAttemptMaxSpend: row.default_attempt_max_spend == null ? null : Number(row.default_attempt_max_spend),
    continuationCallMaxSpend: row.continuation_call_max_spend == null ? null : Number(row.continuation_call_max_spend),
    strategyMaxSpendJson: row.strategy_max_spend_json == null ? null : String(row.strategy_max_spend_json),
    status: String(row.status) as MonetaryAuthorizationRecord["status"],
    goalDigest: String(row.goal_digest),
    scopeDigest: String(row.scope_digest),
    issuedAt: String(row.issued_at),
    issuedBy: String(row.issued_by),
    reason: row.reason == null ? null : String(row.reason),
    revokedAt: row.revoked_at == null ? null : String(row.revoked_at),
    revokedBy: row.revoked_by == null ? null : String(row.revoked_by),
    revokeReason: row.revoke_reason == null ? null : String(row.revoke_reason),
    revokeDecisionRef: row.revoke_decision_ref == null ? null : String(row.revoke_decision_ref),
    revokeIdempotencyKey: row.revoke_idempotency_key == null ? null : String(row.revoke_idempotency_key),
    revokeRequestSha256: row.revoke_request_sha256 == null ? null : String(row.revoke_request_sha256),
  };
}

function mapMonetaryReservation(row: Record<string, unknown>): MonetaryReservationRecord {
  return {
    reservationId: String(row.reservation_id),
    rootTaskId: String(row.root_task_id),
    taskId: String(row.task_id),
    operationKind: String(row.operation_kind) as MonetaryReservationRecord["operationKind"],
    operationId: String(row.operation_id),
    requestSha256: String(row.request_sha256),
    inputVersion: Number(row.input_version),
    authorizationId: String(row.authorization_id),
    authorizationVersion: Number(row.authorization_version),
    costUnit: String(row.cost_unit),
    reservedAmount: Number(row.reserved_amount),
    status: String(row.status) as MonetaryReservationRecord["status"],
    exposed: Number(row.exposed) !== 0,
    reservedAt: String(row.reserved_at),
    expiresAt: String(row.expires_at),
    actualAmount: row.actual_amount == null ? null : Number(row.actual_amount),
    overrunAmount: row.overrun_amount == null ? null : Number(row.overrun_amount),
    providerReceiptId: row.provider_receipt_id == null ? null : String(row.provider_receipt_id),
    receiptSha256: row.receipt_sha256 == null ? null : String(row.receipt_sha256),
    meteredAt: row.metered_at == null ? null : String(row.metered_at),
    settledAt: row.settled_at == null ? null : String(row.settled_at),
    provisionalAmount: row.provisional_amount == null ? null : Number(row.provisional_amount),
    provisionalReceiptId: row.provisional_receipt_id == null ? null : String(row.provisional_receipt_id),
    provisionalMeteredAt: row.provisional_metered_at == null ? null : String(row.provisional_metered_at),
    lateAfterExpiry: Number(row.late_after_expiry) !== 0,
    lateAfterRevocation: Number(row.late_after_revocation) !== 0,
    pendingReason: row.pending_reason == null ? null : String(row.pending_reason),
    updatedAt: String(row.updated_at),
  };
}

function mapMonetaryReceiptEvidence(row: Record<string, unknown>): MonetaryReceiptEvidenceRecord {
  return {
    reservationId: String(row.reservation_id),
    rootTaskId: String(row.root_task_id),
    providerReceiptId: String(row.provider_receipt_id),
    isFinal: Number(row.is_final) !== 0,
    receiptSha256: String(row.receipt_sha256),
    actualAmount: Number(row.actual_amount),
    costUnit: String(row.cost_unit),
    meteredAt: String(row.metered_at),
    recordedAt: String(row.recorded_at),
  };
}

function mapMonetaryConflict(row: Record<string, unknown>): MonetaryConflictRecord {
  return {
    conflictId: String(row.conflict_id),
    rootTaskId: String(row.root_task_id),
    reservationId: String(row.reservation_id),
    kind: String(row.kind) as MonetaryConflictRecord["kind"],
    providerReceiptId: row.provider_receipt_id == null ? null : String(row.provider_receipt_id),
    receiptSha256: row.receipt_sha256 == null ? null : String(row.receipt_sha256),
    incomingAmount: row.incoming_amount == null ? null : Number(row.incoming_amount),
    incomingCostUnit: row.incoming_cost_unit == null ? null : String(row.incoming_cost_unit),
    incomingMeteredAt: row.incoming_metered_at == null ? null : String(row.incoming_metered_at),
    detail: String(row.detail),
    recordedAt: String(row.recorded_at),
    resolved: Number(row.resolved) !== 0,
  };
}
