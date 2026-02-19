export type ApplicationStatus = "SUBMITTED";

export interface CreateApplicationFormValues {
  memberId: string;
  requestedAmountDollars: string;
  annualIncomeDollars: string;
  creditScore: string;
  dtiPercent: string;
}

export interface CreateApplicationRequestPayload {
  memberId: string;
  requestedAmountCents: number;
  annualIncomeCents: number;
  creditScore: number;
  dtiBps: number;
}

export interface CreateApplicationResponse {
  applicationId: string;
  status: ApplicationStatus;
}

export type UnderwritingDecision = "APPROVED" | "REVIEW" | "DECLINED";

export interface DecisionResponse {
  applicationId: string;
  decision: UnderwritingDecision;
  reasonCodes: string[];
  createdAt: string;
}

export interface NotificationResponse {
  id: string;
  applicationId: string;
  memberId: string;
  channel: string;
  template: string;
  status: string;
  outcome: "APPROVED" | "DECLINED" | "REVIEW" | "UNKNOWN";
  userMessage: string;
  createdAt: string;
}

export type NotificationState = "idle" | "loading" | "streaming" | "received" | "error";

export interface ErrorResponse {
  timestamp?: string;
  status?: number;
  error?: string;
  message: string;
}

export type PollingState =
  | "idle"
  | "polling"
  | "decision_received"
  | "timeout"
  | "error";

export type ApiSpecState = "loading" | "ready" | "error";

export type ToastType = "info" | "success" | "warning" | "error";

export interface Toast {
  id: string;
  type: ToastType;
  title: string;
  message: string;
  timestamp: number;
}

export type PipelineStageStatus = "idle" | "active" | "complete" | "error";

export interface PipelineStage {
  id: string;
  label: string;
  service: string;
  outputTopic: string;
  status: PipelineStageStatus;
}

export interface TimelineFilters {
  topic: string;
  eventType: string;
  applicationId: string;
}

export interface EventLedgerItem {
  id: string;
  topic: string;
  partition: number;
  offset: number;
  recordKey: string | null;
  eventType: string;
  eventId: string;
  applicationId: string | null;
  occurredAt: string;
  payload: Record<string, unknown>;
  ingestedAt: string;
}

export interface EventsPageResponse {
  events: EventLedgerItem[];
  nextCursor: string | null;
  hasMore: boolean;
}

export interface ReplayRequest {
  fromOccurredAt: string;
  topics?: string[];
}

export interface ReplayResponse {
  replayedCount: number;
  sourceTopics: string[];
  startedAt: string;
  completedAt: string;
  applicationId?: string | null;
}

export interface FailureModeStatusResponse {
  enabled: boolean;
  remainingFailures: number;
}

export type FlowTimelineEntryKind = "info" | "failure" | "recovery";

export interface FlowTimelineEntry {
  kind: FlowTimelineEntryKind;
  message: string;
}

export type FailureModeKind = "origination" | "notification";

export interface FailureLifecycleTracker {
  mode: FailureModeKind;
  armedAt: string;
  lastKnownRemaining: number;
  failureObserved: boolean;
  failureObservedAt?: string;
  recoveryObserved: boolean;
  recoveryObservedAt?: string;
}
