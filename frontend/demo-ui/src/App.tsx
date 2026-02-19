import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type { FormEvent } from "react";
import SwaggerUI from "swagger-ui-react";
import "./App.css";
import type {
  ApiSpecState,
  CreateApplicationFormValues,
  CreateApplicationResponse,
  DecisionResponse,
  ErrorResponse,
  EventsPageResponse,
  FailureLifecycleTracker,
  FailureModeKind,
  FailureModeStatusResponse,
  FlowTimelineEntry,
  NotificationResponse,
  NotificationState,
  PipelineStage,
  PipelineStageStatus,
  PollingState,
  ReplayResponse,
  TimelineFilters,
  Toast,
  ToastType,
} from "./types";
import {
  buildCreateApplicationCurl,
  buildCreateApplicationPayload,
  buildLedgerQueryString,
  formatPrettyJson,
  mergeLedgerEvents,
} from "./utils";
import { POLL_INTERVAL_MS, POLL_TIMEOUT_MS } from "./config";

const MAX_POLL_ATTEMPTS = Math.ceil(POLL_TIMEOUT_MS / POLL_INTERVAL_MS);
const TIMEOUT_SECONDS = Math.max(1, Math.round(POLL_TIMEOUT_MS / 1000));
const TIMEOUT_MESSAGE = `Polling timed out after ${TIMEOUT_SECONDS} seconds.`;
const LEDGER_PAGE_LIMIT = 200;
const TOAST_DISMISS_MS = 8000;
const FAILURE_MODE_POLL_MS = 1000;

type ApiSpecTab = "origination" | "underwriting";
type TimelineStreamState = "idle" | "connecting" | "connected" | "error";
type NotificationStreamState = "idle" | "connecting" | "connected" | "error";
type FailureModeConfig = {
  endpoint: string;
  label: string;
  armMessage: string;
  recoveryTopic: string;
};

const PIPELINE_DEFINITIONS: Omit<PipelineStage, "status">[] = [
  { id: "origination", label: "Origination", service: "loan-origination-api", outputTopic: "loan.applications.submitted" },
  { id: "fraud", label: "Fraud Check", service: "fraud-service", outputTopic: "loan.fraud.completed" },
  { id: "joiner", label: "Joiner", service: "application-joiner", outputTopic: "loan.applications.ready" },
  { id: "underwriting", label: "Underwriting", service: "underwriting-worker", outputTopic: "loan.decisions.made" },
  { id: "notification", label: "Notification", service: "notification-service", outputTopic: "loan.notifications.sent" },
];

const FAILURE_MODE_CONFIG: Record<FailureModeKind, FailureModeConfig> = {
  origination: {
    endpoint: "/api/origination/internal/test/failure-modes/kafka-publish",
    label: "origination publish",
    armMessage: "Armed outbox publish failure for next origination Kafka publish.",
    recoveryTopic: "loan.applications.submitted",
  },
  notification: {
    endpoint: "/api/notification/internal/test/failure-modes/kafka-publish",
    label: "notification publish",
    armMessage: "Armed notification publish failure for next notification Kafka publish.",
    recoveryTopic: "loan.notifications.sent",
  },
};

const generateMemberId = (): string => {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return crypto.randomUUID();
  }
  return "00000000-0000-4000-8000-000000000000";
};

const initialFormValues = (): CreateApplicationFormValues => ({
  memberId: generateMemberId(),
  requestedAmountDollars: "25000",
  annualIncomeDollars: "120000",
  creditScore: "720",
  dtiPercent: "20.83",
});

const initialTimelineFilters = (): TimelineFilters => ({
  topic: "",
  eventType: "",
  applicationId: "",
});

const defaultReplayFromValue = (): string => {
  const date = new Date();
  date.setMinutes(date.getMinutes() - 10);
  return date.toISOString().slice(0, 16);
};

const safeJson = async (response: Response): Promise<unknown | null> => {
  try {
    return await response.json();
  } catch {
    return null;
  }
};

const parseErrorResponse = async (response: Response): Promise<ErrorResponse> => {
  const fallbackMessage = `Request failed with status ${response.status}.`;
  const body = await safeJson(response);

  if (body && typeof body === "object" && "message" in body && typeof body.message === "string") {
    return {
      ...(body as Omit<ErrorResponse, "message">),
      message: body.message,
    };
  }

  return {
    status: response.status,
    message: fallbackMessage,
  };
};

const parseReplayTimestamp = (value: string): string => {
  const parsed = new Date(value);
  if (Number.isNaN(parsed.getTime())) {
    throw new Error("Replay timestamp must be a valid datetime.");
  }
  return parsed.toISOString();
};

const toastTypeForOutcome = (outcome: string): ToastType => {
  switch (outcome) {
    case "APPROVED": return "success";
    case "DECLINED": return "error";
    case "REVIEW": return "warning";
    default: return "info";
  }
};

const parsePositiveNumber = (value: string): number | null => {
  const parsed = Number(value);
  if (!Number.isFinite(parsed) || parsed <= 0) return null;
  return parsed;
};

const calculateDtiPercent = (requestedAmountDollars: string, annualIncomeDollars: string): string | null => {
  const requestedAmount = parsePositiveNumber(requestedAmountDollars);
  const annualIncome = parsePositiveNumber(annualIncomeDollars);
  if (requestedAmount === null || annualIncome === null) return null;
  return ((requestedAmount / annualIncome) * 100).toFixed(2);
};

const isDtiAligned = (requestedAmountDollars: string, annualIncomeDollars: string, dtiPercent: string): boolean => {
  const computed = calculateDtiPercent(requestedAmountDollars, annualIncomeDollars);
  if (computed === null) return true;

  const parsedDti = Number(dtiPercent);
  if (!Number.isFinite(parsedDti)) return false;

  return Math.abs(parsedDti - Number(computed)) < 0.01;
};

function App() {
  // ── Form state ──
  const [formValues, setFormValues] = useState<CreateApplicationFormValues>(initialFormValues);
  const [isSubmitting, setIsSubmitting] = useState(false);
  const [submitError, setSubmitError] = useState<string | null>(null);
  const [applicationId, setApplicationId] = useState<string | null>(null);
  const [createResponse, setCreateResponse] = useState<CreateApplicationResponse | null>(null);

  // ── Decision + notification state ──
  const [decisionResponse, setDecisionResponse] = useState<DecisionResponse | null>(null);
  const [decisionError, setDecisionError] = useState<ErrorResponse | null>(null);
  const [notificationResponse, setNotificationResponse] = useState<NotificationResponse | null>(null);
  const [notificationState, setNotificationState] = useState<NotificationState>("idle");
  const [notificationError, setNotificationError] = useState<string | null>(null);
  const [notificationStreamState, setNotificationStreamState] = useState<NotificationStreamState>("idle");
  const [pollingState, setPollingState] = useState<PollingState>("idle");
  const [flowTimeline, setFlowTimeline] = useState<FlowTimelineEntry[]>([
    { kind: "info", message: "Ready to submit." },
  ]);

  // ── Developer panel state ──
  const [rawRequest, setRawRequest] = useState<unknown>(null);
  const [rawCreateResponse, setRawCreateResponse] = useState<unknown>(null);
  const [rawDecisionResponse, setRawDecisionResponse] = useState<unknown>(null);
  const [copyState, setCopyState] = useState<string>("");
  const [apiSpecTab, setApiSpecTab] = useState<ApiSpecTab>("origination");
  const [originationSpecState, setOriginationSpecState] = useState<ApiSpecState>("loading");
  const [underwritingSpecState, setUnderwritingSpecState] = useState<ApiSpecState>("loading");

  // ── Toast state ──
  const [toasts, setToasts] = useState<Toast[]>([]);

  // ── Event ledger state ──
  const [timelineFilters, setTimelineFilters] = useState<TimelineFilters>(initialTimelineFilters);
  const [appliedTimelineFilters, setAppliedTimelineFilters] = useState<TimelineFilters>(initialTimelineFilters);
  const [timelineEvents, setTimelineEvents] = useState<EventsPageResponse["events"]>([]);
  const [timelineNextCursor, setTimelineNextCursor] = useState<string | null>(null);
  const [timelineHasMore, setTimelineHasMore] = useState(false);
  const [timelineLoading, setTimelineLoading] = useState(false);
  const [timelineError, setTimelineError] = useState<string | null>(null);
  const [timelineStreamState, setTimelineStreamState] = useState<TimelineStreamState>("idle");
  const [timelineReplayFrom, setTimelineReplayFrom] = useState<string>(defaultReplayFromValue);
  const [timelineReplayTopics, setTimelineReplayTopics] = useState<string>("");
  const [timelineReplayLatestResult, setTimelineReplayLatestResult] = useState<string | null>(null);
  const [timelineReplayLatestError, setTimelineReplayLatestError] = useState<string | null>(null);
  const [timelineReplayingLatest, setTimelineReplayingLatest] = useState(false);
  const [timelineReplayResult, setTimelineReplayResult] = useState<string | null>(null);
  const [timelineReplayError, setTimelineReplayError] = useState<string | null>(null);
  const [timelineReplaying, setTimelineReplaying] = useState(false);

  // ── Failure mode state ──
  const [originationFailureMode, setOriginationFailureMode] = useState<FailureModeStatusResponse | null>(null);
  const [notificationFailureMode, setNotificationFailureMode] = useState<FailureModeStatusResponse | null>(null);
  const [failureTrackers, setFailureTrackers] = useState<Record<FailureModeKind, FailureLifecycleTracker | null>>({
    origination: null,
    notification: null,
  });
  const [failureModeError, setFailureModeError] = useState<string | null>(null);
  const [failureModeBusy, setFailureModeBusy] = useState(false);
  const failureAnnouncementKeysRef = useRef<Set<string>>(new Set());
  const recoveryAnnouncementKeysRef = useRef<Set<string>>(new Set());

  // ── Toast helpers ──
  const addToast = useCallback((type: ToastType, title: string, message: string) => {
    const toast: Toast = {
      id: crypto.randomUUID(),
      type,
      title,
      message,
      timestamp: Date.now(),
    };
    setToasts((prev) => [...prev, toast]);
  }, []);

  const dismissToast = useCallback((id: string) => {
    setToasts((prev) => prev.filter((t) => t.id !== id));
  }, []);

  const appendFlowTimeline = useCallback((kind: FlowTimelineEntry["kind"], message: string) => {
    setFlowTimeline((prev) => [...prev, { kind, message }]);
  }, []);

  // ── Pipeline stage derivation ──
  const pipelineStages: PipelineStage[] = useMemo(() => {
    if (!applicationId) {
      return PIPELINE_DEFINITIONS.map((s) => ({ ...s, status: "idle" as PipelineStageStatus }));
    }

    const appEvents = timelineEvents.filter((e) => e.applicationId === applicationId);
    const seenTopics = new Set(appEvents.map((e) => e.topic));

    const isComplete = (stage: (typeof PIPELINE_DEFINITIONS)[number]): boolean => {
      if (seenTopics.has(stage.outputTopic)) return true;
      if (stage.id === "origination" && createResponse) return true;
      if (stage.id === "underwriting" && decisionResponse) return true;
      if (stage.id === "notification" && notificationResponse) return true;
      return false;
    };

    const result = PIPELINE_DEFINITIONS.map((stage) => ({
      ...stage,
      status: isComplete(stage) ? ("complete" as PipelineStageStatus) : ("idle" as PipelineStageStatus),
    }));

    for (let i = 0; i < result.length; i++) {
      if (result[i].status === "idle") {
        if (i === 0 || result[i - 1].status === "complete") {
          result[i].status = "active";
        }
        break;
      }
    }

    return result;
  }, [applicationId, createResponse, decisionResponse, notificationResponse, timelineEvents]);

  const generatedCurl = useMemo(() => {
    try {
      return buildCreateApplicationCurl(buildCreateApplicationPayload(formValues));
    } catch {
      return "Fill in valid values to generate a curl command.";
    }
  }, [formValues]);

  // ── Effects ──

  // Toast auto-dismiss
  useEffect(() => {
    if (toasts.length === 0) return;
    const oldest = toasts[0];
    const elapsed = Date.now() - oldest.timestamp;
    const remaining = Math.max(100, TOAST_DISMISS_MS - elapsed);
    const timer = window.setTimeout(() => {
      setToasts((prev) => prev.filter((t) => t.id !== oldest.id));
    }, remaining);
    return () => clearTimeout(timer);
  }, [toasts]);

  // API spec availability check
  useEffect(() => {
    let cancelled = false;

    const checkSpec = async (
      url: string,
      updateState: (state: ApiSpecState) => void,
    ): Promise<void> => {
      try {
        const response = await fetch(url);
        if (!response.ok) throw new Error(`OpenAPI spec unavailable for ${url}`);
        await response.json();
        if (!cancelled) updateState("ready");
      } catch {
        if (!cancelled) updateState("error");
      }
    };

    void checkSpec("/api/origination/v3/api-docs", setOriginationSpecState);
    void checkSpec("/api/underwriting/v3/api-docs", setUnderwritingSpecState);

    return () => { cancelled = true; };
  }, []);

  // Decision polling
  useEffect(() => {
    if (!applicationId || pollingState !== "polling") return;

    let cancelled = false;
    let attempts = 0;
    let timeoutId: number | undefined;

    const pollDecision = async (): Promise<void> => {
      if (cancelled) return;
      attempts += 1;

      try {
        const response = await fetch(`/api/underwriting/decisions/${applicationId}`);

        if (response.status === 404) {
          const notReadyPayload = (await safeJson(response)) ?? { status: 404, message: "Decision not ready yet." };
          if (!cancelled) setRawDecisionResponse(notReadyPayload);

          if (attempts >= MAX_POLL_ATTEMPTS) {
            if (!cancelled) {
              setPollingState("timeout");
              setDecisionError({ message: TIMEOUT_MESSAGE });
              appendFlowTimeline("failure", TIMEOUT_MESSAGE);
              addToast("error", "Polling Timeout", TIMEOUT_MESSAGE);
            }
            return;
          }

          timeoutId = window.setTimeout(() => { void pollDecision(); }, POLL_INTERVAL_MS);
          return;
        }

        if (!response.ok) {
          const error = await parseErrorResponse(response);
          if (!cancelled) {
            setDecisionError(error);
            setRawDecisionResponse(error);
            setPollingState("error");
            appendFlowTimeline("failure", `Polling failed: ${error.message}`);
            addToast("error", "Polling Error", error.message);
          }
          return;
        }

        const payload = (await response.json()) as DecisionResponse;
        if (!cancelled) {
          setDecisionResponse(payload);
          setRawDecisionResponse(payload);
          setPollingState("decision_received");
          appendFlowTimeline("info", `Decision received: ${payload.decision}`);
          // addToast(
          //   toastTypeForOutcome(payload.decision),
          //   `Decision: ${payload.decision}`,
          //   payload.reasonCodes.length > 0 ? `Reason: ${payload.reasonCodes.join(", ")}` : "No adverse reason codes.",
          // );
        }
      } catch {
        if (!cancelled) {
          const error = { message: "Decision polling failed due to a network error." };
          setDecisionError(error);
          setRawDecisionResponse(error);
          setPollingState("error");
          appendFlowTimeline("failure", error.message);
          addToast("error", "Network Error", error.message);
        }
      }
    };

    void pollDecision();

    return () => {
      cancelled = true;
      if (timeoutId !== undefined) window.clearTimeout(timeoutId);
    };
  }, [applicationId, pollingState, addToast, appendFlowTimeline]);

  // Notification SSE + REST fallback
  useEffect(() => {
    if (!applicationId || pollingState !== "decision_received") {
      if (pollingState !== "decision_received") setNotificationStreamState("idle");
      return;
    }

    let cancelled = false;
    let stream: EventSource | null = null;

    const connectStream = (): void => {
      if (cancelled) return;
      setNotificationState("streaming");
      setNotificationStreamState("connecting");
      appendFlowTimeline("info", "Waiting for notification event...");

      stream = new EventSource(`/api/notification/notifications/stream?applicationId=${applicationId}`);

      stream.onopen = () => { if (!cancelled) setNotificationStreamState("connected"); };

      const onNotification = (event: MessageEvent<string>) => {
        try {
          const payload = JSON.parse(event.data) as NotificationResponse;
          if (!cancelled) {
            setNotificationResponse(payload);
            setNotificationState("received");
            setNotificationError(null);
            setNotificationStreamState("connected");
            appendFlowTimeline("info", `Notification received: ${payload.outcome} (${payload.status}).`);
            addToast(toastTypeForOutcome(payload.outcome), `Notification: ${payload.outcome}`, payload.userMessage);
          }
          stream?.close();
          stream = null;
        } catch {
          if (!cancelled) {
            setNotificationState("error");
            setNotificationStreamState("error");
            setNotificationError("Received malformed notification payload.");
          }
        }
      };

      stream.onmessage = onNotification;
      stream.onerror = () => {
        if (!cancelled) {
          setNotificationState("error");
          setNotificationStreamState("error");
          setNotificationError("Notification stream disconnected before delivery.");
          appendFlowTimeline("failure", "Notification stream failed.");
          addToast("error", "Stream Error", "Notification stream disconnected.");
        }
        stream?.close();
        stream = null;
      };
      stream.addEventListener("notification", onNotification as EventListener);
    };

    const loadNotification = async (): Promise<void> => {
      setNotificationState("loading");
      setNotificationError(null);
      setNotificationStreamState("idle");
      appendFlowTimeline("info", "Checking notification status...");

      try {
        const response = await fetch(`/api/notification/notifications/${applicationId}`);
        if (response.status === 404) {
          connectStream();
          return;
        }
        if (!response.ok) {
          const error = await parseErrorResponse(response);
          throw new Error(error.message);
        }

        const payload = (await response.json()) as NotificationResponse;
        if (!cancelled) {
          setNotificationResponse(payload);
          setNotificationState("received");
          setNotificationStreamState("idle");
          appendFlowTimeline("info", `Notification loaded: ${payload.outcome} (${payload.status}).`);
          addToast(toastTypeForOutcome(payload.outcome), `Notification: ${payload.outcome}`, payload.userMessage);
        }
      } catch (error) {
        if (!cancelled) {
          setNotificationState("error");
          setNotificationStreamState("error");
          setNotificationError(error instanceof Error ? error.message : "Failed to load notification.");
        }
      }
    };

    void loadNotification();

    return () => {
      cancelled = true;
      stream?.close();
    };
  }, [applicationId, pollingState, addToast, appendFlowTimeline]);

  // Event ledger: always connected (no tab guard)
  useEffect(() => {
    let cancelled = false;
    const query = buildLedgerQueryString(appliedTimelineFilters, null, LEDGER_PAGE_LIMIT);

    const loadInitial = async (): Promise<void> => {
      setTimelineLoading(true);
      setTimelineError(null);
      try {
        const response = await fetch(`/api/ledger/events${query}`);
        if (!response.ok) {
          const error = await parseErrorResponse(response);
          throw new Error(error.message);
        }
        const page = (await response.json()) as EventsPageResponse;
        if (!cancelled) {
          setTimelineEvents(mergeLedgerEvents([], page.events));
          setTimelineNextCursor(page.nextCursor);
          setTimelineHasMore(page.hasMore);
        }
      } catch (error) {
        if (!cancelled) {
          setTimelineError(error instanceof Error ? error.message : "Failed to load timeline events.");
        }
      } finally {
        if (!cancelled) setTimelineLoading(false);
      }
    };

    void loadInitial();

    setTimelineStreamState("connecting");
    const source = new EventSource(`/api/ledger/events/stream${buildLedgerQueryString(appliedTimelineFilters)}`);

    const onTimelineMessage = (event: MessageEvent<string>) => {
      try {
        const parsed = JSON.parse(event.data) as EventsPageResponse["events"][number];
        if (!cancelled) setTimelineEvents((prev) => mergeLedgerEvents(prev, [parsed]));
      } catch {
        // skip malformed stream payloads
      }
    };

    source.onopen = () => { if (!cancelled) setTimelineStreamState("connected"); };
    source.onerror = () => { if (!cancelled) setTimelineStreamState("error"); };
    source.onmessage = onTimelineMessage;
    source.addEventListener("event", onTimelineMessage as EventListener);

    return () => {
      cancelled = true;
      source.close();
    };
  }, [appliedTimelineFilters]);

  useEffect(() => {
    if (!applicationId) return;

    const hasActiveTracker = (Object.values(failureTrackers) as Array<FailureLifecycleTracker | null>)
      .some((tracker) => tracker !== null && !tracker.recoveryObserved);
    if (!hasActiveTracker) return;

    let cancelled = false;
    let pollTimerId: number | undefined;

    const processStatus = (
      mode: FailureModeKind,
      status: FailureModeStatusResponse,
      updateStatusState: (value: FailureModeStatusResponse) => void,
    ): void => {
      updateStatusState(status);
      const tracker = failureTrackers[mode];
      if (!tracker || tracker.recoveryObserved) return;

      const nextRemaining = status.remainingFailures;
      const consumedFailure = nextRemaining < tracker.lastKnownRemaining;
      if (consumedFailure && !tracker.failureObserved) {
        const dedupeKey = `${mode}:${tracker.armedAt}:failure`;
        if (!failureAnnouncementKeysRef.current.has(dedupeKey)) {
          failureAnnouncementKeysRef.current.add(dedupeKey);
          appendFlowTimeline("failure", `Simulated ${FAILURE_MODE_CONFIG[mode].label} failure consumed; retry in progress.`);
          addToast("warning", "Failure Simulated", `${FAILURE_MODE_CONFIG[mode].label} failed once; waiting for recovery.`);
        }
      }

      setFailureTrackers((prev) => {
        const current = prev[mode];
        if (!current || current.recoveryObserved) {
          return prev;
        }

        const consumedFailureForCurrent = nextRemaining < current.lastKnownRemaining;
        const nextFailureObserved = current.failureObserved || consumedFailureForCurrent;
        const nextFailureObservedAt = current.failureObservedAt ?? (
          consumedFailureForCurrent ? new Date().toISOString() : undefined
        );
        if (
          current.lastKnownRemaining === nextRemaining
          && current.failureObserved === nextFailureObserved
          && current.failureObservedAt === nextFailureObservedAt
        ) {
          return prev;
        }

        return {
          ...prev,
          [mode]: {
            ...current,
            lastKnownRemaining: nextRemaining,
            failureObserved: nextFailureObserved,
            failureObservedAt: nextFailureObservedAt,
            recoveryObserved: current.recoveryObserved,
            recoveryObservedAt: current.recoveryObservedAt,
          },
        };
      });
    };

    const pollStatus = async (): Promise<void> => {
      try {
        const [originationResponse, notificationResponse] = await Promise.all([
          fetch(FAILURE_MODE_CONFIG.origination.endpoint),
          fetch(FAILURE_MODE_CONFIG.notification.endpoint),
        ]);
        if (cancelled) return;
        if (!originationResponse.ok || !notificationResponse.ok) {
          return;
        }

        const [originationPayload, notificationPayload] = await Promise.all([
          originationResponse.json() as Promise<FailureModeStatusResponse>,
          notificationResponse.json() as Promise<FailureModeStatusResponse>,
        ]);
        if (cancelled) return;

        processStatus("origination", originationPayload, setOriginationFailureMode);
        processStatus("notification", notificationPayload, setNotificationFailureMode);
      } catch {
        // Ignore transient polling failures in UI inference mode.
      } finally {
        if (!cancelled) {
          pollTimerId = window.setTimeout(() => { void pollStatus(); }, FAILURE_MODE_POLL_MS);
        }
      }
    };

    void pollStatus();

    return () => {
      cancelled = true;
      if (pollTimerId !== undefined) window.clearTimeout(pollTimerId);
    };
  }, [applicationId, failureTrackers, addToast, appendFlowTimeline]);

  useEffect(() => {
    if (!applicationId) return;

    const recoveredModes: Array<{ mode: FailureModeKind; occurredAt: string; armedAt: string }> = [];

    (Object.keys(FAILURE_MODE_CONFIG) as FailureModeKind[]).forEach((mode) => {
      const tracker = failureTrackers[mode];
      if (!tracker || !tracker.failureObserved || tracker.recoveryObserved) return;

      const recoveredEvent = timelineEvents.find((evt) => (
        evt.applicationId === applicationId
        && evt.topic === FAILURE_MODE_CONFIG[mode].recoveryTopic
      ));
      if (!recoveredEvent) return;

      recoveredModes.push({
        mode,
        occurredAt: recoveredEvent.occurredAt,
        armedAt: tracker.armedAt,
      });
    });

    if (recoveredModes.length === 0) return;

    setFailureTrackers((prev) => {
      let changed = false;
      const next = { ...prev };

      recoveredModes.forEach(({ mode, occurredAt }) => {
        const current = prev[mode];
        if (!current || current.recoveryObserved) return;
        next[mode] = {
          ...current,
          recoveryObserved: true,
          recoveryObservedAt: occurredAt,
        };
        changed = true;
      });

      return changed ? next : prev;
    });

    recoveredModes.forEach(({ mode, armedAt }) => {
      const dedupeKey = `${mode}:${armedAt}`;
      if (recoveryAnnouncementKeysRef.current.has(dedupeKey)) return;
      recoveryAnnouncementKeysRef.current.add(dedupeKey);
      appendFlowTimeline("recovery", `Recovered: ${FAILURE_MODE_CONFIG[mode].label} succeeded after retry.`);
      addToast("success", "Recovered", `${FAILURE_MODE_CONFIG[mode].label} recovered.`);
    });
  }, [applicationId, timelineEvents, failureTrackers, appendFlowTimeline, addToast]);

  // ── Handlers ──

  const handleInputChange = (key: keyof CreateApplicationFormValues, value: string): void => {
    setFormValues((prev) => {
      const next = { ...prev, [key]: value };

      if (key === "requestedAmountDollars" || key === "annualIncomeDollars") {
        const calculatedDti = calculateDtiPercent(next.requestedAmountDollars, next.annualIncomeDollars);
        if (calculatedDti !== null) {
          next.dtiPercent = calculatedDti;
        }
      }

      return next;
    });
  };

  const handleSubmit = async (event: FormEvent<HTMLFormElement>): Promise<void> => {
    event.preventDefault();

    setSubmitError(null);
    setDecisionError(null);
    setNotificationResponse(null);
    setNotificationError(null);
    setNotificationState("idle");
    setNotificationStreamState("idle");
    setDecisionResponse(null);
    setCreateResponse(null);
    setApplicationId(null);
    setPollingState("idle");
    setRawCreateResponse(null);
    setRawDecisionResponse(null);

    if (!isDtiAligned(formValues.requestedAmountDollars, formValues.annualIncomeDollars, formValues.dtiPercent)) {
      setSubmitError("DTI (%) must match requested amount / income.");
      return;
    }

    let payload;
    try {
      payload = buildCreateApplicationPayload(formValues);
    } catch (error) {
      setSubmitError(error instanceof Error ? error.message : "Invalid form values.");
      return;
    }

    setRawRequest(payload);
    setFlowTimeline([{ kind: "info", message: "Submitting application..." }]);
    setIsSubmitting(true);

    try {
      const response = await fetch("/api/origination/applications", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      });

      if (!response.ok) {
        const error = await parseErrorResponse(response);
        setSubmitError(error.message);
        setRawCreateResponse(error);
        appendFlowTimeline("failure", `Submission failed: ${error.message}`);
        return;
      }

      const created = (await response.json()) as CreateApplicationResponse;
      setCreateResponse(created);
      setRawCreateResponse(created);
      setApplicationId(created.applicationId);
      setPollingState("polling");
      appendFlowTimeline("info", `Application accepted (${created.status}).`);
      appendFlowTimeline("info", "Polling decision...");
      const trackingFilters: TimelineFilters = {
        topic: "",
        eventType: "",
        applicationId: created.applicationId,
      };
      setTimelineFilters(trackingFilters);
      setAppliedTimelineFilters(trackingFilters);
      appendFlowTimeline("info", "Tracking new application with full event timeline (topic/event filters cleared).");
    } catch {
      setSubmitError("Application submission failed due to a network error.");
      setRawCreateResponse({ message: "Application submission failed due to a network error." });
      appendFlowTimeline("failure", "Submission failed due to a network error.");
    } finally {
      setIsSubmitting(false);
    }
  };

  const withJsonBody = (count = 1): RequestInit => ({
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ count }),
  });

  const armFailureMode = async (mode: FailureModeKind): Promise<void> => {
    setFailureModeBusy(true);
    setFailureModeError(null);
    try {
      const response = await fetch(FAILURE_MODE_CONFIG[mode].endpoint, withJsonBody(1));
      if (!response.ok) {
        const error = await parseErrorResponse(response);
        throw new Error(error.message);
      }
      const payload = (await response.json()) as FailureModeStatusResponse;
      if (mode === "origination") {
        setOriginationFailureMode(payload);
      } else {
        setNotificationFailureMode(payload);
      }
      setFailureTrackers((prev) => ({
        ...prev,
        [mode]: {
          mode,
          armedAt: new Date().toISOString(),
          lastKnownRemaining: payload.remainingFailures,
          failureObserved: false,
          recoveryObserved: false,
        },
      }));
      appendFlowTimeline("info", FAILURE_MODE_CONFIG[mode].armMessage);
    } catch (error) {
      setFailureModeError(error instanceof Error ? error.message : "Unable to set failure mode.");
    } finally {
      setFailureModeBusy(false);
    }
  };

  const handleFailNextOutboxPublish = async (): Promise<void> => {
    await armFailureMode("origination");
  };

  const handleFailNextNotificationPublish = async (): Promise<void> => {
    await armFailureMode("notification");
  };

  const handleResetFailureModes = async (): Promise<void> => {
    setFailureModeBusy(true);
    setFailureModeError(null);
    try {
      const [originationResponse, notificationResponseValue] = await Promise.all([
        fetch(FAILURE_MODE_CONFIG.origination.endpoint, { method: "DELETE" }),
        fetch(FAILURE_MODE_CONFIG.notification.endpoint, { method: "DELETE" }),
      ]);

      if (!originationResponse.ok) {
        const error = await parseErrorResponse(originationResponse);
        throw new Error(error.message);
      }
      if (!notificationResponseValue.ok) {
        const error = await parseErrorResponse(notificationResponseValue);
        throw new Error(error.message);
      }

      setOriginationFailureMode((await originationResponse.json()) as FailureModeStatusResponse);
      setNotificationFailureMode((await notificationResponseValue.json()) as FailureModeStatusResponse);
      setFailureTrackers({
        origination: null,
        notification: null,
      });
      failureAnnouncementKeysRef.current.clear();
      recoveryAnnouncementKeysRef.current.clear();
      appendFlowTimeline("info", "Reset all Kafka publish failure modes.");
    } catch (error) {
      setFailureModeError(error instanceof Error ? error.message : "Unable to reset failure modes.");
    } finally {
      setFailureModeBusy(false);
    }
  };

  const loadMoreTimelineEvents = async (): Promise<void> => {
    if (!timelineNextCursor || timelineLoading) return;

    setTimelineLoading(true);
    setTimelineError(null);
    try {
      const response = await fetch(
        `/api/ledger/events${buildLedgerQueryString(appliedTimelineFilters, timelineNextCursor, LEDGER_PAGE_LIMIT)}`,
      );
      if (!response.ok) {
        const error = await parseErrorResponse(response);
        throw new Error(error.message);
      }
      const page = (await response.json()) as EventsPageResponse;
      setTimelineEvents((prev) => mergeLedgerEvents(prev, page.events));
      setTimelineNextCursor(page.nextCursor);
      setTimelineHasMore(page.hasMore);
    } catch (error) {
      setTimelineError(error instanceof Error ? error.message : "Failed to load more events.");
    } finally {
      setTimelineLoading(false);
    }
  };

  const handleApplyTimelineFilters = (event: FormEvent<HTMLFormElement>): void => {
    event.preventDefault();
    setAppliedTimelineFilters({ ...timelineFilters });
  };

  const handleClearTimelineFilters = (): void => {
    const cleared = initialTimelineFilters();
    setTimelineFilters(cleared);
    setAppliedTimelineFilters(cleared);
  };

  const handleReplayLatest = async (): Promise<void> => {
    setTimelineReplayLatestError(null);
    setTimelineReplayLatestResult(null);
    setTimelineReplayingLatest(true);

    try {
      const response = await fetch("/api/ledger/replay/latest", {
        method: "POST",
      });

      if (!response.ok) {
        const body = await safeJson(response);
        const isLegacyEndpointMissing =
          response.status === 404
          && !!body
          && typeof body === "object"
          && "path" in body
          && body.path === "/replay/latest"
          && (!("message" in body) || typeof body.message !== "string");

        if (isLegacyEndpointMissing) {
          throw new Error(
            "Replay latest is unavailable on the running event-ledger-service. "
            + "Restart event-ledger-service so `/replay/latest` is loaded.",
          );
        }

        if (body && typeof body === "object" && "message" in body && typeof body.message === "string") {
          throw new Error(body.message);
        }
        throw new Error(`Request failed with status ${response.status}.`);
      }

      const replay = (await response.json()) as ReplayResponse;
      if (!replay.applicationId) {
        throw new Error("Replay response did not include an application ID.");
      }

      const filters: TimelineFilters = {
        topic: "",
        eventType: "",
        applicationId: replay.applicationId,
      };
      setTimelineFilters(filters);
      setAppliedTimelineFilters(filters);
      setApplicationId(replay.applicationId);

      setTimelineReplayLatestResult(
        `Replay complete for latest application ${replay.applicationId}: `
        + `${replay.replayedCount} event(s) republished from ${replay.sourceTopics.length} topic(s).`,
      );
    } catch (error) {
      setTimelineReplayLatestError(error instanceof Error ? error.message : "Replay failed.");
    } finally {
      setTimelineReplayingLatest(false);
    }
  };

  const handleReplay = async (event: FormEvent<HTMLFormElement>): Promise<void> => {
    event.preventDefault();
    setTimelineReplayError(null);
    setTimelineReplayResult(null);
    setTimelineReplaying(true);

    try {
      const fromOccurredAt = parseReplayTimestamp(timelineReplayFrom);
      const topics = timelineReplayTopics
        .split(",")
        .map((topic) => topic.trim())
        .filter(Boolean);

      const response = await fetch("/api/ledger/replay", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          fromOccurredAt,
          ...(topics.length > 0 ? { topics } : {}),
        }),
      });

      if (!response.ok) {
        const error = await parseErrorResponse(response);
        throw new Error(error.message);
      }

      const replay = (await response.json()) as ReplayResponse;
      setTimelineReplayResult(
        `Replay complete: ${replay.replayedCount} event(s) republished from ${replay.sourceTopics.length} topic(s).`,
      );
    } catch (error) {
      setTimelineReplayError(error instanceof Error ? error.message : "Replay failed.");
    } finally {
      setTimelineReplaying(false);
    }
  };

  const handleCopyCurl = async (): Promise<void> => {
    if (!navigator.clipboard) {
      setCopyState("Clipboard API is unavailable in this browser.");
      return;
    }
    try {
      await navigator.clipboard.writeText(generatedCurl);
      setCopyState("cURL copied.");
    } catch {
      setCopyState("Unable to copy cURL.");
    }
  };

  const recoveryEventKeys = useMemo(() => {
    if (!applicationId) return new Set<string>();
    const keys = new Set<string>();

    (Object.keys(FAILURE_MODE_CONFIG) as FailureModeKind[]).forEach((mode) => {
      const tracker = failureTrackers[mode];
      if (!tracker || !tracker.failureObserved) return;
      timelineEvents.forEach((evt) => {
        if (
          evt.applicationId === applicationId
          && evt.topic === FAILURE_MODE_CONFIG[mode].recoveryTopic
        ) {
          keys.add(`${evt.topic}:${evt.partition}:${evt.offset}`);
        }
      });
    });

    return keys;
  }, [applicationId, failureTrackers, timelineEvents]);

  const renderApiSection = (
    name: string,
    specState: ApiSpecState,
    specUrl: string,
    fallbackCurl: string,
  ): JSX.Element => {
    if (specState === "loading") {
      return <p className="hint">Checking {name} OpenAPI availability...</p>;
    }
    if (specState === "error") {
      return (
        <div className="fallback">
          <p>{name} OpenAPI is unavailable right now. Showing canonical request examples.</p>
          <pre>{fallbackCurl}</pre>
        </div>
      );
    }
    return (
      <div className="swagger-shell">
        <SwaggerUI url={specUrl} docExpansion="list" defaultModelsExpandDepth={0} />
      </div>
    );
  };

  // ── Render ──

  const streamStatusLabel = (state: string) => {
    switch (state) {
      case "connected": return "live";
      case "connecting": return "connecting";
      case "error": return "disconnected";
      default: return "idle";
    }
  };

  return (
    <div className="dashboard">
      {/* ── Toast container ── */}
      {toasts.length > 0 && (
        <div className="toast-container" aria-live="polite">
          {toasts.map((toast) => (
            <div key={toast.id} className={`toast toast-${toast.type}`} role="alert">
              <div className="toast-header">
                <strong className="toast-title">{toast.title}</strong>
                <button
                  type="button"
                  className="toast-close"
                  onClick={() => dismissToast(toast.id)}
                  aria-label="Dismiss"
                >
                  &times;
                </button>
              </div>
              <p className="toast-message">{toast.message}</p>
            </div>
          ))}
        </div>
      )}

      {/* ── Header ── */}
      <header className="hero">
        <p className="eyebrow">
          <span className="prompt-symbol">$</span> loan-platform/pipeline-dashboard
        </p>
        <h1>Loan Platform Pipeline Dashboard</h1>
        <p className="hero-sub">
          Event-driven microservice architecture &middot; Kafka &middot; Outbox pattern &middot; SSE observability
        </p>
      </header>

      {/* ── Pipeline Visualization ── */}
      <section className="panel pipeline-section">
        <div className="panel-heading">
          <h2>Service Pipeline</h2>
          <div className="panel-heading-right">
            <span className="panel-tag">event-driven flow</span>
            {applicationId && (
              <span className="panel-tag tag-active">tracking {applicationId.slice(0, 8)}&hellip;</span>
            )}
          </div>
        </div>
        <div className="pipeline">
          {pipelineStages.flatMap((stage, i) => {
            const elements: JSX.Element[] = [];
            if (i > 0) {
              elements.push(
                <div key={`arrow-${stage.id}`} className="pipeline-connector">
                  <span className="pipeline-topic">{PIPELINE_DEFINITIONS[i - 1].outputTopic}</span>
                  <div className="pipeline-arrow" />
                </div>,
              );
            }
            elements.push(
              <div
                key={stage.id}
                className={`pipeline-node pipeline-${stage.status}`}
                data-testid={`pipeline-${stage.id}`}
              >
                <div className="pipeline-dot" />
                <span className="pipeline-label">{stage.label}</span>
                <span className="pipeline-service">{stage.service}</span>
                {stage.id === "underwriting" && decisionResponse && (
                  <span className={`pipeline-badge badge-${decisionResponse.decision.toLowerCase()}`}>
                    {decisionResponse.decision}
                  </span>
                )}
                {stage.id === "notification" && notificationResponse && (
                  <span className={`pipeline-badge badge-${notificationResponse.outcome.toLowerCase()}`}>
                    {notificationResponse.outcome}
                  </span>
                )}
              </div>,
            );
            return elements;
          })}
        </div>
        <div className="pipeline-footer">
          <span className="pipeline-ledger-note">
            Event Ledger Service records all events across all stages
          </span>
        </div>
      </section>

      {/* ── Dashboard grid: Form + Status ── */}
      <div className="dashboard-columns">
        {/* Left: Application form */}
        <section className="panel">
          <div className="panel-heading">
            <h2>Create Application</h2>
            <span className="panel-tag">POST /applications</span>
          </div>
          <form onSubmit={handleSubmit} className="form-grid">
            <label htmlFor="memberId">Member ID</label>
            <input
              id="memberId"
              value={formValues.memberId}
              onChange={(e) => handleInputChange("memberId", e.target.value)}
            />

            <label htmlFor="requestedAmount">Requested amount (USD)</label>
            <input
              id="requestedAmount"
              value={formValues.requestedAmountDollars}
              onChange={(e) => handleInputChange("requestedAmountDollars", e.target.value)}
              inputMode="decimal"
            />

            <label htmlFor="annualIncome">Income (USD)</label>
            <input
              id="annualIncome"
              value={formValues.annualIncomeDollars}
              onChange={(e) => handleInputChange("annualIncomeDollars", e.target.value)}
              inputMode="decimal"
            />

            <label htmlFor="creditScore">Credit score</label>
            <input
              id="creditScore"
              value={formValues.creditScore}
              onChange={(e) => handleInputChange("creditScore", e.target.value)}
              inputMode="numeric"
            />

            <label htmlFor="dtiPercent">DTI (%)</label>
            <input
              id="dtiPercent"
              value={formValues.dtiPercent}
              onChange={(e) => handleInputChange("dtiPercent", e.target.value)}
              inputMode="decimal"
            />

            <button type="submit" disabled={isSubmitting} className="primary-action">
              {isSubmitting ? "Submitting..." : "Submit Application"}
            </button>
          </form>
          {submitError && <p className="error">{submitError}</p>}
        </section>

        {/* Right: Application status */}
        <section className="panel">
          <div className="panel-heading">
            <h2>Application Status</h2>
            <div className="panel-heading-right">
              {pollingState === "polling" && <span className="status-badge pulse">polling</span>}
              {pollingState === "decision_received" && <span className="status-badge status-ok">decided</span>}
              {notificationState === "received" && <span className="status-badge status-ok">notified</span>}
            </div>
          </div>

          <p className="meta-line">
            <strong>Application ID:</strong>{" "}
            <code className="mono-value">{applicationId ?? "—"}</code>
          </p>
          {createResponse && (
            <p className="meta-line">
              <strong>Status:</strong> {createResponse.status}
            </p>
          )}

          {pollingState === "timeout" && <p className="error">{TIMEOUT_MESSAGE}</p>}
          {decisionError && pollingState === "error" && <p className="error">{decisionError.message}</p>}

          {decisionResponse && (
            <div className="decision-card">
              <p className="decision-line">
                <strong>Decision:</strong> {decisionResponse.decision}
              </p>
              <p className="decision-line">
                <strong>Reason codes:</strong> {decisionResponse.reasonCodes.join(", ") || "None"}
              </p>
            </div>
          )}

          <p className="meta-line">
            <strong>Notification:</strong> {notificationState}
            {notificationStreamState !== "idle" ? ` (${notificationStreamState})` : ""}
          </p>
          {notificationError && <p className="error">{notificationError}</p>}

          <h3>Flow Timeline</h3>
          <ol className="flow-steps">
            {flowTimeline.map((entry, index) => (
              <li key={`${index}-${entry.message}`} className={`flow-step flow-step-${entry.kind}`}>{entry.message}</li>
            ))}
          </ol>
        </section>
      </div>

      {/* ── Failure Mode Controls ── */}
      <section className="panel">
        <div className="panel-heading">
          <h2>Failure Mode Controls</h2>
          <span className="panel-tag">test hooks</span>
        </div>
        <div className="failure-controls">
          <button type="button" className="filter-btn" disabled={failureModeBusy} onClick={() => void handleFailNextOutboxPublish()}>
            Fail next outbox publish
          </button>
          <button type="button" className="filter-btn" disabled={failureModeBusy} onClick={() => void handleFailNextNotificationPublish()}>
            Fail next notification publish
          </button>
          <button type="button" className="filter-btn" disabled={failureModeBusy} onClick={() => void handleResetFailureModes()}>
            Reset failure modes
          </button>
        </div>
        {failureModeError && <p className="error">{failureModeError}</p>}
        <p className="meta-line">
          <strong>Origination:</strong>{" "}
          {originationFailureMode ? `${originationFailureMode.remainingFailures} pending simulated failure(s)` : "Not armed"}
        </p>
        <p className="meta-line">
          <strong>Notification:</strong>{" "}
          {notificationFailureMode ? `${notificationFailureMode.remainingFailures} pending simulated failure(s)` : "Not armed"}
        </p>
      </section>

      {/* ── Event Ledger Stream ── */}
      <section className="panel event-stream-section">
        <div className="panel-heading">
          <h2>Event Ledger</h2>
          <div className="panel-heading-right">
            <span className="panel-tag">SSE + REST</span>
            <span className={`stream-dot stream-${timelineStreamState}`} title={`Stream: ${streamStatusLabel(timelineStreamState)}`} />
            <span className="stream-label">{streamStatusLabel(timelineStreamState)}</span>
          </div>
        </div>

        {/* Inline filter bar */}
        <form className="filter-bar" onSubmit={handleApplyTimelineFilters}>
          <input
            placeholder="Topic"
            value={timelineFilters.topic}
            onChange={(e) => setTimelineFilters((prev) => ({ ...prev, topic: e.target.value }))}
            className="filter-input"
          />
          <input
            placeholder="Event type"
            value={timelineFilters.eventType}
            onChange={(e) => setTimelineFilters((prev) => ({ ...prev, eventType: e.target.value }))}
            className="filter-input"
          />
          <input
            placeholder="Application ID"
            value={timelineFilters.applicationId}
            onChange={(e) => setTimelineFilters((prev) => ({ ...prev, applicationId: e.target.value }))}
            className="filter-input filter-input-wide"
          />
          <button type="submit" className="filter-btn">Apply</button>
          <button type="button" className="filter-btn" onClick={handleClearTimelineFilters}>Clear</button>
        </form>

        {timelineError && <p className="error">{timelineError}</p>}
        {timelineLoading && timelineEvents.length === 0 && <p className="hint">Loading ledger events...</p>}

        {timelineEvents.length === 0 && !timelineLoading ? (
          <p className="hint">No events found for current filters.</p>
        ) : (
          <ol className="ledger-events">
            {timelineEvents.map((evt) => (
              <li
                className="ledger-event"
                data-testid="ledger-event-row"
                key={`${evt.topic}-${evt.partition}-${evt.offset}`}
              >
                <div className="event-header">
                  <strong className="event-type">{evt.eventType}</strong>
                  <div className="event-meta-group">
                    {recoveryEventKeys.has(`${evt.topic}:${evt.partition}:${evt.offset}`) && (
                      <span className="event-chip event-chip-recovery">recovery</span>
                    )}
                    <span className="event-meta">{evt.topic} p{evt.partition}/o{evt.offset}</span>
                  </div>
                </div>
                <div className="event-details">
                  <span className="event-time">{evt.occurredAt}</span>
                  <span className="event-app-id">app: {evt.applicationId ?? "n/a"}</span>
                </div>
                <pre className="event-payload">{formatPrettyJson(evt.payload)}</pre>
              </li>
            ))}
          </ol>
        )}

        {timelineHasMore && (
          <button type="button" className="filter-btn" disabled={timelineLoading} onClick={loadMoreTimelineEvents}>
            {timelineLoading ? "Loading..." : "Load More"}
          </button>
        )}

        <div className="replay-quick">
          <button
            type="button"
            className="primary-action"
            disabled={timelineReplayingLatest}
            onClick={() => void handleReplayLatest()}
          >
            {timelineReplayingLatest ? "Replaying Latest..." : "Replay Latest Application"}
          </button>
          {timelineReplayLatestResult && <p className="hint">{timelineReplayLatestResult}</p>}
          {timelineReplayLatestError && <p className="error">{timelineReplayLatestError}</p>}
        </div>

        {/* Replay controls */}
        <details className="replay-details">
          <summary>Advanced Replay</summary>
          <form className="replay-form" onSubmit={handleReplay}>
            <label htmlFor="replayFrom">From timestamp</label>
            <input
              id="replayFrom"
              type="datetime-local"
              value={timelineReplayFrom}
              onChange={(e) => setTimelineReplayFrom(e.target.value)}
            />
            <label htmlFor="replayTopics">Topics (comma-separated)</label>
            <input
              id="replayTopics"
              placeholder="loan.decisions.made,loan.notifications.sent"
              value={timelineReplayTopics}
              onChange={(e) => setTimelineReplayTopics(e.target.value)}
            />
            <button type="submit" className="primary-action" disabled={timelineReplaying}>
              {timelineReplaying ? "Replaying..." : "Replay"}
            </button>
          </form>
          {timelineReplayResult && <p className="hint">{timelineReplayResult}</p>}
          {timelineReplayError && <p className="error">{timelineReplayError}</p>}
        </details>
      </section>

      {/* ── Developer Tools ── */}
      <section className="panel dev-tools-section">
        <details className="developer-details">
          <summary>Developer Tools &mdash; raw JSON, cURL, API docs</summary>

          <div className="dev-block">
            <h3>Request / Response Inspector</h3>
            <div className="developer-grid">
              <div>
                <h4>Generated cURL</h4>
                <button type="button" onClick={handleCopyCurl} className="filter-btn">Copy cURL</button>
                {copyState && <p className="hint">{copyState}</p>}
                <pre>{generatedCurl}</pre>
              </div>
              <div>
                <h4>Raw Create Request</h4>
                <pre>{formatPrettyJson(rawRequest)}</pre>
              </div>
              <div>
                <h4>Raw Create Response</h4>
                <pre>{formatPrettyJson(rawCreateResponse)}</pre>
              </div>
              <div>
                <h4>Raw Decision Response</h4>
                <pre>{formatPrettyJson(rawDecisionResponse)}</pre>
              </div>
              <div>
                <h4>Raw Notification Response</h4>
                <pre>{formatPrettyJson(notificationResponse)}</pre>
              </div>
            </div>
          </div>

          <div className="dev-block">
            <h3>API Documentation</h3>
            <div className="tabs">
              <button
                type="button"
                className={apiSpecTab === "origination" ? "tab active" : "tab"}
                onClick={() => setApiSpecTab("origination")}
              >
                Origination API
              </button>
              <button
                type="button"
                className={apiSpecTab === "underwriting" ? "tab active" : "tab"}
                onClick={() => setApiSpecTab("underwriting")}
              >
                Underwriting API
              </button>
            </div>
            {apiSpecTab === "origination"
              ? renderApiSection(
                  "Origination",
                  originationSpecState,
                  "/api/origination/v3/api-docs",
                  [
                    "curl -X POST http://localhost:8080/applications \\",
                    '  -H "Content-Type: application/json" \\',
                    "  -d '{\"memberId\":\"<uuid>\",\"requestedAmountCents\":2500000,\"annualIncomeCents\":12000000,\"creditScore\":720,\"dtiBps\":2083}'",
                  ].join("\n"),
                )
              : renderApiSection(
                  "Underwriting",
                  underwritingSpecState,
                  "/api/underwriting/v3/api-docs",
                  "curl http://localhost:8081/decisions/<applicationId>",
                )}
          </div>
        </details>
      </section>
    </div>
  );
}

export default App;
