import type {
  CreateApplicationFormValues,
  CreateApplicationRequestPayload,
  EventLedgerItem,
  TimelineFilters,
} from "./types";

const USD_TO_CENTS = 100;
const PERCENT_TO_BPS = 100;
const UUID_REGEX =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

const parseFiniteNumber = (value: string, fieldName: string): number => {
  const trimmed = value.trim();
  const parsed = Number(trimmed);
  if (!Number.isFinite(parsed)) {
    throw new Error(`${fieldName} must be a valid number.`);
  }
  return parsed;
};

const parseInteger = (value: string, fieldName: string): number => {
  const parsed = parseFiniteNumber(value, fieldName);
  if (!Number.isInteger(parsed)) {
    throw new Error(`${fieldName} must be a whole number.`);
  }
  return parsed;
};

export const dollarsToCents = (dollars: string, fieldName: string): number => {
  const parsed = parseFiniteNumber(dollars, fieldName);
  if (parsed <= 0) {
    throw new Error(`${fieldName} must be greater than 0.`);
  }
  return Math.round(parsed * USD_TO_CENTS);
};

export const percentToBps = (percent: string): number => {
  const parsed = parseFiniteNumber(percent, "DTI");
  if (parsed < 0 || parsed > 100) {
    throw new Error("DTI must be between 0 and 100.");
  }
  return Math.round(parsed * PERCENT_TO_BPS);
};

const validateMemberId = (memberId: string): string => {
  const trimmed = memberId.trim();
  if (!trimmed) {
    throw new Error("Member ID is required.");
  }
  if (!UUID_REGEX.test(trimmed)) {
    throw new Error("Member ID must be a valid UUID.");
  }
  return trimmed;
};

export const buildCreateApplicationPayload = (
  values: CreateApplicationFormValues,
): CreateApplicationRequestPayload => {
  const creditScore = parseInteger(values.creditScore, "Credit score");
  if (creditScore < 300 || creditScore > 850) {
    throw new Error("Credit score must be between 300 and 850.");
  }

  return {
    memberId: validateMemberId(values.memberId),
    requestedAmountCents: dollarsToCents(values.requestedAmountDollars, "Requested amount"),
    annualIncomeCents: dollarsToCents(values.annualIncomeDollars, "Income"),
    creditScore,
    dtiBps: percentToBps(values.dtiPercent),
  };
};

export const buildCreateApplicationCurl = (payload: CreateApplicationRequestPayload): string =>
  [
    "curl -X POST http://localhost:8080/applications \\",
    '  -H "Content-Type: application/json" \\',
    `  -d '${JSON.stringify(payload, null, 2)}'`,
  ].join("\n");

export const formatPrettyJson = (value: unknown): string =>
  value === null || value === undefined ? "No data yet." : JSON.stringify(value, null, 2);

const eventIdentity = (event: EventLedgerItem): string => `${event.topic}:${event.partition}:${event.offset}`;

export const compareLedgerOrder = (left: EventLedgerItem, right: EventLedgerItem): number => {
  const occurredCompare = left.occurredAt.localeCompare(right.occurredAt);
  if (occurredCompare !== 0) {
    return occurredCompare;
  }

  const topicCompare = left.topic.localeCompare(right.topic);
  if (topicCompare !== 0) {
    return topicCompare;
  }

  const partitionCompare = left.partition - right.partition;
  if (partitionCompare !== 0) {
    return partitionCompare;
  }

  return left.offset - right.offset;
};

export const mergeLedgerEvents = (
  current: EventLedgerItem[],
  incoming: EventLedgerItem[],
): EventLedgerItem[] => {
  const mergedByIdentity = new Map<string, EventLedgerItem>();
  [...current, ...incoming].forEach((event) => {
    mergedByIdentity.set(eventIdentity(event), event);
  });

  return [...mergedByIdentity.values()].sort(compareLedgerOrder);
};

export const buildLedgerQueryString = (
  filters: TimelineFilters,
  afterCursor?: string | null,
  limit?: number,
): string => {
  const params = new URLSearchParams();
  if (afterCursor) {
    params.set("afterCursor", afterCursor);
  }
  if (limit) {
    params.set("limit", String(limit));
  }
  if (filters.topic.trim()) {
    params.set("topic", filters.topic.trim());
  }
  if (filters.eventType.trim()) {
    params.set("eventType", filters.eventType.trim());
  }
  if (filters.applicationId.trim()) {
    params.set("applicationId", filters.applicationId.trim());
  }

  const value = params.toString();
  return value ? `?${value}` : "";
};
