import { act, render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import App from "./App";

vi.mock("swagger-ui-react", () => ({
  default: () => <div data-testid="swagger-ui-mock">Swagger UI Mock</div>,
}));

vi.mock("./config", () => ({
  POLL_INTERVAL_MS: 50,
  POLL_TIMEOUT_MS: 1000,
}));

const APPLICATION_ID = "b3f2a2a4-3f9d-4e7e-8c3b-0b0f7b7a2a77";

const emptyLedgerPage = { events: [], nextCursor: null, hasMore: false };

const createMockResponse = (status: number, body: unknown): Response =>
  ({
    ok: status >= 200 && status < 300,
    status,
    json: vi.fn().mockResolvedValue(body),
  }) as unknown as Response;

const approvedNotification = {
  id: "70408927-4832-4c6f-a690-016a4f8cb83e",
  applicationId: APPLICATION_ID,
  memberId: "f6c12bc2-414f-490c-93d4-f75758896f6b",
  channel: "EMAIL",
  template: "LOAN_APPROVED",
  status: "SENT",
  outcome: "APPROVED",
  userMessage: "Your loan application was approved.",
  createdAt: "2026-02-19T00:00:02Z",
};

type Listener = (event: MessageEvent<string>) => void;
let syntheticId = 0;

class FakeEventSource {
  static instances: FakeEventSource[] = [];

  public url: string;
  public onopen: ((event: Event) => void) | null = null;
  public onmessage: ((event: MessageEvent<string>) => void) | null = null;
  public onerror: ((event: Event) => void) | null = null;
  private listeners: Record<string, Listener[]> = {};

  constructor(url: string) {
    this.url = url;
    FakeEventSource.instances.push(this);
  }

  addEventListener(type: string, callback: EventListener): void {
    const handler = callback as unknown as Listener;
    this.listeners[type] = [...(this.listeners[type] ?? []), handler];
  }

  removeEventListener(type: string, callback: EventListener): void {
    const handler = callback as unknown as Listener;
    this.listeners[type] = (this.listeners[type] ?? []).filter((item) => item !== handler);
  }

  close(): void {
    // no-op
  }

  emit(type: string, payload: unknown): void {
    const event = new MessageEvent(type, { data: JSON.stringify(payload) });
    if (type === "message") {
      this.onmessage?.(event);
    }
    (this.listeners[type] ?? []).forEach((handler) => handler(event));
  }
}

const buildLedgerEvent = (overrides?: Partial<Record<string, unknown>>) => ({
  id: `id-${syntheticId += 1}`,
  topic: "loan.decisions.made",
  partition: 0,
  offset: 1,
  recordKey: APPLICATION_ID,
  eventType: "LoanDecisionMade",
  eventId: `event-${syntheticId += 1}`,
  applicationId: APPLICATION_ID,
  occurredAt: "2026-02-19T00:00:02Z",
  payload: { decision: "APPROVED" },
  ingestedAt: "2026-02-19T00:00:03Z",
  ...overrides,
});

beforeEach(() => {
  syntheticId = 0;
  FakeEventSource.instances = [];
  vi.stubGlobal("EventSource", FakeEventSource as unknown as typeof EventSource);
});

afterEach(() => {
  vi.restoreAllMocks();
  vi.useRealTimers();
});

describe("Demo UI", () => {
  it("blocks submit with invalid member id before network request", async () => {
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.includes("/v3/api-docs")) {
        return createMockResponse(500, { message: "spec unavailable" });
      }
      if (url.startsWith("/api/ledger/events")) {
        return createMockResponse(200, {
          events: [buildLedgerEvent({
            topic: "loan.applications.submitted",
            eventType: "LoanApplicationSubmitted",
            occurredAt: "2099-01-01T00:00:10Z",
          })],
          nextCursor: null,
          hasMore: false,
        });
      }
      throw new Error(`Unexpected fetch URL: ${url}`);
    });

    vi.stubGlobal("fetch", fetchMock);
    const user = userEvent.setup();

    render(<App />);
    await user.clear(screen.getByLabelText("Member ID"));
    await user.type(screen.getByLabelText("Member ID"), "member-123");
    await user.click(screen.getByRole("button", { name: "Submit Application" }));

    await waitFor(() => {
      expect(screen.getByText("Member ID must be a valid UUID.")).toBeInTheDocument();
    });

    const submitCalls = fetchMock.mock.calls.filter(
      ([input]) => String(input) === "/api/origination/applications",
    );
    expect(submitCalls).toHaveLength(0);
  });

  it("starts polling after submit, stops on first 200, and renders decision reason codes", async () => {
    let decisionCalls = 0;
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.includes("/v3/api-docs")) {
        return createMockResponse(500, { message: "spec unavailable" });
      }
      if (url.startsWith("/api/ledger/events")) {
        return createMockResponse(200, {
          events: [buildLedgerEvent({
            topic: "loan.applications.submitted",
            eventType: "LoanApplicationSubmitted",
            occurredAt: "2099-01-01T00:00:11Z",
          })],
          nextCursor: null,
          hasMore: false,
        });
      }
      if (url === "/api/origination/applications") {
        return createMockResponse(201, {
          applicationId: APPLICATION_ID,
          status: "SUBMITTED",
        });
      }
      if (url.includes(`/api/underwriting/decisions/${APPLICATION_ID}`)) {
        decisionCalls += 1;
        if (decisionCalls === 1) {
          return createMockResponse(404, { message: "Decision not found" });
        }
        return createMockResponse(200, {
          applicationId: APPLICATION_ID,
          decision: "APPROVED",
          reasonCodes: ["CREDIT_OK", "DTI_OK"],
          createdAt: "2026-02-18T00:00:00Z",
        });
      }
      if (url.includes(`/api/notification/notifications/${APPLICATION_ID}`)) {
        return createMockResponse(200, approvedNotification);
      }
      throw new Error(`Unexpected fetch URL: ${url}`);
    });

    vi.stubGlobal("fetch", fetchMock);
    const user = userEvent.setup();

    render(<App />);
    await user.click(screen.getByRole("button", { name: "Submit Application" }));

    await waitFor(() => {
      expect(screen.getByText("Polling decision...")).toBeInTheDocument();
    });

    await waitFor(
      () => {
        expect(screen.getAllByText(/Decision:/).length).toBeGreaterThan(0);
        expect(screen.getAllByText("APPROVED").length).toBeGreaterThan(0);
        expect(screen.getAllByText(/CREDIT_OK, DTI_OK/).length).toBeGreaterThan(0);
      },
      { timeout: 3000 },
    );

    expect(decisionCalls).toBe(2);
  });

  it("clears stale timeline topic/event filters on submit and tracks full events for the new application", async () => {
    const newApplicationId = "11111111-2222-4333-8444-555555555555";
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.includes("/v3/api-docs")) {
        return createMockResponse(500, { message: "spec unavailable" });
      }
      if (url.startsWith("/api/ledger/events")) {
        if (url.includes("topic=loan.decisions.made")) {
          return createMockResponse(200, {
            events: [buildLedgerEvent({ topic: "loan.decisions.made", offset: 4 })],
            nextCursor: null,
            hasMore: false,
          });
        }
        if (url.includes(`applicationId=${newApplicationId}`)) {
          return createMockResponse(200, {
            events: [
              buildLedgerEvent({
                applicationId: newApplicationId,
                topic: "loan.applications.submitted",
                eventType: "LoanApplicationSubmitted",
                offset: 11,
                occurredAt: "2026-02-19T00:00:10Z",
              }),
              buildLedgerEvent({
                applicationId: newApplicationId,
                topic: "loan.fraud.completed",
                eventType: "LoanFraudCompleted",
                offset: 12,
                occurredAt: "2026-02-19T00:00:11Z",
              }),
              buildLedgerEvent({
                applicationId: newApplicationId,
                topic: "loan.applications.ready",
                eventType: "LoanApplicationReady",
                offset: 13,
                occurredAt: "2026-02-19T00:00:12Z",
              }),
            ],
            nextCursor: null,
            hasMore: false,
          });
        }
        return createMockResponse(200, emptyLedgerPage);
      }
      if (url === "/api/origination/applications") {
        return createMockResponse(201, {
          applicationId: newApplicationId,
          status: "SUBMITTED",
        });
      }
      if (url.includes(`/api/underwriting/decisions/${newApplicationId}`)) {
        return createMockResponse(200, {
          applicationId: newApplicationId,
          decision: "APPROVED",
          reasonCodes: ["CREDIT_OK"],
          createdAt: "2026-02-18T00:00:00Z",
        });
      }
      if (url.includes(`/api/notification/notifications/${newApplicationId}`)) {
        return createMockResponse(200, {
          ...approvedNotification,
          applicationId: newApplicationId,
        });
      }
      throw new Error(`Unexpected fetch URL: ${url}`);
    });

    vi.stubGlobal("fetch", fetchMock);
    const user = userEvent.setup();

    render(<App />);

    await user.type(screen.getByPlaceholderText("Topic"), "loan.decisions.made");
    await user.click(screen.getByRole("button", { name: "Apply" }));

    await waitFor(() => {
      expect(fetchMock).toHaveBeenCalledWith(
        expect.stringContaining("/api/ledger/events?limit=200&topic=loan.decisions.made"),
      );
    });

    await user.click(screen.getByRole("button", { name: "Submit Application" }));

    await waitFor(() => {
      expect(screen.getByText("Tracking new application with full event timeline (topic/event filters cleared).")).toBeInTheDocument();
    });

    expect((screen.getByPlaceholderText("Topic") as HTMLInputElement).value).toBe("");
    expect((screen.getByPlaceholderText("Event type") as HTMLInputElement).value).toBe("");
    expect((screen.getByPlaceholderText("Application ID") as HTMLInputElement).value).toBe(newApplicationId);

    let appScopedLedgerCall: string | undefined;
    await waitFor(() => {
      appScopedLedgerCall = fetchMock.mock.calls
        .map(([calledUrl]) => String(calledUrl))
        .find((calledUrl) => calledUrl.startsWith("/api/ledger/events?") && calledUrl.includes(`applicationId=${newApplicationId}`));
      expect(appScopedLedgerCall).toBeDefined();
    });

    expect(appScopedLedgerCall).not.toContain("topic=");
    expect(appScopedLedgerCall).not.toContain("eventType=");

    await waitFor(() => {
      expect(screen.getByTestId("pipeline-origination").className).toContain("pipeline-complete");
      expect(screen.getByTestId("pipeline-fraud").className).toContain("pipeline-complete");
      expect(screen.getByTestId("pipeline-joiner").className).toContain("pipeline-complete");
      expect(screen.getByTestId("pipeline-underwriting").className).toContain("pipeline-complete");
      expect(screen.getByTestId("pipeline-notification").className).toContain("pipeline-complete");
    });
  });

  it("keeps polling on 404 and shows timeout after 90 seconds", async () => {
    let decisionCalls = 0;
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.includes("/v3/api-docs")) {
        return createMockResponse(500, { message: "spec unavailable" });
      }
      if (url.startsWith("/api/ledger/events")) {
        return createMockResponse(200, emptyLedgerPage);
      }
      if (url === "/api/origination/applications") {
        return createMockResponse(201, {
          applicationId: APPLICATION_ID,
          status: "SUBMITTED",
        });
      }
      if (url.includes(`/api/underwriting/decisions/${APPLICATION_ID}`)) {
        decisionCalls += 1;
        return createMockResponse(404, { message: "Decision not found" });
      }
      throw new Error(`Unexpected fetch URL: ${url}`);
    });

    vi.stubGlobal("fetch", fetchMock);
    const user = userEvent.setup();

    render(<App />);
    await user.click(screen.getByRole("button", { name: "Submit Application" }));

    await waitFor(
      () => {
        expect(screen.getAllByText(/Polling timed out after/).length).toBeGreaterThan(0);
      },
      { timeout: 3000 },
    );

    expect(decisionCalls).toBeGreaterThan(5);
  });

  it("shows raw JSON payloads and generated curl command in developer panel", async () => {
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.includes("/v3/api-docs")) {
        return createMockResponse(500, { message: "spec unavailable" });
      }
      if (url.startsWith("/api/ledger/events")) {
        return createMockResponse(200, emptyLedgerPage);
      }
      if (url === "/api/origination/applications") {
        return createMockResponse(201, {
          applicationId: APPLICATION_ID,
          status: "SUBMITTED",
        });
      }
      if (url.includes(`/api/underwriting/decisions/${APPLICATION_ID}`)) {
        return createMockResponse(200, {
          applicationId: APPLICATION_ID,
          decision: "REVIEW",
          reasonCodes: ["CREDIT_LOW"],
          createdAt: "2026-02-18T00:00:00Z",
        });
      }
      if (url.includes(`/api/notification/notifications/${APPLICATION_ID}`)) {
        return createMockResponse(200, {
          ...approvedNotification,
          outcome: "REVIEW",
          status: "FAILED",
          template: "LOAN_REVIEW",
          userMessage: "Your loan application requires manual review.",
        });
      }
      throw new Error(`Unexpected fetch URL: ${url}`);
    });

    vi.stubGlobal("fetch", fetchMock);
    const user = userEvent.setup();

    render(<App />);
    await user.click(screen.getByRole("button", { name: "Submit Application" }));

    await waitFor(() => {
      expect(screen.getAllByText(/Decision:/).length).toBeGreaterThan(0);
    });

    await user.click(screen.getByText(/Developer Tools/));

    expect(
      screen.getAllByText(/curl -X POST http:\/\/localhost:8080\/applications/).length,
    ).toBeGreaterThan(0);
    expect(screen.getAllByText(/"requestedAmountCents": 2500000/).length).toBeGreaterThan(0);
    expect(screen.getByText(/"decision": "REVIEW"/)).toBeInTheDocument();
    expect(screen.getByText(/"outcome": "REVIEW"/)).toBeInTheDocument();
  });

  it("shows notification from SSE when notification API initially returns 404", async () => {
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.includes("/v3/api-docs")) {
        return createMockResponse(500, { message: "spec unavailable" });
      }
      if (url.startsWith("/api/ledger/events")) {
        return createMockResponse(200, emptyLedgerPage);
      }
      if (url === "/api/origination/applications") {
        return createMockResponse(201, {
          applicationId: APPLICATION_ID,
          status: "SUBMITTED",
        });
      }
      if (url.includes(`/api/underwriting/decisions/${APPLICATION_ID}`)) {
        return createMockResponse(200, {
          applicationId: APPLICATION_ID,
          decision: "DECLINED",
          reasonCodes: ["FRAUD_FAIL"],
          createdAt: "2026-02-18T00:00:00Z",
        });
      }
      if (url.includes(`/api/notification/notifications/${APPLICATION_ID}`)) {
        return createMockResponse(404, { message: "Notification not found" });
      }
      throw new Error(`Unexpected fetch URL: ${url}`);
    });

    vi.stubGlobal("fetch", fetchMock);
    const user = userEvent.setup();

    render(<App />);
    await user.click(screen.getByRole("button", { name: "Submit Application" }));

    await waitFor(() => {
      expect(screen.getAllByText(/Decision:/).length).toBeGreaterThan(0);
    });

    const notificationStream = await waitFor(() => {
      const stream = FakeEventSource.instances.find((instance) =>
        instance.url.includes("/api/notification/notifications/stream"),
      );
      expect(stream).toBeDefined();
      return stream!;
    });

    await act(async () => {
      notificationStream.emit("notification", {
        ...approvedNotification,
        outcome: "DECLINED",
        template: "LOAN_DECLINED",
        userMessage: "Your loan application was declined.",
      });
    });

    await waitFor(() => {
      expect(screen.getByText("Your loan application was declined.")).toBeInTheDocument();
    });
  });

  it("loads notification directly without opening notification stream", async () => {
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.includes("/v3/api-docs")) {
        return createMockResponse(500, { message: "spec unavailable" });
      }
      if (url.startsWith("/api/ledger/events")) {
        return createMockResponse(200, emptyLedgerPage);
      }
      if (url === "/api/origination/applications") {
        return createMockResponse(201, {
          applicationId: APPLICATION_ID,
          status: "SUBMITTED",
        });
      }
      if (url.includes(`/api/underwriting/decisions/${APPLICATION_ID}`)) {
        return createMockResponse(200, {
          applicationId: APPLICATION_ID,
          decision: "APPROVED",
          reasonCodes: ["CREDIT_OK"],
          createdAt: "2026-02-18T00:00:00Z",
        });
      }
      if (url.includes(`/api/notification/notifications/${APPLICATION_ID}`)) {
        return createMockResponse(200, approvedNotification);
      }
      throw new Error(`Unexpected fetch URL: ${url}`);
    });

    vi.stubGlobal("fetch", fetchMock);
    const user = userEvent.setup();

    render(<App />);
    await user.click(screen.getByRole("button", { name: "Submit Application" }));

    await waitFor(() => {
      expect(screen.getByText("Your loan application was approved.")).toBeInTheDocument();
    });

    const notificationStreams = FakeEventSource.instances.filter((instance) =>
      instance.url.includes("/api/notification/notifications/stream"),
    );
    expect(notificationStreams).toHaveLength(0);
  });

  it("shows notification stream error when SSE disconnects", async () => {
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.includes("/v3/api-docs")) {
        return createMockResponse(500, { message: "spec unavailable" });
      }
      if (url.startsWith("/api/ledger/events")) {
        return createMockResponse(200, emptyLedgerPage);
      }
      if (url === "/api/origination/applications") {
        return createMockResponse(201, {
          applicationId: APPLICATION_ID,
          status: "SUBMITTED",
        });
      }
      if (url.includes(`/api/underwriting/decisions/${APPLICATION_ID}`)) {
        return createMockResponse(200, {
          applicationId: APPLICATION_ID,
          decision: "APPROVED",
          reasonCodes: ["CREDIT_OK"],
          createdAt: "2026-02-18T00:00:00Z",
        });
      }
      if (url.includes(`/api/notification/notifications/${APPLICATION_ID}`)) {
        return createMockResponse(404, { message: "Notification not found" });
      }
      throw new Error(`Unexpected fetch URL: ${url}`);
    });

    vi.stubGlobal("fetch", fetchMock);
    const user = userEvent.setup();

    render(<App />);
    await user.click(screen.getByRole("button", { name: "Submit Application" }));

    const notificationStream = await waitFor(() => {
      const stream = FakeEventSource.instances.find((instance) =>
        instance.url.includes("/api/notification/notifications/stream"),
      );
      expect(stream).toBeDefined();
      return stream!;
    });

    await act(async () => {
      notificationStream.onerror?.(new Event("error"));
    });

    await waitFor(() => {
      expect(screen.getByText("Notification stream disconnected before delivery.")).toBeInTheDocument();
    });
  });

  it("arms and resets failure mode controls", async () => {
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url.includes("/v3/api-docs")) {
        return createMockResponse(500, { message: "spec unavailable" });
      }
      if (url.startsWith("/api/ledger/events")) {
        return createMockResponse(200, emptyLedgerPage);
      }
      if (url === "/api/origination/internal/test/failure-modes/kafka-publish" && init?.method === "POST") {
        return createMockResponse(200, { enabled: true, remainingFailures: 1 });
      }
      if (url === "/api/notification/internal/test/failure-modes/kafka-publish" && init?.method === "POST") {
        return createMockResponse(200, { enabled: true, remainingFailures: 1 });
      }
      if (url === "/api/origination/internal/test/failure-modes/kafka-publish" && init?.method === "DELETE") {
        return createMockResponse(200, { enabled: true, remainingFailures: 0 });
      }
      if (url === "/api/notification/internal/test/failure-modes/kafka-publish" && init?.method === "DELETE") {
        return createMockResponse(200, { enabled: true, remainingFailures: 0 });
      }
      throw new Error(`Unexpected fetch URL: ${url} method=${init?.method}`);
    });

    vi.stubGlobal("fetch", fetchMock);
    const user = userEvent.setup();

    render(<App />);

    await user.click(screen.getByRole("button", { name: "Fail next outbox publish" }));
    await user.click(screen.getByRole("button", { name: "Fail next notification publish" }));

    await waitFor(() => {
      expect(screen.getAllByText(/1 pending simulated failure\(s\)/).length).toBe(2);
    });

    await user.click(screen.getByRole("button", { name: "Reset failure modes" }));

    await waitFor(() => {
      expect(screen.getAllByText(/0 pending simulated failure\(s\)/).length).toBe(2);
    });
  });

  it("shows origination failure consumed in timeline", async () => {
    let originationStatusCalls = 0;
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url.includes("/v3/api-docs")) {
        return createMockResponse(500, { message: "spec unavailable" });
      }
      if (url.startsWith("/api/ledger/events")) {
        return createMockResponse(200, emptyLedgerPage);
      }
      if (url === "/api/origination/applications") {
        return createMockResponse(201, {
          applicationId: APPLICATION_ID,
          status: "SUBMITTED",
        });
      }
      if (url.includes(`/api/underwriting/decisions/${APPLICATION_ID}`)) {
        return createMockResponse(200, {
          applicationId: APPLICATION_ID,
          decision: "APPROVED",
          reasonCodes: ["CREDIT_OK"],
          createdAt: "2026-02-18T00:00:00Z",
        });
      }
      if (url.includes(`/api/notification/notifications/${APPLICATION_ID}`)) {
        return createMockResponse(200, approvedNotification);
      }
      if (url === "/api/origination/internal/test/failure-modes/kafka-publish" && init?.method === "POST") {
        return createMockResponse(200, { enabled: true, remainingFailures: 1 });
      }
      if (url === "/api/origination/internal/test/failure-modes/kafka-publish" && (init?.method ?? "GET") === "GET") {
        originationStatusCalls += 1;
        return createMockResponse(200, { enabled: true, remainingFailures: originationStatusCalls === 1 ? 0 : 0 });
      }
      if (url === "/api/notification/internal/test/failure-modes/kafka-publish" && (init?.method ?? "GET") === "GET") {
        return createMockResponse(200, { enabled: true, remainingFailures: 0 });
      }
      throw new Error(`Unexpected fetch URL: ${url} method=${init?.method}`);
    });

    vi.stubGlobal("fetch", fetchMock);
    const user = userEvent.setup();

    render(<App />);
    await user.click(screen.getByRole("button", { name: "Submit Application" }));
    await waitFor(() => {
      expect(screen.getAllByText(/Decision:/).length).toBeGreaterThan(0);
    });

    await user.click(screen.getByRole("button", { name: "Fail next outbox publish" }));

    await waitFor(() => {
      const failureSteps = Array.from(document.querySelectorAll(".flow-step-failure"));
      expect(failureSteps.length).toBeGreaterThan(0);
      expect(failureSteps.some((step) => step.textContent?.includes("origination publish failure consumed"))).toBe(true);
    });

  });

  it("shows origination failure consumed when armed before submit", async () => {
    let originationStatusCalls = 0;
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url.includes("/v3/api-docs")) {
        return createMockResponse(500, { message: "spec unavailable" });
      }
      if (url.startsWith("/api/ledger/events")) {
        return createMockResponse(200, emptyLedgerPage);
      }
      if (url === "/api/origination/internal/test/failure-modes/kafka-publish" && init?.method === "POST") {
        return createMockResponse(200, { enabled: true, remainingFailures: 1 });
      }
      if (url === "/api/origination/applications") {
        return createMockResponse(201, {
          applicationId: APPLICATION_ID,
          status: "SUBMITTED",
        });
      }
      if (url.includes(`/api/underwriting/decisions/${APPLICATION_ID}`)) {
        return createMockResponse(200, {
          applicationId: APPLICATION_ID,
          decision: "APPROVED",
          reasonCodes: ["CREDIT_OK"],
          createdAt: "2026-02-18T00:00:00Z",
        });
      }
      if (url.includes(`/api/notification/notifications/${APPLICATION_ID}`)) {
        return createMockResponse(200, approvedNotification);
      }
      if (url === "/api/origination/internal/test/failure-modes/kafka-publish" && (init?.method ?? "GET") === "GET") {
        originationStatusCalls += 1;
        return createMockResponse(200, { enabled: true, remainingFailures: 0 });
      }
      if (url === "/api/notification/internal/test/failure-modes/kafka-publish" && (init?.method ?? "GET") === "GET") {
        return createMockResponse(200, { enabled: true, remainingFailures: 0 });
      }
      throw new Error(`Unexpected fetch URL: ${url} method=${init?.method}`);
    });

    vi.stubGlobal("fetch", fetchMock);
    const user = userEvent.setup();

    render(<App />);
    await user.click(screen.getByRole("button", { name: "Fail next outbox publish" }));
    await waitFor(() => {
      expect(screen.getByText(/1 pending simulated failure\(s\)/)).toBeInTheDocument();
    });

    await user.click(screen.getByRole("button", { name: "Submit Application" }));

    await waitFor(() => {
      expect(screen.getAllByText(/Decision:/).length).toBeGreaterThan(0);
    });

    await waitFor(() => {
      const failureSteps = Array.from(document.querySelectorAll(".flow-step-failure"));
      expect(failureSteps.length).toBeGreaterThan(0);
      expect(failureSteps.some((step) => step.textContent?.includes("origination publish failure consumed"))).toBe(true);
    });

    expect(originationStatusCalls).toBeGreaterThan(0);
  });

  it("shows notification failure consumed and recovery in timeline and ledger", async () => {
    let notificationStatusCalls = 0;
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url.includes("/v3/api-docs")) {
        return createMockResponse(500, { message: "spec unavailable" });
      }
      if (url.startsWith("/api/ledger/events")) {
        return createMockResponse(200, {
          events: [buildLedgerEvent({
            topic: "loan.notifications.sent",
            eventType: "NotificationSent",
            occurredAt: "2099-01-01T00:00:11Z",
          })],
          nextCursor: null,
          hasMore: false,
        });
      }
      if (url === "/api/origination/applications") {
        return createMockResponse(201, {
          applicationId: APPLICATION_ID,
          status: "SUBMITTED",
        });
      }
      if (url.includes(`/api/underwriting/decisions/${APPLICATION_ID}`)) {
        return createMockResponse(200, {
          applicationId: APPLICATION_ID,
          decision: "APPROVED",
          reasonCodes: ["CREDIT_OK"],
          createdAt: "2026-02-18T00:00:00Z",
        });
      }
      if (url.includes(`/api/notification/notifications/${APPLICATION_ID}`)) {
        return createMockResponse(200, approvedNotification);
      }
      if (url === "/api/notification/internal/test/failure-modes/kafka-publish" && init?.method === "POST") {
        return createMockResponse(200, { enabled: true, remainingFailures: 1 });
      }
      if (url === "/api/origination/internal/test/failure-modes/kafka-publish" && (init?.method ?? "GET") === "GET") {
        return createMockResponse(200, { enabled: true, remainingFailures: 0 });
      }
      if (url === "/api/notification/internal/test/failure-modes/kafka-publish" && (init?.method ?? "GET") === "GET") {
        notificationStatusCalls += 1;
        return createMockResponse(200, { enabled: true, remainingFailures: notificationStatusCalls === 1 ? 0 : 0 });
      }
      throw new Error(`Unexpected fetch URL: ${url} method=${init?.method}`);
    });

    vi.stubGlobal("fetch", fetchMock);
    const user = userEvent.setup();

    render(<App />);
    await user.click(screen.getByRole("button", { name: "Submit Application" }));
    await waitFor(() => {
      expect(screen.getAllByText(/Decision:/).length).toBeGreaterThan(0);
    });

    await user.click(screen.getByRole("button", { name: "Fail next notification publish" }));

    await waitFor(() => {
      expect(screen.getByText("Simulated notification publish failure consumed; retry in progress.")).toBeInTheDocument();
    });

    await waitFor(() => {
      expect(screen.getByText("Recovered: notification publish succeeded after retry.")).toBeInTheDocument();
    });
    expect(screen.getByText("recovery")).toBeInTheDocument();
  });

  it("shows notification failure and recovery when armed before submit", async () => {
    let notificationStatusCalls = 0;
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url.includes("/v3/api-docs")) {
        return createMockResponse(500, { message: "spec unavailable" });
      }
      if (url.startsWith("/api/ledger/events")) {
        return createMockResponse(200, {
          events: [buildLedgerEvent({
            topic: "loan.notifications.sent",
            eventType: "NotificationSent",
            occurredAt: "2099-01-01T00:00:11Z",
          })],
          nextCursor: null,
          hasMore: false,
        });
      }
      if (url === "/api/notification/internal/test/failure-modes/kafka-publish" && init?.method === "POST") {
        return createMockResponse(200, { enabled: true, remainingFailures: 1 });
      }
      if (url === "/api/origination/applications") {
        return createMockResponse(201, {
          applicationId: APPLICATION_ID,
          status: "SUBMITTED",
        });
      }
      if (url.includes(`/api/underwriting/decisions/${APPLICATION_ID}`)) {
        return createMockResponse(200, {
          applicationId: APPLICATION_ID,
          decision: "APPROVED",
          reasonCodes: ["CREDIT_OK"],
          createdAt: "2026-02-18T00:00:00Z",
        });
      }
      if (url.includes(`/api/notification/notifications/${APPLICATION_ID}`)) {
        return createMockResponse(200, approvedNotification);
      }
      if (url === "/api/origination/internal/test/failure-modes/kafka-publish" && (init?.method ?? "GET") === "GET") {
        return createMockResponse(200, { enabled: true, remainingFailures: 0 });
      }
      if (url === "/api/notification/internal/test/failure-modes/kafka-publish" && (init?.method ?? "GET") === "GET") {
        notificationStatusCalls += 1;
        return createMockResponse(200, { enabled: true, remainingFailures: 0 });
      }
      throw new Error(`Unexpected fetch URL: ${url} method=${init?.method}`);
    });

    vi.stubGlobal("fetch", fetchMock);
    const user = userEvent.setup();

    render(<App />);
    await user.click(screen.getByRole("button", { name: "Fail next notification publish" }));
    await waitFor(() => {
      expect(screen.getByText(/1 pending simulated failure\(s\)/)).toBeInTheDocument();
    });

    await user.click(screen.getByRole("button", { name: "Submit Application" }));

    await waitFor(() => {
      const failureSteps = Array.from(document.querySelectorAll(".flow-step-failure"));
      expect(failureSteps.length).toBeGreaterThan(0);
      expect(failureSteps.some((step) => step.textContent?.includes("notification publish failure consumed"))).toBe(true);
    });
    await waitFor(() => {
      const recoverySteps = Array.from(document.querySelectorAll(".flow-step-recovery"));
      const matchingRecovery = recoverySteps.filter(
        (step) => step.textContent?.includes("Recovered: notification publish succeeded after retry."),
      );
      expect(matchingRecovery.length).toBe(1);
    });
    expect(screen.getByText("recovery")).toBeInTheDocument();
    expect(notificationStatusCalls).toBeGreaterThan(0);
  });

  it("keeps armed tracker through submit timeline reset", async () => {
    let originationStatusCalls = 0;
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url.includes("/v3/api-docs")) {
        return createMockResponse(500, { message: "spec unavailable" });
      }
      if (url.startsWith("/api/ledger/events")) {
        return createMockResponse(200, emptyLedgerPage);
      }
      if (url === "/api/origination/internal/test/failure-modes/kafka-publish" && init?.method === "POST") {
        return createMockResponse(200, { enabled: true, remainingFailures: 1 });
      }
      if (url === "/api/origination/applications") {
        return createMockResponse(201, {
          applicationId: APPLICATION_ID,
          status: "SUBMITTED",
        });
      }
      if (url.includes(`/api/underwriting/decisions/${APPLICATION_ID}`)) {
        return createMockResponse(200, {
          applicationId: APPLICATION_ID,
          decision: "APPROVED",
          reasonCodes: ["CREDIT_OK"],
          createdAt: "2026-02-18T00:00:00Z",
        });
      }
      if (url.includes(`/api/notification/notifications/${APPLICATION_ID}`)) {
        return createMockResponse(200, approvedNotification);
      }
      if (url === "/api/origination/internal/test/failure-modes/kafka-publish" && (init?.method ?? "GET") === "GET") {
        originationStatusCalls += 1;
        return createMockResponse(200, { enabled: true, remainingFailures: 0 });
      }
      if (url === "/api/notification/internal/test/failure-modes/kafka-publish" && (init?.method ?? "GET") === "GET") {
        return createMockResponse(200, { enabled: true, remainingFailures: 0 });
      }
      throw new Error(`Unexpected fetch URL: ${url} method=${init?.method}`);
    });

    vi.stubGlobal("fetch", fetchMock);
    const user = userEvent.setup();

    render(<App />);
    await user.click(screen.getByRole("button", { name: "Fail next outbox publish" }));
    await waitFor(() => {
      expect(screen.getByText("Armed outbox publish failure for next origination Kafka publish.")).toBeInTheDocument();
    });

    await user.click(screen.getByRole("button", { name: "Submit Application" }));

    await waitFor(() => {
      expect(screen.queryByText("Armed outbox publish failure for next origination Kafka publish.")).not.toBeInTheDocument();
    });
    await waitFor(() => {
      const failureSteps = Array.from(document.querySelectorAll(".flow-step-failure"));
      expect(failureSteps.length).toBeGreaterThan(0);
      expect(failureSteps.some((step) => step.textContent?.includes("origination publish failure consumed"))).toBe(true);
    });
    expect(originationStatusCalls).toBeGreaterThan(0);
  });

  it("does not infer recovery after reset clears trackers", async () => {
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url.includes("/v3/api-docs")) {
        return createMockResponse(500, { message: "spec unavailable" });
      }
      if (url.startsWith("/api/ledger/events")) {
        return createMockResponse(200, emptyLedgerPage);
      }
      if (url === "/api/origination/applications") {
        return createMockResponse(201, {
          applicationId: APPLICATION_ID,
          status: "SUBMITTED",
        });
      }
      if (url.includes(`/api/underwriting/decisions/${APPLICATION_ID}`)) {
        return createMockResponse(200, {
          applicationId: APPLICATION_ID,
          decision: "APPROVED",
          reasonCodes: ["CREDIT_OK"],
          createdAt: "2026-02-18T00:00:00Z",
        });
      }
      if (url.includes(`/api/notification/notifications/${APPLICATION_ID}`)) {
        return createMockResponse(200, approvedNotification);
      }
      if (url === "/api/origination/internal/test/failure-modes/kafka-publish" && init?.method === "POST") {
        return createMockResponse(200, { enabled: true, remainingFailures: 1 });
      }
      if (url === "/api/origination/internal/test/failure-modes/kafka-publish" && init?.method === "DELETE") {
        return createMockResponse(200, { enabled: true, remainingFailures: 0 });
      }
      if (url === "/api/notification/internal/test/failure-modes/kafka-publish" && init?.method === "DELETE") {
        return createMockResponse(200, { enabled: true, remainingFailures: 0 });
      }
      if (
        (url === "/api/origination/internal/test/failure-modes/kafka-publish"
          || url === "/api/notification/internal/test/failure-modes/kafka-publish")
        && (init?.method ?? "GET") === "GET"
      ) {
        return createMockResponse(200, { enabled: true, remainingFailures: 0 });
      }
      throw new Error(`Unexpected fetch URL: ${url} method=${init?.method}`);
    });

    vi.stubGlobal("fetch", fetchMock);
    const user = userEvent.setup();

    render(<App />);
    await user.click(screen.getByRole("button", { name: "Submit Application" }));
    await waitFor(() => {
      expect(screen.getAllByText(/Decision:/).length).toBeGreaterThan(0);
    });

    await user.click(screen.getByRole("button", { name: "Fail next outbox publish" }));
    await user.click(screen.getByRole("button", { name: "Reset failure modes" }));

    await waitFor(() => {
      expect(screen.getByText("Reset all Kafka publish failure modes.")).toBeInTheDocument();
    });

    const ledgerStream = await waitFor(() => {
      const stream = FakeEventSource.instances.find((instance) =>
        instance.url.includes("/api/ledger/events/stream"),
      );
      expect(stream).toBeDefined();
      return stream!;
    });
    await act(async () => {
      ledgerStream.emit("message", buildLedgerEvent({
        topic: "loan.applications.submitted",
        eventType: "LoanApplicationSubmitted",
        occurredAt: "2099-01-01T00:00:12Z",
      }));
    });
    expect(screen.queryByText(/Recovered:/)).not.toBeInTheDocument();
  });

  it("replays the latest application with one click and auto-applies timeline filters", async () => {
    let replayLatestCalls = 0;
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url.includes("/v3/api-docs")) {
        return createMockResponse(500, { message: "spec unavailable" });
      }
      if (url.startsWith("/api/ledger/events")) {
        if (url.includes(`applicationId=${APPLICATION_ID}`)) {
          return createMockResponse(200, {
            events: [buildLedgerEvent({ applicationId: APPLICATION_ID, offset: 10 })],
            nextCursor: null,
            hasMore: false,
          });
        }
        return createMockResponse(200, {
          events: [buildLedgerEvent({ offset: 1 }), buildLedgerEvent({ offset: 2 })],
          nextCursor: null,
          hasMore: false,
        });
      }
      if (url === "/api/ledger/replay/latest" && init?.method === "POST") {
        replayLatestCalls += 1;
        return createMockResponse(200, {
          replayedCount: 4,
          sourceTopics: [
            "loan.applications.submitted",
            "loan.fraud.completed",
            "loan.decisions.made",
            "loan.decisions.made.dlt",
          ],
          startedAt: "2026-02-19T00:00:00Z",
          completedAt: "2026-02-19T00:00:01Z",
          applicationId: APPLICATION_ID,
        });
      }

      throw new Error(`Unexpected fetch URL: ${url}`);
    });

    vi.stubGlobal("fetch", fetchMock);
    const user = userEvent.setup();

    render(<App />);

    await waitFor(() => {
      expect(screen.getAllByTestId("ledger-event-row").length).toBe(2);
    });

    await user.click(screen.getByRole("button", { name: "Replay Latest Application" }));

    await waitFor(() => {
      expect(screen.getByText(/Replay complete for latest application/)).toBeInTheDocument();
    });

    expect(replayLatestCalls).toBe(1);
    expect((screen.getByPlaceholderText("Topic") as HTMLInputElement).value).toBe("");
    expect((screen.getByPlaceholderText("Event type") as HTMLInputElement).value).toBe("");
    expect((screen.getByPlaceholderText("Application ID") as HTMLInputElement).value).toBe(APPLICATION_ID);

    await waitFor(() => {
      expect(fetchMock).toHaveBeenCalledWith(
        expect.stringContaining(`/api/ledger/events?limit=200&applicationId=${APPLICATION_ID}`),
      );
    });
  });

  it("shows a clear message when running against a ledger service without /replay/latest", async () => {
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url.includes("/v3/api-docs")) {
        return createMockResponse(500, { message: "spec unavailable" });
      }
      if (url.startsWith("/api/ledger/events")) {
        return createMockResponse(200, emptyLedgerPage);
      }
      if (url === "/api/ledger/replay/latest" && init?.method === "POST") {
        return createMockResponse(404, {
          timestamp: "2026-02-19T19:59:59.153+00:00",
          status: 404,
          error: "Not Found",
          path: "/replay/latest",
        });
      }
      throw new Error(`Unexpected fetch URL: ${url}`);
    });

    vi.stubGlobal("fetch", fetchMock);
    const user = userEvent.setup();
    render(<App />);

    await user.click(screen.getByRole("button", { name: "Replay Latest Application" }));

    await waitFor(() => {
      expect(screen.getByText(/Replay latest is unavailable on the running event-ledger-service/)).toBeInTheDocument();
    });
  });

  it("loads timeline events, applies filters, and triggers advanced replay", async () => {
    const replayCalls: unknown[] = [];
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url.includes("/v3/api-docs")) {
        return createMockResponse(500, { message: "spec unavailable" });
      }
      if (url.startsWith("/api/ledger/events")) {
        if (url.includes("topic=loan.decisions.made")) {
          return createMockResponse(200, {
            events: [buildLedgerEvent()],
            nextCursor: null,
            hasMore: false,
          });
        }

        return createMockResponse(200, {
          events: [buildLedgerEvent({ offset: 1 }), buildLedgerEvent({ offset: 2 })],
          nextCursor: null,
          hasMore: false,
        });
      }
      if (url === "/api/ledger/replay" && init?.method === "POST") {
        replayCalls.push(JSON.parse(String(init.body)));
        return createMockResponse(200, {
          replayedCount: 2,
          sourceTopics: ["loan.decisions.made"],
          startedAt: "2026-02-19T00:00:00Z",
          completedAt: "2026-02-19T00:00:01Z",
        });
      }

      throw new Error(`Unexpected fetch URL: ${url}`);
    });

    vi.stubGlobal("fetch", fetchMock);
    const user = userEvent.setup();

    render(<App />);

    await waitFor(() => {
      expect(screen.getAllByTestId("ledger-event-row").length).toBe(2);
    });

    await user.type(screen.getByPlaceholderText("Topic"), "loan.decisions.made");
    await user.click(screen.getByRole("button", { name: "Apply" }));

    await waitFor(() => {
      expect(fetchMock).toHaveBeenCalledWith(
        expect.stringContaining("/api/ledger/events?limit=200&topic=loan.decisions.made"),
      );
    });

    await user.click(screen.getByText("Advanced Replay"));
    await user.clear(screen.getByLabelText("From timestamp"));
    await user.type(screen.getByLabelText("From timestamp"), "2026-02-19T00:00");
    await user.type(screen.getByLabelText(/Topics \(comma-separated/), "loan.decisions.made");
    await user.click(screen.getByRole("button", { name: "Replay" }));

    await waitFor(() => {
      expect(screen.getByText(/Replay complete: 2 event\(s\)/)).toBeInTheDocument();
    });

    expect(replayCalls).toHaveLength(1);
    expect(replayCalls[0]).toEqual({
      fromOccurredAt: new Date("2026-02-19T00:00").toISOString(),
      topics: ["loan.decisions.made"],
    });
  });

  it("merges SSE events using ledger ordering", async () => {
    const first = buildLedgerEvent({
      topic: "loan.notifications.sent",
      partition: 0,
      offset: 9,
      eventType: "NotificationSent",
      occurredAt: "2026-02-19T00:00:03Z",
    });
    const earlier = buildLedgerEvent({
      topic: "loan.decisions.made",
      partition: 0,
      offset: 1,
      eventType: "LoanDecisionMade",
      occurredAt: "2026-02-19T00:00:02Z",
    });

    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.includes("/v3/api-docs")) {
        return createMockResponse(500, { message: "spec unavailable" });
      }
      if (url.startsWith("/api/ledger/events")) {
        return createMockResponse(200, {
          events: [first],
          nextCursor: null,
          hasMore: false,
        });
      }

      throw new Error(`Unexpected fetch URL: ${url}`);
    });

    vi.stubGlobal("fetch", fetchMock);

    render(<App />);

    await waitFor(() => {
      expect(screen.getAllByTestId("ledger-event-row").length).toBe(1);
    });

    const ledgerStream = FakeEventSource.instances.find((instance) =>
      instance.url.includes("/api/ledger/events/stream"),
    );
    expect(ledgerStream).toBeDefined();

    await act(async () => {
      ledgerStream!.emit("event", earlier);
    });

    await waitFor(() => {
      expect(screen.getAllByTestId("ledger-event-row").length).toBe(2);
    });

    const rows = screen.getAllByTestId("ledger-event-row");
    expect(rows[0].textContent).toContain("LoanDecisionMade");
    expect(rows[1].textContent).toContain("NotificationSent");
  });

  it("renders pipeline stages and lights them up as events arrive", async () => {
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.includes("/v3/api-docs")) {
        return createMockResponse(500, { message: "spec unavailable" });
      }
      if (url.startsWith("/api/ledger/events")) {
        return createMockResponse(200, emptyLedgerPage);
      }
      if (url === "/api/origination/applications") {
        return createMockResponse(201, {
          applicationId: APPLICATION_ID,
          status: "SUBMITTED",
        });
      }
      if (url.includes(`/api/underwriting/decisions/${APPLICATION_ID}`)) {
        return createMockResponse(200, {
          applicationId: APPLICATION_ID,
          decision: "APPROVED",
          reasonCodes: ["CREDIT_OK"],
          createdAt: "2026-02-18T00:00:00Z",
        });
      }
      if (url.includes(`/api/notification/notifications/${APPLICATION_ID}`)) {
        return createMockResponse(200, approvedNotification);
      }
      throw new Error(`Unexpected fetch URL: ${url}`);
    });

    vi.stubGlobal("fetch", fetchMock);
    const user = userEvent.setup();

    render(<App />);

    expect(screen.getByTestId("pipeline-origination")).toBeInTheDocument();
    expect(screen.getByTestId("pipeline-fraud")).toBeInTheDocument();
    expect(screen.getByTestId("pipeline-underwriting")).toBeInTheDocument();
    expect(screen.getByTestId("pipeline-notification")).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Submit Application" }));

    await waitFor(() => {
      const originationNode = screen.getByTestId("pipeline-origination");
      expect(originationNode.className).toContain("pipeline-complete");
    });
  });

  it("shows toast notifications when decision and notification arrive", async () => {
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.includes("/v3/api-docs")) {
        return createMockResponse(500, { message: "spec unavailable" });
      }
      if (url.startsWith("/api/ledger/events")) {
        return createMockResponse(200, emptyLedgerPage);
      }
      if (url === "/api/origination/applications") {
        return createMockResponse(201, {
          applicationId: APPLICATION_ID,
          status: "SUBMITTED",
        });
      }
      if (url.includes(`/api/underwriting/decisions/${APPLICATION_ID}`)) {
        return createMockResponse(200, {
          applicationId: APPLICATION_ID,
          decision: "APPROVED",
          reasonCodes: [],
          createdAt: "2026-02-18T00:00:00Z",
        });
      }
      if (url.includes(`/api/notification/notifications/${APPLICATION_ID}`)) {
        return createMockResponse(200, approvedNotification);
      }
      throw new Error(`Unexpected fetch URL: ${url}`);
    });

    vi.stubGlobal("fetch", fetchMock);
    const user = userEvent.setup();

    render(<App />);
    await user.click(screen.getByRole("button", { name: "Submit Application" }));

    await waitFor(() => {
      expect(screen.getAllByText(/Decision:/).length).toBeGreaterThan(0);
      expect(screen.getAllByText("APPROVED").length).toBeGreaterThan(0);
    });

    await waitFor(() => {
      expect(screen.getByText("Notification: APPROVED")).toBeInTheDocument();
    });

    const toastDismissButtons = screen.getAllByRole("button", { name: "Dismiss" });
    expect(toastDismissButtons.length).toBeGreaterThan(0);
  });
});
