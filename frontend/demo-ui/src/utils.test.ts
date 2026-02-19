import { describe, expect, it } from "vitest";
import {
  buildCreateApplicationCurl,
  buildCreateApplicationPayload,
  buildLedgerQueryString,
  compareLedgerOrder,
  dollarsToCents,
  mergeLedgerEvents,
  percentToBps,
} from "./utils";

describe("payload conversions", () => {
  it("converts dollars to cents", () => {
    expect(dollarsToCents("25000", "Requested amount")).toBe(2500000);
    expect(dollarsToCents("120000.45", "Income")).toBe(12000045);
  });

  it("converts percent to bps", () => {
    expect(percentToBps("28")).toBe(2800);
    expect(percentToBps("28.75")).toBe(2875);
  });

  it("builds payload from form values", () => {
    const payload = buildCreateApplicationPayload({
      memberId: "b3f2a2a4-3f9d-4e7e-8c3b-0b0f7b7a2a77",
      requestedAmountDollars: "25000",
      annualIncomeDollars: "120000",
      creditScore: "720",
      dtiPercent: "28",
    });

    expect(payload).toEqual({
      memberId: "b3f2a2a4-3f9d-4e7e-8c3b-0b0f7b7a2a77",
      requestedAmountCents: 2500000,
      annualIncomeCents: 12000000,
      creditScore: 720,
      dtiBps: 2800,
    });
  });

  it("rejects invalid member ids before submit", () => {
    expect(() =>
      buildCreateApplicationPayload({
        memberId: "member-123",
        requestedAmountDollars: "25000",
        annualIncomeDollars: "120000",
        creditScore: "720",
        dtiPercent: "28",
      }),
    ).toThrowError("Member ID must be a valid UUID.");
  });

  it("builds curl command from payload", () => {
    const curl =
      buildCreateApplicationCurl({
        memberId: "member-123",
        requestedAmountCents: 100,
        annualIncomeCents: 200,
        creditScore: 700,
        dtiBps: 3500,
      });

    expect(curl).toContain("curl -X POST http://localhost:8080/applications");
    expect(curl).toContain('"memberId": "member-123"');
    expect(curl).toContain('"dtiBps": 3500');
  });
});

describe("ledger timeline helpers", () => {
  it("compares events using ledger ordering tuple", () => {
    const a = {
      id: "1",
      topic: "loan.decisions.made",
      partition: 0,
      offset: 3,
      recordKey: "k",
      eventType: "LoanDecisionMade",
      eventId: "e1",
      applicationId: "app1",
      occurredAt: "2026-02-19T00:00:00Z",
      payload: {},
      ingestedAt: "2026-02-19T00:00:01Z",
    };
    const b = {
      ...a,
      id: "2",
      topic: "loan.fraud.completed",
      offset: 1,
    };

    expect(compareLedgerOrder(a, b)).toBeLessThan(0);
  });

  it("merges and deduplicates events by topic partition offset", () => {
    const e1 = {
      id: "1",
      topic: "loan.decisions.made",
      partition: 0,
      offset: 1,
      recordKey: "k1",
      eventType: "LoanDecisionMade",
      eventId: "e1",
      applicationId: "app1",
      occurredAt: "2026-02-19T00:00:01Z",
      payload: {},
      ingestedAt: "2026-02-19T00:00:02Z",
    };
    const duplicate = {
      ...e1,
      id: "2",
      payload: { replaced: true },
    };

    const merged = mergeLedgerEvents([e1], [duplicate]);
    expect(merged).toHaveLength(1);
    expect(merged[0].id).toBe("2");
  });

  it("builds timeline query strings from filters", () => {
    const query =
      buildLedgerQueryString(
        {
          topic: "loan.decisions.made",
          eventType: "LoanDecisionMade",
          applicationId: "abc",
        },
        "cursor-1",
        200,
      );

    expect(query).toContain("afterCursor=cursor-1");
    expect(query).toContain("topic=loan.decisions.made");
    expect(query).toContain("eventType=LoanDecisionMade");
    expect(query).toContain("applicationId=abc");
    expect(query).toContain("limit=200");
  });
});
