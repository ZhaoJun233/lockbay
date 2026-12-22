import { expect, it } from "vitest";
import { ProcessUsageSchema } from "../src/types/agentOsPayloads";
import {
  exactUsageCounts,
  formatMinor,
  formatTokens,
  UsageSummarySchema,
} from "../src/types/usageLedger";
import { summary, wide } from "./phase4dFixtures";

const huge = "9007199254740993";

function processUsage(overrides: Readonly<Record<string, unknown>> = {}) {
  return {
    process_id: "proc-1",
    goal_id: "goal-1",
    tokens: "0",
    costs: { USD: "0" },
    requests: 1,
    missing_tokens: 0,
    missing_cost: 0,
    estimated_tokens_count: 0,
    estimated_cost_count: 0,
    pending: 0,
    ...overrides,
  };
}

function withAgentTotals(patch: Readonly<Record<string, unknown>>) {
  return {
    ...summary,
    agent_os: { ...summary.agent_os, totals: { ...summary.agent_os.totals, ...patch } },
  };
}

it("parses zero and preserves decimal strings beyond Number.MAX_SAFE_INTEGER", () => {
  const zero = ProcessUsageSchema.parse(processUsage());
  expect(zero.tokens).toBe("0");
  expect(zero.costs.USD).toBe("0");
  const parsed = ProcessUsageSchema.parse(
    processUsage({
      tokens: huge,
      costs: { USD: "9007199254740995" },
      requests: 10,
      missing_tokens: 1,
      missing_cost: 2,
      estimated_tokens_count: 2,
      estimated_cost_count: 1,
      pending: 3,
    }),
  );
  expect(parsed.tokens).toBe(huge);
  expect(parsed.costs.USD).toBe("9007199254740995");
  expect(parsed.estimated_tokens_count).toBe(2);
  expect(parsed.estimated_cost_count).toBe(1);
  expect(parsed.pending).toBe(3);
  expect(ProcessUsageSchema.parse(processUsage({ tokens: null })).tokens).toBeNull();
});

it("rejects negative, fractional and non-canonical amount strings and invalid counters", () => {
  for (const bad of ["-1", "1.5", "", " 1", "1e3", "1_000"]) {
    expect(ProcessUsageSchema.safeParse(processUsage({ tokens: bad })).success).toBe(false);
    expect(ProcessUsageSchema.safeParse(processUsage({ costs: { USD: bad } })).success).toBe(false);
  }
  for (const bad of [
    { tokens: 0 },
    { costs: { usd: "1" } },
    { costs: { US: "1" } },
    { estimated_tokens_count: -1 },
    { estimated_cost_count: 1.5 },
    { pending: -1 },
  ]) {
    expect(ProcessUsageSchema.safeParse(processUsage(bad)).success).toBe(false);
  }
});

it("keeps Agent OS summary totals/goals/provider buckets on the decimal contract", () => {
  const parsed = UsageSummarySchema.parse(summary);
  expect(parsed.agent_os.totals.tokens).toBe(wide);
  expect(parsed.agent_os.goals[0]?.processes[0]?.usage.tokens).toBe(wide);
  expect(parsed.agent_os.by_provider_model[0]?.usage.tokens).toBe(wide);

  expect(UsageSummarySchema.safeParse(withAgentTotals({ tokens: "0" })).success).toBe(true);
  for (const bad of [{ tokens: "-1" }, { tokens: "1.5" }, { costs: { USD: "-1" } }]) {
    expect(UsageSummarySchema.safeParse(withAgentTotals(bad)).success).toBe(false);
  }
  const [goal] = summary.agent_os.goals;
  if (!goal) throw Error("Missing Goal fixture");
  const { estimated_tokens_count: _omitted, ...withoutPrecision } = goal.usage;
  expect(
    UsageSummarySchema.safeParse({
      ...summary,
      agent_os: { ...summary.agent_os, goals: [{ ...goal, usage: withoutPrecision }] },
    }).success,
  ).toBe(false);
});

it("derives exact counts strictly from requests minus missing and estimated", () => {
  const usage = ProcessUsageSchema.parse(
    processUsage({
      requests: 10,
      missing_tokens: 3,
      missing_cost: 1,
      estimated_tokens_count: 2,
      estimated_cost_count: 1,
      pending: 2,
    }),
  );
  expect(exactUsageCounts(usage)).toEqual({ exact_tokens_count: 5, exact_cost_count: 8 });
  expect(exactUsageCounts(UsageSummarySchema.parse(summary).agent_os.totals)).toEqual({
    exact_tokens_count: 7,
    exact_cost_count: 7,
  });
  const underflow = ProcessUsageSchema.parse(
    processUsage({ requests: 1, missing_tokens: 2, estimated_tokens_count: 1 }),
  );
  expect(exactUsageCounts(underflow)).toEqual({
    exact_tokens_count: null,
    exact_cost_count: 1,
  });
});

it("keeps the legacy task_ledger contract unchanged", () => {
  const parsed = UsageSummarySchema.parse(summary);
  expect(parsed.task_ledger.totals).toEqual({
    tokens: "42",
    costs: { EUR: "13" },
    requests: 1,
    missing_tokens: 0,
    missing_cost: 0,
  });
  expect(
    UsageSummarySchema.safeParse({
      ...summary,
      task_ledger: {
        ...summary.task_ledger,
        totals: { ...summary.task_ledger.totals, pending: 0 },
      },
    }).success,
  ).toBe(false);
  expect(
    UsageSummarySchema.safeParse({
      ...summary,
      task_ledger: {
        ...summary.task_ledger,
        totals: { ...summary.task_ledger.totals, tokens: 42 },
      },
    }).success,
  ).toBe(false);
});

it("formats big decimal token and minor strings without precision loss", () => {
  expect(formatTokens(null)).toBe("未上报");
  expect(formatTokens("0")).toBe("0");
  expect(formatTokens(huge)).toBe("9,007,199,254,740,993");
  expect(formatTokens(wide)).toBe("90,071,992,547,409,931,234,567,899");
  expect(formatMinor("USD", "9007199254740995")).toBe("90071992547409.95 USD");
  expect(formatMinor("USD", wide)).toBe("900719925474099312345678.99 USD");
  expect(formatMinor("JPY", huge)).toBe("9007199254740993 JPY");
  expect(formatMinor("ZZZ", "314")).toBe("314 minor ZZZ");
});
