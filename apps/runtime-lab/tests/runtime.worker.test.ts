import { env } from 'cloudflare:workers';
import {
  evictDurableObject,
  runDurableObjectAlarm,
  SELF,
} from 'cloudflare:test';
import { describe, expect, it } from 'vitest';
import type { RunVerdict, ScenarioId } from '../src/scenarios';

/* eslint-disable no-await-in-loop -- Runtime polling and ordered fault injection must be sequential. */

type RunResponse = {
  runId: string;
  verdict: RunVerdict;
  lab: {
    calls: Array<{
      status: 'pending' | 'completed' | 'failed';
      attempt: number;
      nextAttemptAt: number;
      failureKind: string | null;
      outcomeMayBeUnknown: boolean;
    }>;
    alarms: Array<{
      name: string;
      status: 'pending' | 'failed';
      attempt: number;
      nextAttemptAt: number;
      failureKind: string | null;
    }>;
    physicalAlarmAt: number | null;
  } | null;
  effects: {
    attempts: unknown[];
    commits: unknown[];
  } | null;
};

const start = async (scenario: ScenarioId): Promise<RunResponse> => {
  const response = await SELF.fetch('https://lab.test/api/runs', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ scenario }),
  });
  expect(response.status).toBe(202);
  return response.json<RunResponse>();
};

const read = async (runId: string): Promise<RunResponse | undefined> => {
  const response = await SELF.fetch(
    `https://lab.test/api/runs/${encodeURIComponent(runId)}`
  );
  if (!response.ok) {
    return undefined;
  }
  return response.json<RunResponse>();
};

const settle = async (
  runId: string,
  timeoutMs = 8_000
): Promise<RunResponse> => {
  const deadline = Date.now() + timeoutMs;
  let last: RunResponse | undefined;

  while (Date.now() < deadline) {
    last = await read(runId);
    if (
      last &&
      last.verdict.state !== 'running' &&
      last.verdict.checks.every((item) => item.pass)
    ) {
      return last;
    }

    const pendingAt = [
      ...(last?.lab?.calls ?? [])
        .filter((call) => call.status === 'pending')
        .map((call) => call.nextAttemptAt),
      ...(last?.lab?.alarms ?? [])
        .filter((alarm) => alarm.status === 'pending')
        .map((alarm) => alarm.nextAttemptAt),
      ...(last?.lab?.physicalAlarmAt ? [last.lab.physicalAlarmAt] : []),
    ];
    const nextAt =
      pendingAt.length > 0 ? Math.min(...pendingAt) : Date.now() + 20;
    await scheduler.wait(Math.max(10, Math.min(120, nextAt - Date.now() + 5)));

    try {
      const stub = env.LAB.getByName(runId);
      await runDurableObjectAlarm(stub);
    } catch {
      // Forced resets intentionally break the current stub. The next loop
      // obtains a fresh one, matching production retry guidance.
    }
  }

  throw new Error(
    `Run ${runId} did not settle: ${JSON.stringify(last?.verdict ?? null)}`
  );
};

describe('runtime lab', () => {
  it('serves the dashboard and complete failure matrix', async () => {
    const page = await SELF.fetch('https://lab.test/');
    expect(page.status).toBe(200);
    expect(await page.text()).toContain('Durability Runtime Lab');

    const response = await SELF.fetch('https://lab.test/api/scenarios');
    const definitions = await response.json<Array<{ id: string }>>();
    expect(definitions).toHaveLength(20);
  });

  it.each([
    'happy-path',
    'transient-before-effect',
    'downstream-unavailable',
    'after-effect-idempotent',
    'after-effect-unprotected',
    'invalid-result-after-effect',
    'timeout-then-success',
    'timeout-ignores-abort',
    'non-retryable',
    'retry-exhaustion',
    'retry-policy-error',
    'duplicate-submission',
    'operation-id-collision',
    'named-alarm-retry',
    'named-alarm-replacement',
    'named-alarm-policy-error',
    'concurrency-burst',
  ] satisfies ScenarioId[])(
    '%s satisfies its persisted invariants',
    async (scenario) => {
      const run = await start(scenario);
      const settled = await settle(run.runId);
      expect(settled.verdict.checks.every((item) => item.pass)).toBe(true);
      expect(['passed', 'warning-demonstrated']).toContain(
        settled.verdict.state
      );
    }
  );

  it.each([
    'crash-before-effect',
    'crash-after-effect-idempotent',
    'crash-after-effect-unprotected',
  ] satisfies ScenarioId[])(
    '%s recovers after a forced object reset',
    async (scenario) => {
      const run = await start(scenario);
      const settled = await settle(run.runId, 12_000);
      expect(settled.verdict.checks.every((item) => item.pass)).toBe(true);
      expect(['passed', 'warning-demonstrated']).toContain(
        settled.verdict.state
      );
    }
  );

  it('keeps an invalid post-effect result terminal across replay checks and eviction', async () => {
    const run = await start('invalid-result-after-effect');
    const settled = await settle(run.runId);
    expect(settled.lab?.calls).toMatchObject([
      {
        status: 'failed',
        attempt: 1,
        failureKind: 'result_serialization_error',
        outcomeMayBeUnknown: true,
      },
    ]);
    expect(settled.effects?.attempts).toHaveLength(1);
    expect(settled.effects?.commits).toHaveLength(1);

    const stub = env.LAB.getByName(run.runId);
    await expect(stub.replayInvalidResult(run.runId, false)).resolves.toContain(
      'DurableReplayRequiresAcknowledgementError'
    );
    await evictDurableObject(stub);

    const recovered = env.LAB.getByName(run.runId);
    expect(await runDurableObjectAlarm(recovered)).toBe(false);
    const afterEviction = await read(run.runId);
    expect(afterEviction?.lab?.calls[0]).toMatchObject({
      status: 'failed',
      attempt: 1,
      failureKind: 'result_serialization_error',
    });
    expect(afterEviction?.effects?.attempts).toHaveLength(1);
    expect(afterEviction?.effects?.commits).toHaveLength(1);
  });

  it.each([
    'retry-policy-error',
    'named-alarm-policy-error',
  ] satisfies ScenarioId[])(
    '%s remains terminal and unarmed after eviction',
    async (scenario) => {
      const run = await start(scenario);
      const settled = await settle(run.runId);
      expect(settled.lab?.physicalAlarmAt).toBeNull();

      const stub = env.LAB.getByName(run.runId);
      await evictDurableObject(stub);
      const recovered = env.LAB.getByName(run.runId);
      expect(await runDurableObjectAlarm(recovered)).toBe(false);

      const afterEviction = await read(run.runId);
      expect(afterEviction?.lab?.physicalAlarmAt).toBeNull();
      const terminalState =
        scenario === 'retry-policy-error'
          ? afterEviction?.lab?.calls[0]
          : afterEviction?.lab?.alarms[0];
      expect(terminalState).toMatchObject({
        status: 'failed',
        attempt: 1,
        failureKind: 'retry_policy_error',
      });
    }
  );

  it('retains pending work through a graceful eviction', async () => {
    const run = await start('transient-before-effect');
    const stub = env.LAB.getByName(run.runId);

    for (let index = 0; index < 20; index += 1) {
      const snapshot = await read(run.runId);
      if (snapshot?.lab?.calls[0]?.status === 'pending') {
        break;
      }
      await scheduler.wait(10);
    }

    await evictDurableObject(stub);
    const settled = await settle(run.runId);
    expect(settled.verdict.state).toBe('passed');
  });
});
