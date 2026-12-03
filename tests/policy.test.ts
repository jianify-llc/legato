import { test } from "node:test";
import assert from "node:assert/strict";
import {
  HARD_SLICE_MS,
  TASK_RENEW_MS,
  SOFT_SLICE_MS,
  SliceBudget,
  TaskLeaseLost,
  TaskTimeout,
  TaskYield,
  taskMetrics,
} from "../src/policy.js";
import { runSlice } from "../src/runner.js";

test("soft and hard boundaries, request reserve and fallback fit", () => {
  let now = 0;
  const b = new SliceBudget(0, undefined, () => now);
  assert.equal(b.shouldYield(), false);
  assert.equal(b.requestTimeout(900_000, 30_000), SOFT_SLICE_MS - 30_000);
  now = SOFT_SLICE_MS - 30_000;
  assert.throws(() => b.requestTimeout(1000, 30_000), TaskYield);
  assert.equal(b.shouldYield(30_000), true);
  now = SOFT_SLICE_MS;
  assert.equal(b.shouldYield(), true);
  now = HARD_SLICE_MS;
  assert.throws(() => b.assertActive(), TaskTimeout);
});

test("runner invokes timeout even with an uncooperative promise", async () => {
  let revoked = false;
  await assert.rejects(
    runSlice({
      startedAt: new Date(Date.now() - HARD_SLICE_MS + 40),
      leaseExpiresAt: new Date(Date.now() + 10_000),
      renew: async () => null,
      execute: async () => new Promise(() => {}),
      onTimeout: async () => {
        revoked = true;
      },
    }),
    TaskTimeout,
  );
  assert.equal(revoked, true);
});

test("time metrics preserve unknown values and prevent negative durations", () => {
  const t = {
    createdAt: new Date(100),
    firstStartedAt: null,
    finishedAt: null,
    executionMs: null,
    runAttempts: 3,
  };
  assert.deepEqual(taskMetrics(t), {
    slice_count: 3,
    execution_ms: null,
    task_elapsed_ms: null,
    initial_queue_ms: null,
  });
  assert.equal(
    taskMetrics({
      ...t,
      firstStartedAt: new Date(50),
      finishedAt: new Date(75),
    }).task_elapsed_ms,
    0,
  );
  assert.equal(
    taskMetrics({ ...t, firstStartedAt: new Date(50) }).initial_queue_ms,
    0,
  );
});

test("abort rejection waits for timeout settlement before returning", async () => {
  let release!: () => void;
  let started!: () => void;
  const settlementStarted = new Promise<void>((resolve) => {
    started = resolve;
  });
  const settlementGate = new Promise<void>((resolve) => {
    release = resolve;
  });
  let completed = false;
  const execution = runSlice({
    startedAt: new Date(Date.now() - HARD_SLICE_MS + 50),
    leaseExpiresAt: new Date(Date.now() + 60_000),
    renew: async () => null,
    execute: async (budget) =>
      new Promise((_, reject) => {
        budget.signal!.addEventListener(
          "abort",
          () => reject(budget.signal!.reason),
          { once: true },
        );
      }),
    onTimeout: async () => {
      started();
      await settlementGate;
    },
  });
  const observed = execution.then(
    () => {
      completed = true;
    },
    () => {
      completed = true;
    },
  );
  await settlementStarted;
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(completed, false);
  release();
  await observed;
  assert.equal(completed, true);
});

test("cooperative hard checks and already-expired entries revoke exactly once", async () => {
  for (const alreadyExpired of [true, false]) {
    let revoked = 0;
    let executions = 0;
    await assert.rejects(
      runSlice({
        startedAt: new Date(
          Date.now() - HARD_SLICE_MS + (alreadyExpired ? -1 : 20),
        ),
        leaseExpiresAt: new Date(Date.now() + 60_000),
        renew: async () => null,
        execute: (budget) => {
          executions++;
          const end = Date.now() + 30;
          while (Date.now() < end) {} // Deliberately prevent timer callbacks from hiding a synchronous guard failure.
          budget.assertActive();
          return Promise.resolve();
        },
        onTimeout: async () => {
          revoked++;
          // Leave revocation pending long enough for a due hard timer to fire.
          await new Promise<void>((resolve) => setTimeout(resolve, 15));
        },
      }),
      TaskTimeout,
    );
    assert.equal(revoked, 1);
    if (alreadyExpired) assert.equal(executions, 0);
  }
});

test("a handler returning after a blocked hard timer still triggers revocation", async () => {
  let revoked = 0;
  await assert.rejects(
    runSlice({
      startedAt: new Date(Date.now() - HARD_SLICE_MS + 20),
      leaseExpiresAt: new Date(Date.now() + 60_000),
      renew: async () => null,
      execute: async () => {
        const end = Date.now() + 35;
        while (Date.now() < end) {}
        return "ignored";
      },
      onTimeout: async () => {
        revoked++;
      },
    }),
    TaskTimeout,
  );
  assert.equal(revoked, 1);
});

test("finishing during renewal drains it without leaving an expiry timer", async (t) => {
  for (const outcome of ["success", "error"] as const) {
    await t.test(outcome, async (t) => {
      t.mock.timers.enable({ apis: ["setTimeout", "Date"], now: 1_000_000 });
      let finish!: () => void;
      let renewed!: (value: Date) => void;
      const executionGate = new Promise<void>((resolve) => {
        finish = resolve;
      });
      const renewalGate = new Promise<Date>((resolve) => {
        renewed = resolve;
      });
      let signal!: AbortSignal;
      let renewals = 0;
      let returned = false;
      const running = runSlice({
        startedAt: new Date(),
        leaseExpiresAt: new Date(Date.now() + 60_000),
        renew: async () => {
          renewals++;
          return renewalGate;
        },
        execute: async (budget) => {
          signal = budget.signal!;
          await executionGate;
          if (outcome === "error") throw new Error("business");
          return "done";
        },
        onTimeout: async () => {
          assert.fail("Completed execution must not time out");
        },
      });
      const observed = running.then(
        (value) => {
          returned = true;
          return value;
        },
        (error: Error) => {
          returned = true;
          return error;
        },
      );
      t.mock.timers.tick(19_999);
      assert.equal(renewals, 0);
      t.mock.timers.tick(1);
      assert.equal(renewals, 1);
      finish();
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal(
        returned,
        false,
        "Execution must await its in-flight renewal",
      );
      renewed(new Date(Date.now() + 60_000));
      const result = await observed;
      if (outcome === "error")
        assert.equal((result as Error).message, "business");
      else assert.equal(result, "done");
      t.mock.timers.tick(HARD_SLICE_MS);
      assert.equal(renewals, 1, "No heartbeat may restart after completion");
      assert.equal(
        signal.aborted,
        false,
        "No expiry timer may abort the ended execution",
      );
    });
  }
});

test("settled hard timeout does not wait for an in-flight renewal", async (t) => {
  for (const outcome of ["success", "rejection"] as const) {
    await t.test(outcome, async (t) => {
      t.mock.timers.enable({ apis: ["setTimeout", "Date"], now: 1_000_000 });
      let finishRenewal!: (value: Date) => void;
      let rejectRenewal!: (error: Error) => void;
      let finishSettlement!: () => void;
      const renewal = new Promise<Date>((resolve, reject) => {
        finishRenewal = resolve;
        rejectRenewal = reject;
      });
      const settlement = new Promise<void>((resolve) => {
        finishSettlement = resolve;
      });
      let renewals = 0;
      let settlements = 0;
      let renewalErrors = 0;
      let returned = false;
      const running = runSlice({
        startedAt: new Date(Date.now() - HARD_SLICE_MS + TASK_RENEW_MS + 10_000),
        leaseExpiresAt: new Date(Date.now() + TASK_RENEW_MS * 2),
        renew: () => { renewals++; return renewal; },
        execute: async () => new Promise(() => {}),
        onTimeout: () => { settlements++; return settlement; },
        onRenewError: () => { renewalErrors++; throw new Error("observer failed"); },
      });
      const observed = running.then(
        () => { returned = true; return null; },
        (error: unknown) => { returned = true; return error; },
      );
      t.mock.timers.tick(TASK_RENEW_MS);
      assert.equal(renewals, 1);
      t.mock.timers.tick(10_000);
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal(settlements, 1);
      assert.equal(returned, false, "Timeout must wait for revocation");
      finishSettlement();
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal(returned, true, "Revocation must not wait for renewal");
      assert.ok((await observed) instanceof TaskTimeout);
      if (outcome === "success") finishRenewal(new Date(Date.now() + TASK_RENEW_MS * 2));
      else rejectRenewal(new Error("renewal failed"));
      await new Promise((resolve) => setImmediate(resolve));
      t.mock.timers.tick(HARD_SLICE_MS);
      assert.equal(renewals, 1);
      assert.equal(settlements, 1);
      assert.equal(renewalErrors, outcome === "rejection" ? 1 : 0);
    });
  }
});


test("failed timeout settlement propagates without waiting for renewal", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout", "Date"], now: 1_000_000 });
  let finishRenewal!: (value: Date) => void;
  let failSettlement!: (error: Error) => void;
  const renewal = new Promise<Date>((resolve) => { finishRenewal = resolve; });
  const settlement = new Promise<void>((_, reject) => { failSettlement = reject; });
  let renewals = 0;
  let settlements = 0;
  let returned = false;
  const running = runSlice({
    startedAt: new Date(Date.now() - HARD_SLICE_MS + TASK_RENEW_MS + 10_000),
    leaseExpiresAt: new Date(Date.now() + TASK_RENEW_MS * 2),
    renew: () => { renewals++; return renewal; },
    execute: async () => new Promise(() => {}),
    onTimeout: () => { settlements++; return settlement; },
  });
  const observed = running.then(
    () => { returned = true; return null; },
    (error: unknown) => { returned = true; return error; },
  );
  t.mock.timers.tick(TASK_RENEW_MS);
  assert.equal(renewals, 1);
  t.mock.timers.tick(10_000);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(settlements, 1);
  assert.equal(returned, false);
  const failure = new Error("settlement failed");
  failSettlement(failure);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(returned, true, "Failed settlement must not wait for renewal");
  assert.equal(await observed, failure);
  finishRenewal(new Date(Date.now() + TASK_RENEW_MS * 2));
  await new Promise((resolve) => setImmediate(resolve));
  t.mock.timers.tick(HARD_SLICE_MS);
  assert.equal(renewals, 1);
  assert.equal(settlements, 1);
});

test("renewal errors retain the last confirmed deadline", async (t) => {
  for (const recovers of [true, false]) {
    await t.test(
      recovers ? "the next heartbeat recovers" : "the lease expires",
      async (t) => {
        t.mock.timers.enable({ apis: ["setTimeout", "Date"], now: 1_000_000 });
        let signal!: AbortSignal;
        let renewals = 0;
        const error = new Error("database unavailable");
        const running = runSlice({
          startedAt: new Date(),
          leaseExpiresAt: new Date(Date.now() + 180_000),
          renewIntervalMs: 60_000,
          renew: async () => {
            renewals++;
            if (!recovers || renewals !== 2) throw error;
            return new Date(Date.now() + 180_000);
          },
          execute: async (budget) =>
            new Promise((_, reject) => {
              signal = budget.signal!;
              signal.addEventListener("abort", () => reject(signal.reason), {
                once: true,
              });
            }),
          onTimeout: async () =>
            assert.fail("Lease loss must precede the hard deadline"),
        });
        const rejected = assert.rejects(running, TaskLeaseLost);
        for (let i = 0; i < (recovers ? 4 : 2); i++) {
          t.mock.timers.tick(59_999);
          assert.equal(renewals, i);
          t.mock.timers.tick(1);
          await new Promise((resolve) => setImmediate(resolve));
          assert.equal(signal.aborted, false);
          assert.equal(renewals, i + 1);
        }
        t.mock.timers.tick(59_999);
        assert.equal(signal.aborted, false);
        t.mock.timers.tick(1);
        await rejected;
      },
    );
  }
});

test("opt-in retries past the last expiry and stops only on confirmed lease loss", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout", "Date"], now: 1_000_000 });
  let budget!: SliceBudget;
  let renewals = 0;
  const running = runSlice({
    startedAt: new Date(), leaseExpiresAt: new Date(Date.now() + 180_000),
    renewIntervalMs: 60_000, finishAfterHeartbeatExpiry: true,
    renew: async () => {
      renewals++;
      if (renewals <= 3) throw new Error("heartbeat unavailable");
      if (renewals === 4) return new Date(Date.now() + 180_000);
      return null;
    },
    execute: async (slice) => {
      budget = slice;
      await new Promise<void>((_, reject) => {
        slice.signal!.addEventListener("abort", () => reject(slice.signal!.reason), { once: true });
      });
    },
  });
  const lost = assert.rejects(running, TaskLeaseLost);
  for (let i = 1; i <= 5; i++) {
    t.mock.timers.tick(60_000);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(renewals, i);
    if (i < 5) budget.assertCanStartWork();
  }
  await lost;
  t.mock.timers.tick(180_000);
  assert.equal(renewals, 5);
});

test("opt-in runs beyond soft and hard boundaries while renewing through safe persistence", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout", "Date"], now: 1_000_000 });
  const external = new AbortController();
  let budget!: SliceBudget;
  let finish!: () => void;
  let renewals = 0;
  const running = runSlice({
    startedAt: new Date(), leaseExpiresAt: new Date(Date.now() + 180_000),
    renewIntervalMs: 60_000, finishAfterHeartbeatExpiry: true, signal: external.signal,
    renew: async () => { renewals++; return new Date(Date.now() + 180_000); },
    execute: async (slice) => {
      budget = slice;
      await new Promise<void>((resolve) => { finish = resolve; });
      slice.assertActive();
      return "saved";
    },
  });
  assert.equal(budget.requestTimeout(900_000), 900_000);
  for (let i = 0; i < 16; i++) {
    t.mock.timers.tick(60_000);
    await new Promise((resolve) => setImmediate(resolve));
  }
  assert.equal(renewals, 16);
  assert.equal(budget.signal?.aborted, false);
  assert.equal(budget.shouldYield(), true);
  assert.throws(() => budget.assertCanStartWork(), TaskYield);
  budget.assertCanFinishRound();
  budget.assertActive();
  finish();
  assert.equal(await running, "saved");
  t.mock.timers.tick(180_000);
  assert.equal(renewals, 16);
  external.abort(new Error("external cancellation"));
  assert.throws(() => budget.assertActive(), /external cancellation/);
});
