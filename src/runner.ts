/** Managed heartbeat and hard revocation. Domain code still chooses and atomically saves safe checkpoints. */
import {
  SliceBudget,
  TASK_RENEW_MS,
  TaskLeaseLost,
  TaskTimeout,
  TaskYield,
} from "./policy.js";

export type SliceOptions<T> = {
  startedAt: Date;
  leaseExpiresAt: Date;
  renewIntervalMs?: number;
  signal?: AbortSignal;
  /** Return only a database-confirmed expiry; a failed/unknown renewal grants no extra time. */
  renew: () => Promise<Date | null>;
  execute: (budget: SliceBudget) => Promise<T>;
  onRenewError?: (error: unknown) => void;
} & (
  | { finishAfterHeartbeatExpiry: true; onTimeout?: never }
  | { finishAfterHeartbeatExpiry?: false; onTimeout: () => Promise<void> }
);
export async function runSlice<T>(options: SliceOptions<T>): Promise<T> {
  const renewIntervalMs = options.renewIntervalMs ?? TASK_RENEW_MS;
  if (!Number.isSafeInteger(renewIntervalMs) || renewIntervalMs <= 0)
    throw new RangeError("Invalid task renewal interval");
  const controller = new AbortController();
  const signal = options.signal
    ? AbortSignal.any([options.signal, controller.signal])
    : controller.signal;
  let expiresAt = options.leaseExpiresAt.getTime();
  const finishAfterExpiry = options.finishAfterHeartbeatExpiry;
  const budget = new SliceBudget(options.startedAt, signal, Date.now, finishAfterExpiry ? undefined : () => {
    // Event-loop stalls can postpone timers: every synchronous boundary checks the latest confirmed expiry.
    if (Date.now() >= expiresAt) {
      controller.abort(new TaskLeaseLost());
      signal.throwIfAborted();
    }
  }, finishAfterExpiry ? () => {
    if (Date.now() >= expiresAt) throw new TaskYield();
  } : undefined, !!finishAfterExpiry);
  let stopped = false;
  let heartbeat: ReturnType<typeof setTimeout> | undefined;
  let expiry: ReturnType<typeof setTimeout> | undefined;
  let renewing: Promise<void> | undefined;
  const lose = () => controller.abort(new TaskLeaseLost());
  const scheduleExpiry = () => {
    if (finishAfterExpiry || stopped || signal.aborted) return;
    clearTimeout(expiry);
    expiry = setTimeout(
      () => {
        if (Date.now() >= expiresAt) lose();
        else scheduleExpiry();
      },
      Math.max(1, expiresAt - Date.now()),
    );
  };
  const scheduleRenew = () => {
    if (stopped || signal.aborted) return;
    if (finishAfterExpiry && Date.now() >= expiresAt) return;
    heartbeat = setTimeout(
      () => {
        renewing = renew();
      },
      Math.max(0, Math.min(renewIntervalMs, expiresAt - Date.now())),
    );
  };
  const renew = async () => {
    try {
      if (finishAfterExpiry && Date.now() >= expiresAt) return;
      budget.assertActive();
      const next = await options.renew();
      if (!next && finishAfterExpiry) expiresAt = 0;
      else if (!next) lose();
      else {
        expiresAt = next.getTime();
        scheduleExpiry();
      }
    } catch (error) {
      if (!finishAfterExpiry && Date.now() >= expiresAt) lose();
      options.onRenewError?.(error);
    } finally {
      scheduleRenew();
    }
  };
  let hardTimer: ReturnType<typeof setTimeout> | undefined;
  let timingOut: Promise<void> | undefined;
  const stopTimers = () => {
    stopped = true;
    clearTimeout(heartbeat);
    clearTimeout(expiry);
    clearTimeout(hardTimer);
  };
  const settleTimeout = () => {
    timingOut ??= Promise.resolve().then(options.onTimeout!);
    return timingOut;
  };
  try {
    budget.assertActive();
    if (finishAfterExpiry) {
      scheduleRenew();
      return await options.execute(budget);
    }
    if (!options.onTimeout) throw new TypeError("Strict slices require onTimeout");
    // Arm the hard timer only after the startup checks.
    const timeout = new Promise<T>((_, reject) => {
      hardTimer = setTimeout(
        () => {
          const error = new TaskTimeout();
          stopTimers();
          controller.abort(error);
          // Revocation uses an independent database operation, never the aborted handler's connection.
          settleTimeout().then(() => reject(error), reject);
        },
        Math.max(0, budget.hardDeadlineAt - Date.now()),
      );
    });
    scheduleExpiry();
    scheduleRenew();
    // All persistence methods fence the lease in PostgreSQL. Abort cannot kill an uncooperative HTTP promise.
    // Capture a synchronous handler throw in the same race as the hard timer.
    const result = await Promise.race([(async () => options.execute(budget))(), timeout]);
    // A handler can swallow cancellation, or block the event loop past the timer. Neither extends the slice.
    if (Date.now() >= budget.hardDeadlineAt) throw new TaskTimeout();
    return result;
  } catch (error) {
    // Cooperative deadline checks can beat a delayed timer. Both paths revoke through one settlement.
    if (finishAfterExpiry && options.signal?.aborted) throw options.signal.reason;
    if (!finishAfterExpiry && (error instanceof TaskTimeout || Date.now() >= budget.hardDeadlineAt)) {
      const timeoutError =
        error instanceof TaskTimeout ? error : new TaskTimeout();
      stopTimers();
      controller.abort(timeoutError);
      await settleTimeout();
      throw timeoutError;
    }
    throw error;
  } finally {
    stopTimers();
    if (timingOut) {
      // A late renewal cannot restart timers; still observe a failing error callback.
      void renewing?.catch(() => {});
    } else {
      await renewing;
    }
  }
}
