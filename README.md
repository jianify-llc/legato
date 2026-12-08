# Legato

Legato provides checkpointable task execution using PostgreSQL as the owner of leases, checkpoints and results. Queue messages are notifications; duplicate delivery does not grant execution rights. The package supplies Drizzle core columns and constraints, SQL transitions, slice budgets and a runner. Applications own domain authorization, safe checkpoints, idempotent effects, dispatch and business data. Commit checkpoint/yield or final business effects/task success in the same short database transaction; never hold it open during network work.

Each claim is a slice (`run_attempts`); voluntary yields do not spend the failure budget. The soft deadline is 12 minutes; the strict policy also has a 14-minute hard deadline. `execution_ms` sums settled owned slices; task elapsed time derives from creation to finish, and initial queue time from creation to first start. A legacy unknown execution duration stays null. `acceptLateSuccessInTx` is reserved for an independently verified external receipt and cannot replace the checkpoint.

The runner signals cancellation but cannot forcibly stop arbitrary JavaScript or external work. By default, database lease and deadline checks fence late ordinary writes. With `finishAfterHeartbeatExpiry`, handlers use a cooperative deadline and check the budget in memory before each new unit of work. At or after 12 minutes they finish the current unit and return once its progress is durable. The runner renews through the final write. For unfinished Queue tasks, the scanner reclaims the lease after it expires. The owner may renew or publish whenever its lease ID still matches, including after the previous heartbeat has expired. `reclaimExpiredInTx` returns an expired owned Queue task to pending without failure, using the current lease ID and database time; a winning renewal prevents reclamation. Strict-policy hard timeouts are failures. `renewInTx` returns the new lease expiry or `null` when the current owner cannot renew. Domain handlers must cooperate with the budget and pick safe continuation boundaries. In strict mode a Standard fallback must fit within the remaining soft budget; opt-in work started before the soft boundary uses its own bounded request timeout.

All tasks execute through Queue. An unowned waiting record may be closed as failed via `decideInTx`; `cancelInTx` closes waiting or running records as failed and clears their lease and private checkpoint.

For an ID-only Queue notification, `claimQueuedInTx` takes the task types available to the consumer and each type's failure limit. It checks the locked row and database time before granting a lease. An unsupported queued type can be reported to the caller without locking the task or charging an attempt.

`reserveDispatchByTypeInTx` applies the configured budget for the locked task's type and returns the previous status with the reservation. The caller sends the notification after confirming the reservation. Memoia uses `reserveDispatchInTx` to reserve its next notification with one conditional update.

`failInTx` can compare a confirmed checkpoint with `checkpoint.previous` before settling failure. Omit `checkpoint.next` to keep the stored checkpoint.

`yieldInTx` keeps the current checkpoint when `next` is undefined and clears it when `next` is null. An optional `minimumDelayMs` schedules the next slice no earlier than the requested delay after the Task row lock is acquired. A later absolute `nextRunAt` still takes precedence.

## Installation

The package has not yet been published. From a local checkout, use `pnpm install`, `pnpm build`, and a workspace or local package dependency. It requires PostgreSQL and Drizzle ORM 0.45.x.

## Local verification

Use the repository root on `feature/mvp` for daily development.

Follow the [Jianify development guide](https://github.com/jianify-llc/Jianify-LLC/blob/main/docs/engineering/development.md) for code review, testing and long-running handoffs.

Follow the [Jianify third-party API observability standard](https://github.com/jianify-llc/Jianify-LLC/blob/main/docs/engineering/third-party-observability.md) when adding an external integration. Applications own telemetry for external calls made by their handlers.

Before merging a lease change or packaging Legato, set `LEGATO_TEST_DATABASE_URL` to an isolated PostgreSQL database and run `pnpm verify`. It requires the URL, then type-checks, builds and runs the full suite, including renewal and lock contention. The test account needs permission to create and drop a schema. For a quick test run, `pnpm test` skips database tests when the URL is unset.

## Consumer defaults

When upgrading a vendored archive in Luvel or Memoia, include `Legato <source commit SHA> → <package version>` in the consumer commit body. Use the Legato commit that was built for that archive. Commit the archive and the corresponding dependency and lockfile updates together.

Legato defaults to a 60-second lease and a 20-second heartbeat. A consumer can set `leaseMs` on claim and renewal, and `renewIntervalMs` on `runSlice`. Luvel uses a 5-minute lease and the default heartbeat. Memoia uses a 180-second lease and a 60-second heartbeat for Fact and maintenance tasks. The hard deadline caps strict-policy leases; opt-in leases have no hard deadline cap.
