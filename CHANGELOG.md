# Changelog

All notable changes to this project are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [2.8.1] - 2026-12-09

### Removed

- `PgmqOptions.DrainSignal`, added in 2.8.0. Running consumers stop on `DrainGrace` and the host's shutdown timeout
  alone, as before 2.8.0. To let them run until the host gives up, set `DrainGrace` to `Timeout.InfiniteTimeSpan`.

## [2.8.0] - 2026-12-08

### Added

- `PgmqOptions.DrainSignal`: a token of the application, resolved from its services, that ends the shutdown drain.
  Once shutdown has started, running consumers are cancelled when it fires or when `DrainGrace` runs out, whichever
  comes first, and their messages go back to the queue as before. It lets consumers stop on the application's own
  shutdown clock, for example the one that cancels its HTTP requests; set `DrainGrace` to `Timeout.InfiniteTimeSpan`
  to follow the token alone.

## [2.7.0] - 2026-12-03

### Added

- `PgmqOptions.JsonSerializerOptions`: how messages are written and read as JSON. It starts as Pgmq's own options,
  to change or replace. `PgmqPublisher` has a constructor that takes the options too.

### Fixed

- A `[JsonPolymorphic]` message is read again. PGMQ keeps a message as `jsonb`, which reorders an object's keys, so
  the `$type` discriminator came back after other properties and System.Text.Json refused it; the message was
  archived without running. Pgmq's options now set `AllowOutOfOrderMetadataProperties`.

## [2.6.0] - 2026-11-17

### Changed

- `ShovelAsync` sends its own statement, a delete from the source feeding `pgmq.send_batch`, and moves messages as
  before. A missing source or target queue now throws `InvalidOperationException`, and shoveling a queue into itself
  `ArgumentException`, instead of a `PostgresException`.

### Removed

- The `pgmq.shovel` function: the migrator no longer creates it, and `AppliedScripts` no longer lists `shovel.sql`.
  Databases that already have it keep it.

## [2.5.0] - 2026-11-15

### Changed

- Deletes, archives and releases of every queue are written together, through one connection at a time: what
  finishes while a write is on its way goes out in the next one, a statement per queue in one round trip. Before,
  every message that was done took a connection of its own, so a consumer with `Concurrency = 70` whose messages ended
  together asked the pool for seventy at once, at the very moment a failing database or a used-up pool made them all
  fail together. A write that fails sets its queues apart, each written on its own until it succeeds, so a queue that
  cannot be written fails alone.
- A consumer that ignores its timeout and is abandoned now keeps its slot until it ends. Before, the slot was freed
  and the next message started beside it, so consumers that hang piled up past the queue's `Concurrency`, each with
  whatever connections it held. A queue whose every slot is held by abandoned consumers reads nothing: it is named in
  `PgmqStatus.StalledQueues`, the health check reports it, and a critical log says which consumer must honour its
  token. The message of an abandoned consumer is archived as before.
- A busy host holds at most `MaxConcurrentReads` + `MaxConcurrentCommits` + 4 connections, whatever the concurrency
  of its consumers. While settles fail it can use one per queue with messages to settle, never one per message.

### Added

- `PgmqOptions.MaxConcurrentCommits` (default 4): outbox commits at once across every queue in a host, each of which
  is a transaction for one message on a connection of its own. A message waiting for its turn keeps its lease.
- `PgmqOptions.DedicatedConnectionString`, with `DataSource`: the connection string for the listener's and the lease
  renewals' connections, so they stay outside the pool when the data source's own connection string has lost its
  password.
- `PgmqStatus.DedicatedConnectionsUsePool`: true once those two connections fell back to the pool. Before, only one
  warning in the log said so.
- `pgmq.consumer.abandoned` counts the abandoned consumers that still run, per queue.

## [2.4.0] - 2026-11-11

### Fixed

- A consumer cancelled for shutdown that ended with an exception other than `OperationCanceledException` (it wraps
  its exceptions, or a library reports a cancelled call its own way) had its message archived. Whatever a consumer
  throws after its token was cancelled for shutdown now puts the message back on the queue.
- A delete or archive that could not be written was given up after about six seconds, and the message had already
  stopped renewing its lease, so a database failover ran every consumer that finished during it a second time. The
  write is now tried for about two minutes and the message keeps its lease meanwhile. After shutdown cancelled the
  consumers it is still tried for about six seconds only. If the database stays away for longer than a lease, the
  lease still runs out, as no renewal reaches it: a host then no longer starts a message again that it is still
  handling, and renews one second after a failed renewal instead of a whole `RenewEvery` later, but another host
  may still read the message first.
- Lease renewals took their connection from the pool. With the pool used up they waited, then tried queue by queue,
  each waiting again, while every lease ran out and other instances read the messages. Renewals now have a connection
  of their own, outside the pool, open only while messages are handled; a try is bounded to half a `RenewEvery` and
  made once more on a new connection.
- A message that was read but never handed to its consumer (the rest of a FIFO group after one of it failed, or one
  read as the host stopped) went back to the queue with the read counted. Enough of those archived it as
  `pgmq.attempts_exhausted` without ever running it, and raised its `RedeliveryCount`. The read is now taken back.
- A message inserted within `InsertNotificationThrottle` of another got no notification, and on a queue that had gone
  idle again waited for the next regular sweep (up to `MaxIdleDelay`). The worker now sweeps once when the throttle
  time is over.
- A message whose headers could not be parsed (nested more than 64 deep) failed every read of its queue, for good. It
  is now archived as a message of no known type.
- If a lease lapsed and the same host read the message again, the first handler to finish stopped the renewal of the
  second.

### Added

- `pgmq.consumer.leases.lost` counts, and a warning names, a message that was read again or settled elsewhere while
  this host handled it: its lease had lapsed, so its consumer may have run twice. A delete, archive or release that
  finds its message gone is reported the same way.
- Lease renewal, the sweeper and the insert listener are started again if they ever fail unexpectedly, with a
  critical log and `pgmq.worker.task.restarts`. Before, such a failure would have ended them unnoticed.

### Changed

- `RenewEvery`, `MaxIdleDelay` and `DefaultTimeout` must be above zero, and `DrainGrace` (unless infinite) and
  `AbandonAfter` not negative; setup throws otherwise. A negative `RenewEvery` used to end lease renewal silently.
- A busy host holds one connection more, for lease renewals.

## [2.3.0] - 2026-11-11

### Fixed

- A publish to several queues is now one transaction: every subscribed queue gets the message, or none does. Before, a
  failure part way left some queues with it and others without, and a retry duplicated it in the first ones. It also
  takes one connection from the pool instead of one per queue. `PublishBatchAsync` likewise. Inside a
  `TransactionScope`, the scope's transaction is used instead.
- The insert listener pings its connection after 30 s of quiet, so a connection that died without closing (a NAT or
  load balancer idle timeout, a failover) is noticed and opened again. Before, it waited forever, still counted as
  live, and new messages waited for the sweeper (up to `MaxIdleDelay`).
- A message put back on the queue (on shutdown, or after a FIFO group stopped) could be hidden again for a whole
  lease by a lease renewal already in flight. A release now waits for that renewal.

### Changed

- A message whose type this host cannot resolve is no longer archived at once. It goes back to the queue for one
  `Lease`, doubling up to five minutes, and is archived on its `MaxAttempts`-th read, so during a rolling deploy an
  instance that knows the type can take it. Its outcome is `released` with `error.type` `pgmq.unknown_message_type`.
  A message with no `message-type` header or no body is still archived at once.

## [2.2.1] - 2026-11-06

### Fixed

- A host whose shutdown timeout runs out before `DrainGrace` now cancels its running consumers then, so their messages
  go back to the queue instead of staying hidden until their lease lapses.
- On shutdown, a message read but not yet started goes back to the queue instead of starting its consumer.
- A read already sent is no longer cancelled by shutdown: a cancelled `pop` could lose its messages, and a cancelled
  read spent an attempt and hid its messages for a lease.
- A consumer still running after the host gave up no longer fails with `ObjectDisposedException`.

## [2.2.0] - 2026-11-04

A host now uses a fixed number of connections, whatever the number of queues: 2 while idle, at most
`MaxConcurrentReads` + the settles in flight + 2 while busy. Before, it used about one per queue, and 64 queues could
exhaust a server's `max_connections`.

### Added

- `PgmqOptions.MaxConcurrentReads` (default 1): reads at once across every queue in a host. A read holds its slot only
  while it runs; settles, outbox commits and lease renewals do not count against it. The default favours connections
  over speed: with many busy queues it caps throughput below 2.1.0's. Raise it (16 matches 2.1.0 on the benchmark) for
  throughput.
- A sweeper: one query for every queue finds which have a visible message and wakes only those, every `MaxIdleDelay`
  while insert notifications are live and every `MinIdleDelay` to about 1 s while they are not.
- Metrics `pgmq.consumer.reads`, `pgmq.reads.waiting`, `pgmq.sweep.duration` and `pgmq.sweep.woken`.
- The guide has a Connections section.

### Changed

- Idle queues no longer read on their own. A queue reads when an insert notification or the sweeper wakes it, or right
  after a read that found messages; the per-queue safety re-read every `MaxIdleDelay` is gone. Starting a host, and a
  listener reconnecting, is one sweep instead of one read per queue.
- The insert listener has a connection of its own outside the pool, so it never takes a pool slot or waits for one.
  With `PgmqOptions.DataSource` it is built from that source's connection string, which keeps the password only with
  `Persist Security Info=true`; failing that, the listener uses a pooled connection as before.
- Leases of every queue are renewed in one batched round trip each `RenewEvery`, instead of one call per queue.
- `MinIdleDelay` and `MaxIdleDelay` now set the sweeper's intervals.

### Deprecated

- `PgmqOptions.LongPollTimeout` is obsolete, defaults to `null` and is ignored: long polling held a connection per
  queue, and the sweeper replaces it on one connection. It will be removed in 3.0.

## [2.1.0] - 2026-11-02

### Added

- A shovel: `IPgmqQueueManager.ShovelAsync` moves messages from a queue, or from its archive, onto another queue in
  one statement, keeping their bodies and headers: the oldest, at most 1000 per call by default, or exactly the
  messages whose ids it is given. Replay what failed with
  `ShovelAsync("orders", "orders", fromArchive: true)`. It runs `pgmq.shovel`, Pgmq.NET's one addition to pgmq, which
  the migrator creates (or replaces) after installing or upgrading pgmq.

### Changed

- The README opens with what Pgmq.NET adds to pgmq and a comparison table, and its Run it section is just the package
  and one code block. Its Retries, Setup on start and Telemetry sections are gone; the guide covers them.

## [2.0.0] - 2026-11-02

### Changed

- **Breaking:** `PgmqOptions.DefaultConcurrency` defaults to 1, down from 8. A queue handles one message at a time
  per instance unless its consumer sets `[ConsumerOptions(Concurrency = n)]`, so a handler never runs alongside itself
  without asking to, and load no longer grows eight-fold with the number of queues. Change it for every queue at
  setup, for example `AddPgmq(o => o.DefaultConcurrency = Environment.ProcessorCount)`.
- What a consumer publishes through its context now goes out in one transaction with the delete of its message. Its
  publishes and its "done" commit together or not at all, so a send that fails partway, or a crash between the sends
  and the delete, no longer sends part of the outbox or sends it twice. A failed commit is retried as a whole. An
  at-most-once consumer's publishes are one transaction too.
- A consumer whose message is no longer on the queue when it finishes (another read finished it after its lease
  lapsed, or the queue was purged) has its publishes rolled back, with the new outcome `gone`.
- An at-most-once consumer whose publishes cannot be sent reports `lost` instead of `archived`.

### Removed

- **Breaking:** consumer retries. `PgmqOptions.IsTransient`, `PgmqOptions.RetryBackoff`,
  `PgmqOptions.MaxRetryBackoff` and the public `PgmqTransientFailures` class are gone, along with the `retry`
  outcome. A consumer that throws or times out is archived at once and never run again; retry infrastructure calls
  inside the consumer instead. `MaxAttempts` stays, as the guard against a message whose consumer keeps taking the
  process down. The library still retries its own queue writes (delete, archive, outbox commit) in place, which never
  runs a consumer.

## [1.0.0] - 2026-11-02

### Changed

- **Breaking:** consumers are no longer retried by default. `PgmqOptions.IsTransient` defaults to the new
  `PgmqTransientFailures.Never`, so a consumer that throws has its message archived at once instead of running again,
  which is unsafe for a consumer that is not idempotent. Opt back in with
  `options.IsTransient = PgmqTransientFailures.IsTransient`. A failed outbox flush is still retried in place, which
  runs no consumer.
- The README says what the default retry policy is and why.
- The README opens by saying Pgmq.NET follows pgmq one to one and adds workers on top. Its "Where it lives" section
  is removed.
- The Web API example runs on the library's defaults: `PaymentHandler` retries its flaky gateway call itself instead
  of having Pgmq run the whole message again.

### Removed

- `examples/Pgmq.Examples.Worker`. The Web API example publishes and consumes in one process and covers everything it
  showed.

### Added

- `examples/Pgmq.Examples.WebApi`: a Web API to try every feature from HTTP requests, with its own Postgres in Docker.
  Its traces, metrics and logs go to an OTLP collector when `OTEL_EXPORTER_OTLP_ENDPOINT` is set (launch profile
  `otlp`).

### Fixed

- A topic publish with an invalid routing key (a space, a wildcard, an empty word) throws `ArgumentException` before
  sending, with pgmq's own rules. Inside a consumer it used to fail only when the outbox flushed, after the consumer
  succeeded, so the consumer ran again until `MaxAttempts` and resent its other publishes each time.
- A consumer whose outbox fails to flush for a reason `IsTransient` rejects is archived at once, instead of running
  again and resending what already went out.

## [0.1.0-beta.2] - 2026-11-01

### Added

- Direct queue access on `IPgmqQueueManager`, as raw JSON: `SendAsync` and `SendBatchAsync` (`pgmq.send`,
  `pgmq.send_batch`), `ReadAsync` with `PgmqReadOptions` for the grouped modes, a filter and a long poll (`pgmq.read`,
  the grouped reads and their `_with_poll` forms), and `PopAsync` (`pgmq.pop`). Messages come back as `PgmqMessage`.

### Fixed

- A message whose consumer keeps taking the process down is no longer read forever: once it was read more than
  `MaxAttempts` times without finishing, the worker archives it without running it (`error.type`
  `pgmq.attempts_exhausted`).

## [0.1.0-beta.1] - 2026-10-31

### Added

- Metrics on the `Pgmq` meter (`PgmqTelemetry.MeterName`), following the OpenTelemetry messaging conventions:
  `messaging.client.sent.messages`, `messaging.client.operation.duration`, `messaging.client.consumed.messages` and
  `messaging.process.duration` (tagged with the outcome), plus worker health counters (`pgmq.consumer.*`).
- Queue depth and oldest message age as `pgmq.queue.*` gauges, off until `PgmqOptions.QueueMetricsInterval` is set.
- Spans for settling a handled message (`delete`, `archive`, `set_vt`), as children of its `process` span.
- Spans carry `error.type`, `messaging.operation.name`, `messaging.consumer.group.name` (the consumer class),
  `server.address` and `server.port`. A failed publish now marks its span as failed.
- A message of unknown type gets a `process` span too.
- The data source Pgmq builds traces Npgsql commands only inside a running trace, so the worker's polls no longer
  start a trace each when the application traces Npgsql.

### Changed

- Span names follow `{operation} {destination}`: `process {queue}` instead of `process {message type}`. A fan-out
  publish is `send {message type}` and lists its queues in `messaging.pgmq.queues`.
- The outcome tag is `messaging.pgmq.outcome` instead of `messaging.outcome`, with the values `success`, `retry`,
  `archived`, `released` and `lost`. Why a message failed is in `error.type` (`timeout`, `pgmq.abandoned`, ...).
- The `Pgmq` activity source has the package version.

## [0.1.0-alpha.4] - 2026-10-30

### Added

- `PgmqOptions.Database`: the database to use instead of the one in `ConnectionString`, so an application can pass
  its own connection string and keep pgmq in a database of its own. It is created on start when missing.
- README: which database and schema Pgmq uses, and how to override them. The `pgmq` schema is fixed by pgmq.

## [0.1.0-alpha.3] - 2026-10-30

### Added

- Pgmq sets up its own database, so applications need no migrations. On start, `AutoSetup` creates the database when
  it is missing (`CreateDatabase`, `MaintenanceDatabase`), installs pgmq, and upgrades it on every later start. All of
  it is idempotent and serialized across instances.
- pgmq without the extension: where the server lacks it (managed services), pgmq is installed from its own SQL,
  embedded in the package (1.13.1), and upgraded with the upstream upgrade scripts. The version is tracked in
  `pgmq.__pgmq_migrations`, compatible with the Rust client. `PgmqOptions.InstallMode` picks `Auto`, `Extension` or
  `Sql`.
- `PgmqMigrator` for the same steps outside the host: `EnsureDatabaseAsync`, `MigrateAsync`,
  `GetInstalledVersionAsync`.

### Changed

- `IPgmqQueueManager.InitAsync` installs or upgrades pgmq through `PgmqMigrator` instead of only running
  `create extension if not exists pgmq`. `GetVersionAsync` also reports a SQL install.

## [0.1.0-alpha.2] - 2026-10-30

### Added

- Support for every function of the PGMQ 1.13 SQL API; the README has a table of what maps where.
- `IPgmqQueueManager` / `PgmqQueueManager`: create (standard, unlogged, partitioned), ensure, drop, purge, list and
  check queues; metrics; topic bindings and routing tests; insert notifications; FIFO indexes; archive partitioning;
  the extension version; deleting, archiving and hiding messages by id, one or many at a time;
  `AcquireQueueLockAsync` (`pgmq.acquire_queue_lock`) to lock a queue for a transaction.
- `PgmqQueueMetrics.DefaultPartitionLength`: how many messages of a partitioned queue sit in its default partition,
  which means pg_partman maintenance is failing.
- `PgmqPublishOptions` with a delay or delivery time, a FIFO `GroupId` and custom `Headers`, and `PublishToTopicAsync`
  / `PublishBatchToTopicAsync` for topic routing.
- Consumers: `ReadMode` (`Grouped`, `GroupedRoundRobin`, `GroupedHead` FIFO reads, in order per group),
  `QueueType` with partition settings, `AtMostOnce` (`pgmq.pop`), `Filter` (conditional read) and `[TopicBinding]`.
  `context.GroupId` and `context.Headers` reach the consumer and survive a redelivery.
- `PgmqOptions.UseInsertNotifications` wakes idle queues through LISTEN/NOTIFY, on by default.
  `PgmqOptions.LongPollTimeout` (5 s by default) long-polls in the database whenever notifications are not live.
- `PgmqOptions.AutoSetup` (on by default) creates the extension, queues and triggers on start; off only checks that
  they exist.

### Changed

- The README is a short introduction; the details moved to `docs/guide.md`.
- The publisher, the worker and the queue manager share one `NpgsqlDataSource`.
- Pgmq calls pgmq's SQL functions directly and no longer depends on Npgmq. `PgmqPublisher` takes an
  `NpgsqlDataSource`.

### Removed

- `INpgmqClient` is no longer registered. Its message operations are on `IPgmqQueueManager`: `DeleteMessageAsync`,
  `DeleteMessagesAsync`, `ArchiveMessageAsync`, `ArchiveMessagesAsync` and `SetVisibilityTimeoutAsync`.

## [0.1.0-alpha.1] - 2026-10-30

### Added

- Repository scaffolding: solution, central package management, CI, documentation, and a manually run workflow
  that publishes the packages to NuGet.org.
- `Pgmq`: `IPgmqPublisher` with fan-out to subscribed queues, delayed publishing and batches; `PgmqTopology`;
  `[MessageName]`; message headers with W3C trace context; the `Pgmq` activity source.
- `Pgmq.Hosting`: `AddPgmq`, `AddPgmqConsumer<T>` and `AddPgmqConsumers`; `IPgmqConsumer<T>`; a worker with
  independent per-queue concurrency, renewed leases, retries with backoff for transient failures, archiving, timeouts,
  an outbox for publishes from consumers, graceful shutdown and self-restarting read loops; `[QueueName]` and
  `[ConsumerOptions]`; `PgmqStatus` and a health check.
- Integration tests against PGMQ in Docker, including 100,000-message load tests, and a throughput benchmark.
