# Changelog

## Unreleased

### Connection Management
- **[Fix]** A forked child no longer ends its parent's pooled sessions. The pool was built with connection_pool's
  default `auto_reload_after_fork: true`, so in every forked child connection_pool closed each idle pooled connection,
  and libpq's goodbye on the socket the child shares with the parent ended the parent's session: the parent's next call
  on that connection raised `server closed the connection unexpectedly`. A connection from a callable died the same
  way. The pool now opts out of that hook, and in every forked child
  `PGMQ::Connection` points the socket of each connection the pool has opened or been handed (connections other threads
  had checked out at the fork included) at `/dev/null` and starts an empty pool: nothing the child does reaches the
  parent's sessions, and its first checkout opens a connection of its own or asks the callable again. A PGMQ call the
  child makes inside a block that was running in `with_connection` when the process forked raises
  `PGMQ::Errors::ConnectionError` (that block's connection and transaction stayed with the parent; only the forking
  fiber's block is marked), and a client closed before the fork, and not reopened by `reload`, stays closed in the
  child. The hook takes no lock, so a fork from a trap handler works (connection_pool's own hook raised `ThreadError`
  there). `PGMQ::Connection#pool` returns a new pool object in the child: a reference to it kept from before the fork
  hands out the detached connections. The
  `connection_pool` requirement moves to `>= 2.4.1`, the first release that lets a pool opt out of its hook.
- **[Fix]** `PGMQ::Connection#close` and `#reload` (and `PGMQ::Client#close` and `#reload`) no longer close a
  callable's connections. They belong to the callable (ActiveRecord's raw connection, for example), whose owner was
  left holding a finished connection. They are now let go, not closed, and after `reload` the next checkout asks the
  callable again; it may return the same object (before, the same object was refused as shared). Connections the pool
  opened itself are still closed. A callable that opens a new connection on every call leaves the ones dropped this way
  to the garbage collector, a connection a `Timeout` left stuck in a query included: `reload` no longer clears a
  callable's connection, its owner has to.
- **[Feature]** `PGMQ::Errors::ConnectionError#first_error` and `#attempts` (#233). With `auto_reconnect`, when
  `PGMQ::Connection#with_connection` ran its block again after a lost connection and the re-run failed too, the raised
  error carried only the re-run's error, in its message and `#cause`; the first run's error, the one that tells whether
  a statement may have reached the server, was gone. `#first_error` now keeps it (`nil` when the block ran once, or
  when the first attempt failed in the health check before the block ran) and `#attempts` is 2 after a re-run, else 1.
  `client.transaction` carries both from its own checkout onto the `Transaction failed: ...` error, whatever error ends
  the second run (an application error included) and also when the reconnect fails before it. `#message` is unchanged; `#detailed_message`, and so `#full_message`, appends
  `(first attempt: ...)`.
- **[Fix]** A lost connection inside `PGMQ::Client#transaction` no longer commits part of the transaction (#234). Every
  PGMQ call in the block checks out the transaction's connection again through `PGMQ::Connection#with_connection`, and
  that nested checkout reset the connection and re-ran the call on the new session, outside the transaction. The re-run
  and every later call committed on their own, the calls before the loss were rolled back, and `client.transaction`
  returned normally (the final `COMMIT` only warned `there is no transaction in progress`). A transaction that moved a
  message (`produce` on the target, `delete` on the source) lost it. A checkout nested inside another `with_connection`
  of the same `PGMQ::Connection` on the same thread or fiber now neither health-checks, resets nor re-runs. It marks
  a lost connection for the outermost checkout, which resets the connection when its block ends, also when the block
  rescued the error or wrapped it (as `client.transaction` does inside an outer `with_connection`), and, with
  `auto_reconnect`, runs the whole block once more when it raised (for a transaction: from `BEGIN`, on a fresh
  connection). It is the same for a callable pool, except that the outermost checkout leaves a callable's connection as
  it is; the re-run's health check resets it when it is finished or its status is not `PG::CONNECTION_OK`. A lost
  connection while `COMMIT` is in flight leaves the outcome uncertain and can still store the transaction's messages
  twice, as before.

### Message Operations
- **[Fix]** A `Time` given as `vt:` to `set_vt`, `set_vt_batch` and `set_vt_multi`, or as `delay:` to `produce`,
  `produce_batch` and `produce_batch_topic`, is no longer converted to UTC in place: the caller's `Time` keeps its
  offset, and a frozen non-UTC `Time` no longer raises (`FrozenError`, or `PGMQ::Errors::ConnectionError` from
  `set_vt_multi` and inside `transaction`).
- **[Fix]** `read_multi` and `read_multi_with_poll` with a `limit:` no longer read messages they do not return.
  When the queues held more messages than the limit and `qty:` was above 1, the messages past the limit were read
  anyway: hidden for `vt` and with `read_ct` raised, without ever reaching the caller. Now only the returned
  messages are read.

### Documentation
- **[Fix]** The YARD of `PGMQ::Client#transaction` did not say that with `auto_reconnect` (the default) a lost
  connection makes the whole block run once more from `BEGIN`, Ruby code in it included. It now says so, as the README
  does, and asks for a block that is safe to run twice, or `auto_reconnect: false`.
- **[Fix]** Three examples raised or showed output the code cannot produce. The YARD of `PGMQ::Client#create` gave
  `{scale_factor: 0.005, archive: false}` as a `tune_autovacuum:` Hash, which raises `ArgumentError`; it now uses
  `queue_settings:`. The YARD of `#read_grouped_head` compared `msg.enqueued_at` (a String) with a `Time`, which raises
  `ArgumentError`; it now parses it with `Time.parse`. The `#test_routing` outputs in the README and YARD showed
  bindings that do not match the routing key; they now show a match the bindings produce.

## 0.10.0 (2026-11-24)

### Infrastructure
- **[Fix]** The release job installs its gems into `vendor/bundle` instead of the Ruby install, so json 3.x from `Gemfile.lock` does not reach `sigstore-cli 0.2.3` (run outside the bundle by `rubygems/release-gem`), which crashed with it and made the gem go out without a Sigstore attestation. `rubygems/release-gem` is bumped to v1.4.2, which fixes the release wait that failed the job under Ruby 4.0.
- **[Change]** Drop PostgreSQL 14 from CI and the README requirements: PGMQ v1.13.2 supports PostgreSQL 15-18 and no longer rebuilds the `pg14-pgmq` image. PostgreSQL 14 reached end of life on 2026-11-12.

### Documentation
- **[Fix]** The `with_connection` docs said a block that loses its connection still raises
  `PGMQ::Errors::ConnectionError` (README, 0.9.0 entry) and that the retry happens only before any SQL is sent (YARD of
  `PGMQ::Client#with_connection`). With `auto_reconnect: true` (the default), a lost-connection error makes the whole
  block run once more, also after it sent SQL, and a retry that succeeds raises nothing. The README and YARD now say so
  and ask for a block that is safe to run twice, or `auto_reconnect: false`.
- **[Fix]** The README and YARD connection-hash examples passed the hash without braces, so `PGMQ::Client.new` and
  `PGMQ::Connection.new` raised `ArgumentError`. They now wrap the hash in braces. The YARD auto-reconnect example
  passed no connection parameters and raised `PGMQ::Errors::ConfigurationError`; it now passes a connection string.

## 0.9.0 (2026-11-10)

### Producer
- **[Breaking]** `produce_topic` and `produce_batch_topic` raise `PGMQ::Errors::MessageInvalidError` when a message is
  not a String or its headers are neither a String nor `nil`, like `produce` and `produce_batch`. Most such calls
  succeeded before and now raise: non-String messages and headers were stored as JSON (Integer, Float, `true`, `false`
  and Array values) or as NULL (a `nil` message; Hash headers in `produce_topic` with an integer delay), and
  `produce_topic` with an integer delay dropped `false` headers. The other `nil` and Hash cases raised
  `PGMQ::Errors::ConnectionError`.

### Validation
- **[Change]** A contract check allocates its errors Array on the first error only, so valid input allocates one
  object less per validated message in `produce`, `produce_batch`, `produce_topic` and `produce_batch_topic`.
  Until then a `PGMQ::Contractable::Contract` rule gets a frozen empty `errors` Array: a custom rule that appends to it
  raises `FrozenError`.

### Connection Management
- **[Fix]** `PGMQ::Connection#verify_connection!` resets a pooled connection whose status is anything other than
  `PG::CONNECTION_OK` (#217). It reset only `CONNECTION_BAD` before, so a connection left in an intermediate state
  (`CONNECTION_STARTED`, `CONNECTION_MADE`, ...) by a reset or connect interrupted before it completed (a
  `Thread#raise` during `PG::Connection#reset`, a `reset_start` never polled to completion) passed the health check,
  and every call on it, the `auto_reconnect` retry included, raised `PGMQ::Errors::ConnectionError` (`PG::UnableToSend:
  no connection to the server`) until `reload` or a process restart. The next checkout now resets it.
- **[Fix]** `PGMQ::Connection#with_connection` resets a pooled connection when the block raises `PG::ConnectionBad`
  or `PG::UnableToSend`, before the connection goes back to the pool. A connection can pass the checkout health check
  and still fail on the next send; it went back to the pool broken, and with `auto_reconnect: false` (or when it still
  reported `PG::CONNECTION_OK`) every later checkout failed the same way until `reload`. The caller still gets
  `PGMQ::Errors::ConnectionError`. When the reset fails too, the connection is closed: with `auto_reconnect` the next
  checkout resets it; without it, the next operation on it fails once and that failure resets it. Connections returned
  by a callable (e.g. ActiveRecord's raw connection) are not reset or closed.

## 0.8.2 (2026-11-02)

### Queue Naming
- **[Fix]** The `InvalidQueueNameError` message for a too-long queue name states the real limit: "exceeds maximum
  length of 47 characters" (was 48; a 48-character name was already rejected). The README now gives 47 as the maximum
  and no longer calls queue names case-sensitive: names differing only in case share one table (PGMQ lower-cases
  table names) but get separate `pgmq.meta` rows, so use one spelling per queue.

### Documentation
- **[Fix]** The README `wait_for_notify` example said the call returns the notification payload; it returns the
  channel name (`nil` on timeout).

## 0.8.1 (2026-10-30)

### Producer
- **[Fix]** A whole-second `ActiveSupport::Duration` delay (`delay: 5.minutes`) works again in `produce`, `produce_batch`
  and `produce_batch_topic`; 0.8.0 raised `NoMethodError: undefined method 'to_time'`. A fractional one
  (`delay: 1.5.seconds`) now works in all four producers, `produce_topic` included, and stays fractional. A Duration is
  bound as its number of seconds.

### Testing
- **[Feature]** `bin/integrations` runs a spec in a `*_pristine` directory in its own bundle from that directory's
  `Gemfile`. The ActiveSupport delay spec uses it to test with real activesupport, which the main Gemfile does not
  have.

## 0.8.0 (2026-10-25)

### Consumer
- **[Feature]** Add `PGMQ::Consumer`, a minimal single-threaded consumer loop modelled on the rdkafka-ruby simple
  consumer. `PGMQ::Consumer.new(client, queue, vt:, batch_size:, max_poll_seconds:, poll_interval_ms:, on_success:,
  max_attempts:)` wraps an existing client; `#each` long-polls with `read_with_poll`, yields one `PGMQ::Message` at a
  time and deletes (or archives, `on_success: :archive`) it when the block returns. A block exception stops the loop
  and is re-raised without acknowledging the message, so it reappears after `vt` (at-least-once delivery). Messages
  whose `read_ct` exceeds `max_attempts` (requires `batch_size: 1`) are archived without being yielded. `#stop` only
  sets a flag, so it is safe in a signal trap; the loop finishes the messages it already read, then returns.
- **[Feature]** `PGMQ::Consumer` consumes several queues when given an Array of names (`PGMQ::Consumer.new(client,
  %w[orders emails])`), like an rdkafka-ruby consumer subscribed to several topics. It reads them with
  `read_multi_with_poll`, rotating the read order each poll, sets `queue_name` on every yielded message and
  acknowledges each message on its own queue. With `max_attempts`, it reads one message per poll across all queues.

### Metrics
- **[Feature]** `PGMQ::Metrics` exposes `queue_visible_length` (messages whose visibility timeout has passed, PGMQ
  v1.5.0+) and `default_partition_length` (estimated rows in the default partitions of a partitioned queue and its
  archive, PGMQ v1.13.0+; `nil` for non-partitioned queues, non-zero means pg_partman maintenance is failing). Both
  are raw values like the other fields, and `nil` on PGMQ versions that do not return them.

### Queue Management
- **[Feature]** `create_partitioned` accepts `premake:`, the number of partitions pg_partman creates ahead of the
  current one for the queue and archive tables (PGMQ's default is 4). Raise it when writes outrun the pre-made
  partitions and land in the default partition. Requires PGMQ v1.13.0+ when given; without it the SQL call is
  unchanged.

### Documentation
- **[Fix]** YARD examples used a non-existent `msg.payload`; they now use `msg.message`.
- **[Fix]** The README long-polling example now treats the `read_with_poll` result as an Array of messages.
- **[Fix]** The `enable_notify_insert` and `wait_for_notify` docs and the README now say that on PGMQ older than
  v1.13.1, insert notifications never fire for a queue name with uppercase letters (pgmq/pgmq#593). Create queues with
  lower-case names, or use PGMQ v1.13.1+.

### Producer
- **[Fix]** A Float `delay:` in `produce`, `produce_batch`, `produce_topic` and `produce_batch_topic` no longer fails
  with `PGMQ::Errors::ConnectionError` (`invalid input syntax for type integer`). A fractional delay such as `1.5` now
  makes the message visible 1.5 seconds later: it is sent to PGMQ's `timestamptz` overload as `clock_timestamp()`
  plus the delay (PGMQ v1.10.0+), the same way PGMQ handles an integer delay. Integer and `Time` delays are unchanged.
- **[Breaking]** `produce` and `produce_batch` raise `PGMQ::Errors::MessageInvalidError` when a message is not a
  String (including `nil`) or headers are neither a String nor `nil`. Previously a Hash or `nil` was bound as SQL
  NULL, so the call returned a `msg_id` but the message or headers were stored as NULL without an error. Any other
  non-String value now raises too, including Integer, Float, `true` and Array values that were stored as JSON before,
  `false` headers that were dropped, and Hash values on a connection with a query type map
  (`PG::BasicTypeMapForQueries`), which were stored as JSON objects. The error message names the invalid key
  (`message` or `headers`; in a batch `messages.<index>.message` or `messages.<index>.headers`) and the reason, such
  as `must be a JSON String`. Inside `transaction` the error is wrapped in `PGMQ::Errors::ConnectionError` like any
  other error. Serialize payloads to JSON before producing. The check is the new `PGMQ::Contracts::Message`, built on
  `PGMQ::Contractable`, the contract layer extracted from karafka-core (no new dependency).

### Validation
- **[Breaking]** Every argument check now runs through a contract in `PGMQ::Contracts` (`Message`, `Batch`,
  `MultiQueue`, `Consumer`, `Autovacuum`, `Connection`), with the error messages in `config/locales/errors.yml`.
  Client calls raise new validation errors instead of `ArgumentError`, like WaterDrop:
  `PGMQ::Errors::MessageInvalidError` (`produce`, `produce_batch`, `produce_batch_topic`),
  `PGMQ::Errors::MultiQueueInvalidError` (`read_multi`, `read_multi_with_poll`, `pop_multi`, `delete_multi`,
  `archive_multi`, `set_vt_multi`) and `PGMQ::Errors::AutovacuumSettingsInvalidError` (`tune_autovacuum`). They
  inherit from `PGMQ::Errors::BaseError`, not from `ArgumentError`, so `rescue ArgumentError` no longer catches them.
  `PGMQ::Consumer.new`, the connection parameters and the `PGMQ::Connection` reconnectable error settings still raise
  `PGMQ::Errors::ConfigurationError`. The message is now a Hash of each invalid key and its reason, such as
  `queue_names` and `cannot be empty`. The headers length error of `produce_batch` and `produce_batch_topic` no longer
  includes the two lengths. New checks: `produce_batch` and `produce_batch_topic` raise
  `PGMQ::Errors::MessageInvalidError` when messages is not an Array or headers is neither an Array nor `nil` (String
  headers failed in SQL with `PGMQ::Errors::ConnectionError` before), and `tune_autovacuum` checks the queue and
  archive settings before it changes any table (an unknown archive setting raised only after the queue table was
  changed). A setting value that is not numeric raises `PGMQ::Errors::AutovacuumSettingsInvalidError` too, also before
  any table changes (it raised `ArgumentError` from `Float()` or `Integer()` for a String, `TypeError` for other values
  such as `nil` or `true`, so `rescue TypeError` no longer catches it). Two calls that returned without an error now
  raise a validation error: `produce_batch` and `produce_batch_topic` with an empty messages Array and non-empty or
  String headers (they returned `[]`), and `tune_autovacuum` (and `create` with `tune_autovacuum:`) with
  `archive: false` and an unknown or non-numeric archive setting (it ignored the archive settings).

### Transactions
- **[Fix]** The transactional client yielded by `PGMQ::Client#transaction` now raises the new
  `PGMQ::Errors::TransactionError` when used from another thread or fiber, or after the block has returned.
  Previously such calls checked out a different pool connection and committed outside the transaction, so a
  rollback did not undo them (and with `pool_size: 1` they waited for the pool timeout). An unrescued
  `TransactionError` propagates from `#transaction` as is, not wrapped in `PGMQ::Errors::ConnectionError`.

### Testing
- **[Fix]** Transaction tests produce JSON strings instead of Hashes, which were stored as NULL.
- **[Change]** Add `spec/integration/concurrency_overlap_spec.rb`, which proves concurrency by asserting overlapping
  execution intervals (not order or absolute timings): threads and fibers overlap on long polls and `LISTEN` waits,
  the reactor keeps running, a pool of one serializes work, and the transactional client rejects other threads and
  fibers. `ConcurrencyTracker` now uses the monotonic clock, and the fiber long-polling example asserts its result.
- **[Fix]** `FiberSchedulerHelper.with_scheduler` uses `Sync` instead of a top-level `Async`, so a failed assertion
  inside a fiber scheduler integration spec now fails the spec instead of being only logged.

## 0.7.2 (2026-08-31)

### Dependencies
- **[Change]** Loosen the `connection_pool` runtime dependency from `~> 2.4` to `>= 2.4, < 4` so applications can
  upgrade to `connection_pool` 3.x. The gem only uses `ConnectionPool.new(size:, timeout:)`, `#with`, `#shutdown`,
  `#reload`, `#available` and the `TimeoutError` / `PoolShuttingDownError` classes, all of which are unchanged in 3.x
  (the 3.0 breaking change was positional-to-keyword arguments on `#checkout` / `#reap`, which are not used here).
  The lockfile now resolves to 3.0.2 so CI exercises the new major.

## 0.7.1 (2026-07-09)

### Connection Pool
- **[Feature]** Add `PGMQ::Connection#reload` (and `PGMQ::Client#reload`, which delegates to it). It drops every
  connection currently in the pool and lets the pool rebuild fresh ones lazily on the next checkout — unlike `#close`,
  which shuts the pool down permanently. Use it to recover from a connection that libpq still reports as
  `CONNECTION_OK` but is in fact wedged, e.g. after a wall-clock `Timeout.timeout` interrupted a query mid-flight and
  left the socket poisoned so it re-hangs on reuse. `#verify_connection!` cannot catch that case (the connection does
  not report `CONNECTION_BAD`), so the caller must discard it explicitly; `reload` is the safe, pool-wide way to do so.
  Connections it drops are closed. Implemented via `ConnectionPool#reload`.

## 0.7.0 (2026-06-15)

### Queue Naming
- **[Feature]** Add `PGMQ::QueueName`, a module that is now the single source of truth for queue-name rules and
  exposes tiers for deriving valid names from less-trusted input:
  - `PGMQ::QueueName.valid?(name)` / `PGMQ::QueueName.validate!(name)` - the existing strict check (used internally
    by every `PGMQ::Client` operation); `validate!` returns the name when valid and raises
    `PGMQ::Errors::InvalidQueueNameError` otherwise.
  - `PGMQ::QueueName.normalize(name)` - rewrites a name meant to be valid but using friendly separators. Maps
    hyphens, dots, and colons to underscores, strips any *other* invalid character (so `"a@b"` → `"ab"`, not
    `"a_b"`), then validates - e.g. a Turbo Stream channel `"chat:room-7"` → `"chat_room_7"`. Raises if the result
    still can't be valid (empty, or starts with a digit). Colons map to underscores (rather than being stripped) so
    distinct turbo-rails stream names don't collide on one queue.
  - `PGMQ::QueueName.sanitize!(name)` - strips every invalid character then validates; raises
    `InvalidQueueNameError` if nothing valid remains. A SQL-identifier guard for untrusted input: the result is
    always either a name you know is safe or an exception, never a silent substitute.
  - `PGMQ::QueueName.sanitize(name)` - the lenient sibling of `sanitize!`: best-effort coercion that never raises for
    content (lowercases, replaces illegal runs, prefixes leading digits, truncates to the length limit, falls back
    to `"queue"`). Convenient, but distinct inputs can map to the same name, so prefer `sanitize!` for untrusted
    input.

  `PGMQ::Client#validate_queue_name!` now delegates to `PGMQ::QueueName.validate!`; error messages are unchanged.
### Connection Management
- **[Feature]** `PGMQ::Client#with_connection` is now public. Every PGMQ operation already checks
  out a pooled, health-checked connection through this method; exposing it lets callers run
  PostgreSQL statements PGMQ does not wrap (ad-hoc `NOTIFY`/`LISTEN`, advisory locks, custom
  monitoring queries, DDL alongside queue tables) on the same pool instead of standing up a second
  one. The yielded object is the raw `PG::Connection` (no type mapping, no implicit transaction);
  use `client.transaction` when atomicity is required.

### Queue Maintenance
- **[Feature]** Add `list_notify_insert_throttles` — returns an array of `PGMQ::NotifyThrottle`
  objects (one per queue with NOTIFY enabled), each carrying `queue_name`, `throttle_interval_ms`,
  and `last_notified_at`. Useful for auditing notification configuration across all queues.
  Requires PGMQ v1.11.0+.
- **[Feature]** Add `update_notify_insert(queue_name, throttle_interval_ms:)` — updates the NOTIFY
  throttle interval on an already-enabled trigger without having to disable and re-enable it.
  Requires PGMQ v1.11.0+.
- **[Feature]** Add `wait_for_notify(queue_name, timeout: nil)` — thin wrapper around PostgreSQL `LISTEN/NOTIFY`
  for event-driven message consumption. Blocks until the queue's NOTIFY channel (`pgmq.q_<queue>.INSERT`) fires or the
  timeout expires, then issues `UNLISTEN` and returns the connection to the pool. Unlike `read_with_poll`, which
  holds a connection open inside a PL/pgSQL loop for the full poll window, `wait_for_notify` releases the
  connection the moment the notification arrives — more efficient under low message rates. Requires
  `enable_notify_insert` to be called first to attach the server-side trigger.
- **[Feature]** Add `convert_archive_partitioned(queue_name, partition_interval:, retention_interval:,
  leading_partition:)` - converts a standard queue's archive table to a pg_partman-managed partitioned table.
  Provides a migration path for queues originally created with `create` or `create_unlogged` whose archive tables
  have grown large enough to benefit from partitioning. Idempotent: returns without error if the archive table is
  already partitioned or does not exist. Requires the `pg_partman` PostgreSQL extension.

### Queue Management
- **[Feature]** Add `create_fifo_index(queue_name)` - creates the FIFO index on a queue's underlying table required
  for correct ordering and acceptable performance with grouped read operations (`read_grouped`, `read_grouped_rr`,
  `read_grouped_head`). The operation is idempotent.
- **[Feature]** Add `create_fifo_indexes_all` - convenience wrapper that creates FIFO indexes on every queue
  registered in `pgmq.meta`. Useful for one-time migrations when adding grouped reads to an existing deployment.
- **[Feature]** Add `tune_autovacuum(queue_name, queue_settings:, archive:, archive_settings:)` - sets per-table
  autovacuum and storage parameters on a queue's tables (`pgmq.q_<name>` and, unless `archive: false`,
  `pgmq.a_<name>`) via `ALTER TABLE`. PGMQ tables churn under constant insert/update/delete (every read UPDATEs
  `vt`/`read_ct`/`last_read_at`), so PostgreSQL's defaults (`autovacuum_vacuum_scale_factor` 0.2, `fillfactor` 100)
  let dead tuples and index/page bloat accumulate before autovacuum runs. The tuned defaults set, on the queue
  table: `autovacuum_vacuum_scale_factor 0.01`, `autovacuum_vacuum_threshold 50`, `autovacuum_vacuum_cost_delay 2`,
  `autovacuum_analyze_scale_factor 0.05`, and `fillfactor 70` (the indexed per-read UPDATE is not HOT-eligible, so
  page headroom helps); and on the archive table the same minus `fillfactor` (append-only) with `cost_delay 5`.
  Pass `queue_settings:`/`archive_settings:` Hashes to override individual parameters (merged onto the defaults).
  Parameter names are allow-listed and values coerced (`Float`/`Integer`); the table name is quoted (`quote_ident`)
  and lower-cased to match PGMQ's table naming. Opt-in: the gem does not change storage parameters unless asked.
- **[Feature]** `create`, `create_unlogged`, and `create_partitioned` accept a `tune_autovacuum:` keyword. Pass
  `true` to apply the tuned defaults to the new queue's tables, or a Hash of the `tune_autovacuum` keyword options.
  Defaults to `false` (no change), preserving the thin-wrapper behaviour.

### Message Operations
- **[Enhancement]** Add Ruby warning category opt-in to test helpers
- **[Feature]** Add `read_grouped_head(queue_name, vt:, qty:)` - reads exactly one message (the
  oldest visible) from each distinct FIFO group, up to `qty` groups. Groups are identified by the
  `x-pgmq-group` key in message headers (set via `headers:` on `produce`); messages without that
  header all share one implicit default group. Unlike `read_grouped` (which groups by the first
  payload key and drains one group fully before moving on), `read_grouped_head` surfaces the
  leading edge of every group in a single call - ideal for detecting head-of-line stalls or
  building per-group progress dashboards. Requires PGMQ v1.11.1+.
- **[Feature]** Add SQS-style grouped reading:
  - `read_grouped(queue_name, vt:, qty:)` - reads messages grouped by the first JSON key,
    filling the batch from the oldest group first (throughput-optimised). Contrast with
    `read_grouped_rr` which interleaves groups fairly.
  - `read_grouped_with_poll(queue_name, vt:, qty:, max_poll_seconds:, poll_interval_ms:)` -
    same strategy with long-polling support.

  Use `read_grouped` when maximising throughput matters more than fairness across groups
  (e.g. a single tenant has a burst of work). Use `read_grouped_rr` when you need to
  prevent any one group from monopolising workers.
- **[Feature]** `produce`, `produce_batch`, and `produce_batch_topic` now accept an absolute `Time`
  object for the `delay:` parameter in addition to an integer number of seconds. This mirrors the
  existing `set_vt` behaviour and maps to the `timestamptz` overloads added in PGMQ v1.10.0.
  Pass `delay: Time.now + 3600` to schedule a message to become visible at a specific wall-clock
  time. Note: `produce_topic` does not support `Time` delay because the upstream `pgmq.send_topic`
  SQL function does not yet have a `timestamptz` overload.

## 0.6.2 (2026-05-08)

### Connection Management
- **[Feature]** Add class-level configuration for extending reconnectable error detection. `PGMQ::Connection.reconnectable_error_patterns` accepts additional `String` or `Regexp` patterns (strings matched as case-insensitive substrings; regexps against the original message). `PGMQ::Connection.reconnectable_error_classes` accepts additional `Exception` subclasses. This allows users to adapt to new pg gem / PostgreSQL / pooler disconnect signatures without waiting for a gem release.
- **[Fix]** `PGMQ::Connection#connection_lost_error?` now detects SSL-layer teardown errors (`"PQconsumeInput() SSL error: unexpected eof while reading"`, `"SSL SYSCALL error: EOF detected"`). Observed in production behind a managed Postgres pooler: an idle connection torn down at the SSL layer caused the next enqueue to raise `PGMQ::Errors::ConnectionError` without triggering `with_connection`'s single-retry path, because the message didn't match any of the existing substrings.
- **[Fix]** `PGMQ::Connection#connection_lost_error?` now also matches by class (`PG::ConnectionBad`, `PG::UnableToSend`) in addition to message substrings. These are dedicated connection-failure classes libpq raises when the socket is dead; class-matching catches future OS/pooler/TLS message variants without waiting for them to hit production.

## 0.6.1 (2026-04-16)

### Connection Management
- **[Fix]** `PGMQ::Connection#verify_connection!` now also resets connections whose status is `PG::CONNECTION_BAD`. Previously it only checked `conn.finished?`, which misses connections closed server-side by the database or an intermediate pooler (PgBouncer `server_idle_timeout` / `client_idle_timeout`, admin kill, TCP RST). A pooled connection with a dead socket would survive `verify_connection!` and fail on the next operation with `PQsocket() can't get socket descriptor`.
- **[Fix]** `PGMQ::Connection#connection_lost_error?` now recognises `"PQsocket() can't get socket descriptor"` (plus `"connection is closed"` / `"connection has been closed"`). This is the exact error the `pg` gem raises from its C extension when the cached libpq socket FD is gone. Without the match, the `auto_reconnect` retry path in `with_connection` skipped this error and producers failed on the first call following a server-side close.

## 0.6.0 (2026-04-02)

### Breaking Changes
- **[Breaking]** Drop Ruby 3.2 support. Minimum required Ruby version is now 3.3.0.

### Connection Management
- **[Breaking]** Detect shared `PG::Connection` across pool slots at creation time. When a callable connection factory returns the same `PG::Connection` object to multiple pool slots, concurrent threads corrupt libpq's internal state, causing nil `PG::Result` (`NoMethodError: undefined method 'ntuples' for nil`), segfaults, or wrong data. The pool now tracks connection identity via `ObjectSpace::WeakKeyMap` and raises `PGMQ::Errors::ConfigurationError` immediately with a descriptive error message. WeakKeyMap entries are automatically cleaned up when connections are GC'd. **This change is breaking for configurations that intentionally share a single `PG::Connection` across multiple pool slots. Users must ensure their callable returns a distinct `PG::Connection` per pool slot or configure `pool_size: 1` when reusing a single shared connection.**

### Infrastructure
- **[Change]** Migrate test framework from RSpec to Minitest/Spec with Mocha for mocking, aligning with the broader Karafka ecosystem conventions.
- **[Change]** Replace `rubocop-rspec` with `rubocop-minitest` for test linting.
- **[Change]** Add `bin/integrations` runner script that centralizes integration spec execution. Specs no longer need `require_relative "support/example_helper"` - the runner injects it via `-r` flag. Run all specs with `bin/integrations` or specific ones with `bin/integrations spec/integration/foo_spec.rb`.

## 0.5.0 (2026-02-24)

### Breaking Changes
- **[Breaking]** Remove `detach_archive(queue_name)` method. PGMQ 2.0 no longer requires archive table detachment as archive tables are no longer member objects. The server-side function was already a no-op in PGMQ 2.0+.
- **[Breaking]** Rename `vt_offset:` parameter to `vt:` in `set_vt`, `set_vt_batch`, and `set_vt_multi` methods. The `vt:` parameter now accepts either an integer offset (seconds from now) or an absolute `Time` object for PGMQ v1.11.0+.

### PGMQ v1.11.0 Features
- **[Feature]** Add `last_read_at` field to `PGMQ::Message`. Returns the timestamp of the last read operation for the message, or nil if the message has never been read. This enables tracking when messages were last accessed (PGMQ v1.8.1+).
- **[Feature]** Add Grouped Round-Robin reading for fair message processing:
  - `read_grouped_rr(queue_name, vt:, qty:)` - Read messages in round-robin order across groups
  - `read_grouped_rr_with_poll(queue_name, vt:, qty:, max_poll_seconds:, poll_interval_ms:)` - With long-polling

  Messages are grouped by the first key in their JSON payload. This ensures fair processing
  when multiple entities (users, orders, etc.) have messages in the queue, preventing any
  single entity from monopolizing workers.
- **[Feature]** Add Topic Routing support (AMQP-like patterns). New methods in `PGMQ::Client`:
  - `bind_topic(pattern, queue_name)` - Bind a topic pattern to a queue
  - `unbind_topic(pattern, queue_name)` - Remove a topic binding
  - `produce_topic(routing_key, message, headers:, delay:)` - Send message via routing key
  - `produce_batch_topic(routing_key, messages, headers:, delay:)` - Batch send via routing key
  - `list_topic_bindings(queue_name:)` - List all topic bindings
  - `test_routing(routing_key)` - Test which queues a routing key matches
  - `validate_routing_key(routing_key)` - Validate a routing key
  - `validate_topic_pattern(pattern)` - Validate a topic pattern

  Topic patterns support wildcards: `*` (single word) and `#` (zero or more words).
  Requires PGMQ v1.11.0+.

### Testing
- **[Feature]** Add Fiber Scheduler integration tests demonstrating compatibility with Ruby's Fiber Scheduler API and the `async` gem for concurrent I/O operations.

### Infrastructure
- **[Fix]** Update docker-compose.yml volume mount for PostgreSQL 18+ compatibility.
- **[Change]** Replace Coditsu with StandardRB for code linting. This provides faster, more consistent linting using the community Ruby Style Guide.

## 0.4.0 (2025-12-26)

### Breaking Changes
- **[Breaking]** Rename `send` to `produce` and `send_batch` to `produce_batch`. This avoids shadowing Ruby's built-in `Object#send` method which caused confusion and required workarounds (e.g., using `__send__`). The new names also align better with the producer/consumer terminology used in message queue systems.

### Queue Management
- [Enhancement] `create`, `create_partitioned`, and `create_unlogged` now return `true` if the queue was newly created, `false` if it already existed. This provides clearer feedback and aligns with the Rust PGMQ client behavior.

### Message Operations
- **[Feature]** Add `headers:` parameter to `produce(queue_name, message, headers:, delay:)` for message metadata (routing, tracing, correlation IDs).
- **[Feature]** Add `headers:` parameter to `produce_batch(queue_name, messages, headers:, delay:)` for batch message metadata.
- **[Feature]** Introduce `pop_batch(queue_name, qty)` for atomic batch pop (read + delete) operations.
- **[Feature]** Introduce `set_vt_batch(queue_name, msg_ids, vt_offset:)` for batch visibility timeout updates.
- **[Feature]** Introduce `set_vt_multi(updates_hash, vt_offset:)` for updating visibility timeouts across multiple queues atomically.

### Notifications
- **[Feature]** Introduce `enable_notify_insert(queue_name, throttle_interval_ms:)` for PostgreSQL LISTEN/NOTIFY support.
- **[Feature]** Introduce `disable_notify_insert(queue_name)` to disable notifications.

### Compatibility
- [Enhancement] Add Ruby 4.0.0 support with full CI testing.

## 0.3.0 (2025-11-14)

Initial release of pgmq-ruby - a low-level Ruby client for PGMQ (PostgreSQL Message Queue).

**Architecture Philosophy**: This library follows the rdkafka-ruby/Karafka pattern, providing a thin transport layer with direct 1:1 wrappers for PGMQ SQL functions. High-level features (instrumentation, job processing, Rails ActiveJob, retry strategies) belong in the planned `pgmq-framework` gem.

### Queue Management
- **[Feature]** Introduce `create(queue_name)` for standard queue creation.
- **[Feature]** Introduce `create_partitioned(queue_name, partition_interval:, retention_interval:)` for partitioned queues.
- **[Feature]** Introduce `create_unlogged(queue_name)` for high-throughput unlogged queues.
- **[Feature]** Introduce `drop_queue(queue_name)` for queue removal.
- **[Feature]** Introduce `list_queues` to retrieve all queue metadata.
- **[Feature]** Introduce `detach_archive(queue_name)` for archive table detachment.
- [Enhancement] Add queue name validation (48-char max, PostgreSQL identifier rules).

### Message Operations
- **[Feature]** Introduce `send(queue_name, message, delay:)` for single message publishing.
- **[Feature]** Introduce `send_batch(queue_name, messages)` for batch publishing.
- **[Feature]** Introduce `read(queue_name, vt:)` for single message consumption.
- **[Feature]** Introduce `read_batch(queue_name, vt:, qty:)` for batch consumption.
- **[Feature]** Introduce `read_with_poll(queue_name, vt:, max_poll_seconds:, poll_interval_ms:)` for long-polling.
- **[Feature]** Introduce `pop(queue_name)` for atomic read+delete operations.
- **[Feature]** Introduce `delete(queue_name, msg_id)` and `delete_batch(queue_name, msg_ids)` for message deletion.
- **[Feature]** Introduce `archive(queue_name, msg_id)` and `archive_batch(queue_name, msg_ids)` for message archival.
- **[Feature]** Introduce `purge_queue(queue_name)` for removing all messages.
- **[Feature]** Introduce `set_vt(queue_name, msg_id, vt:)` for visibility timeout updates.

### Multi-Queue Operations
- **[Feature]** Introduce `read_multi(queue_names, vt:, qty:, limit:)` for reading from multiple queues in single SQL query.
- **[Feature]** Introduce `read_multi_with_poll(queue_names, vt:, max_poll_seconds:, poll_interval_ms:)` for long-polling multiple queues.
- **[Feature]** Introduce `pop_multi(queue_names)` for atomic read+delete from first available queue.
- **[Feature]** Introduce `delete_multi(queue_to_msg_ids_hash)` for transactional bulk delete across queues.
- **[Feature]** Introduce `archive_multi(queue_to_msg_ids_hash)` for transactional bulk archive across queues.
- [Enhancement] All multi-queue operations use single database connection for efficiency.
- [Enhancement] Support for up to 50 queues per operation with automatic validation.
- [Enhancement] Queue name returned with each message for source tracking.

### Conditional JSONB Filtering
- **[Feature]** Introduce server-side message filtering using PostgreSQL's JSONB containment operator (`@>`).
- **[Feature]** Add `conditional:` parameter to `read()`, `read_batch()`, and `read_with_poll()` methods.
- [Enhancement] Support for filtering by single or multiple conditions with AND logic.
- [Enhancement] Support for nested JSON property filtering.
- [Enhancement] Filtering happens in PostgreSQL before returning results.

### Transaction Support
- **[Feature]** Introduce PostgreSQL transaction support via `client.transaction do |txn|` block.
- [Enhancement] Automatic rollback on errors for queue operations.
- [Enhancement] Enable atomic multi-queue coordination and exactly-once processing patterns.

### Monitoring & Metrics
- **[Feature]** Introduce `metrics(queue_name)` for queue statistics.
- **[Feature]** Introduce `metrics_all` for all queue statistics.
- **[Feature]** Introduce `stats()` for connection pool statistics.

### Connection Management
- **[Feature]** Introduce thread-safe connection pooling using `connection_pool` gem.
- **[Feature]** Support multiple connection strategies (string, hash, ENV variables, callables, direct injection).
- **[Feature]** Add configurable pool size (default: 5) and timeout (default: 5 seconds).
- **[Feature]** Add `auto_reconnect` option (default: true) for automatic connection recovery.
- [Enhancement] Connection health checks before use.
- [Enhancement] Full Fiber scheduler compatibility (Ruby 3.0+).
- [Enhancement] Proper handling of stale/closed connections with automatic reset.
- [Enhancement] Clear error messages for connection pool timeout.

### Rails Integration
- [Enhancement] Seamless ActiveRecord connection reuse via proc/lambda.
- [Enhancement] Zero additional database connections when using Rails connection pool.

### Serialization
- **[Feature]** Introduce pluggable serializer system.
- **[Feature]** Provide JSON serializer (default).
- **[Feature]** Support custom serializers via `PGMQ::Serializers::Base`.

### Error Handling
- **[Feature]** Introduce comprehensive error hierarchy with specific error classes for different failure modes.

### Value Objects
- **[Feature]** Introduce `PGMQ::Message` with msg_id, read_ct, enqueued_at, vt, payload.
- **[Feature]** Introduce `PGMQ::Metrics` for queue statistics.
- **[Feature]** Introduce `PGMQ::QueueMetadata` for queue information.

### Testing & Quality
- [Enhancement] 97.19% code coverage with 201 tests.
- [Enhancement] Comprehensive integration and unit test suites.
- [Enhancement] GitHub Actions CI/CD with matrix testing (Ruby 3.2-3.5, PostgreSQL 14-18).
- [Enhancement] Docker Compose setup for development.

### Security
- [Enhancement] Parameterized queries for all SQL operations preventing SQL injection.

### Documentation
- [Enhancement] Comprehensive README with quick start, API reference, and examples.
- [Enhancement] DEVELOPMENT.md for contributors.
- [Enhancement] Example scripts demonstrating all features.

### Dependencies
- Ruby >= 3.3.0
- PostgreSQL >= 14 with PGMQ extension
- `pg` gem (~> 1.5)
- `connection_pool` gem (~> 2.4)
- `zeitwerk` gem (~> 2.6)
