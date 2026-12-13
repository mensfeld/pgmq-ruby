# frozen_string_literal: true

module PGMQ
  # Low-level client for interacting with PGMQ (Postgres Message Queue)
  #
  # This is a thin wrapper around PGMQ SQL functions. For higher-level abstractions (job processing, retries, Rails
  # integration), use pgmq-framework.
  #
  # @example Basic usage
  #   client = PGMQ::Client.new({
  #     host: 'localhost',
  #     dbname: 'mydb',
  #     user: 'postgres',
  #     password: 'postgres'
  #   })
  #   client.create('my_queue')
  #   msg_id = client.produce('my_queue', '{"data":"value"}')
  #   msg = client.read('my_queue', vt: 30)
  #   client.delete('my_queue', msg.msg_id)
  #
  # @example With Rails/ActiveRecord (reuses Rails connection pool)
  #   client = PGMQ::Client.new(-> { ActiveRecord::Base.connection.raw_connection })
  #
  # @example With connection string
  #   client = PGMQ::Client.new('postgres://localhost/mydb')
  class Client
    # Validates message and headers types before they are bound
    MESSAGE_CONTRACT = Contracts::Message.new

    # Validates the messages and headers arrays of a batch
    BATCH_CONTRACT = Contracts::Batch.new

    # Validates the arguments of multi-queue operations
    MULTI_QUEUE_CONTRACT = Contracts::MultiQueue.new

    private_constant :MESSAGE_CONTRACT, :BATCH_CONTRACT, :MULTI_QUEUE_CONTRACT

    # Include functional modules (order matters for discoverability)
    include Transaction          # Transaction support (already existed)
    include QueueManagement      # Queue lifecycle (create, drop, list)
    include Producer             # Message producing operations
    include Consumer             # Single-queue reading operations
    include MultiQueue           # Multi-queue operations
    include MessageLifecycle     # Message state transitions (pop, delete, archive)
    include Maintenance          # Queue maintenance (purge, notifications)
    include Metrics              # Monitoring and metrics
    include Topics               # Topic routing (AMQP-like patterns, PGMQ v1.11.0+)
    include Autovacuum           # Autovacuum tuning for queue/archive tables

    # Default visibility timeout in seconds
    DEFAULT_VT = 30

    # @return [PGMQ::Connection] the connection manager
    attr_reader :connection

    # Creates a new PGMQ client
    #
    # @param conn_params [String, Hash, Proc, PGMQ::Connection, nil] connection parameters
    # @param pool_size [Integer] connection pool size
    # @param pool_timeout [Integer] connection pool timeout in seconds
    # @param auto_reconnect [Boolean] automatically reconnect on connection errors (default: true)
    #
    # @example Connection string
    #   client = PGMQ::Client.new('postgres://user:pass@localhost/db')
    #
    # @example Connection hash
    #   client = PGMQ::Client.new({ host: 'localhost', dbname: 'mydb', user: 'postgres' })
    #
    # @example Inject existing connection (for Rails)
    #   client = PGMQ::Client.new(-> { ActiveRecord::Base.connection.raw_connection })
    #
    # @example Disable auto-reconnect
    #   client = PGMQ::Client.new('postgres://user:pass@localhost/db', auto_reconnect: false)
    def initialize(
      conn_params = nil,
      pool_size: Connection::DEFAULT_POOL_SIZE,
      pool_timeout: Connection::DEFAULT_POOL_TIMEOUT,
      auto_reconnect: true
    )
      @connection = if conn_params.is_a?(Connection)
        conn_params
      else
        Connection.new(
          conn_params,
          pool_size: pool_size,
          pool_timeout: pool_timeout,
          auto_reconnect: auto_reconnect
        )
      end
    end

    # Closes all connections in the pool (connections from a callable are only let go, not closed)
    # @return [void]
    def close
      @connection.close
    end

    # Drops every pooled connection and rebuilds lazily on the next checkout, leaving the pool usable (unlike {#close}).
    # Use it to discard a connection that reports +CONNECTION_OK+ but is actually wedged - e.g. after a wall-clock
    # timeout interrupted a query mid-flight and left the socket poisoned so it would re-hang on reuse. See
    # {PGMQ::Connection#reload}. Connections from a callable are let go without being closed.
    #
    # @return [void]
    def reload
      @connection.reload
    end

    # Returns connection pool statistics
    #
    # @return [Hash] statistics about the connection pool
    # @example
    #   stats = client.stats
    #   # => { size: 5, available: 3 }
    def stats
      @connection.stats
    end

    # Checks out a pooled connection and yields the raw +PG::Connection+ for arbitrary SQL.
    #
    # All PGMQ operations run through this method internally, so it carries the same guarantees: a connection is taken
    # from the pool, health-checked when +auto_reconnect+ is enabled, and returned to the pool when the block exits.
    # With +auto_reconnect+ (the default), a lost-connection error makes the whole block run once more, on whichever
    # connection the pool hands out next, also when the block already sent SQL: keep the block safe to run twice (see
    # {PGMQ::Connection#with_connection}). A PGMQ call made through this client inside the block, on the same thread or
    # fiber, reuses its connection and never runs again on its own (a nested checkout, see
    # {PGMQ::Connection#with_connection}); calls from another thread, fiber or client take checkouts of their own.
    #
    # Exposed so callers can issue PostgreSQL statements PGMQ does not wrap without standing up a second pool: ad-hoc
    # +NOTIFY+, +LISTEN+, advisory locks, custom monitoring queries, or DDL that lives alongside your queue tables.
    # Reusing the PGMQ pool keeps connection accounting in one place.
    #
    # @yield [PG::Connection] a pooled, health-checked database connection
    # @return [Object] the return value of the block
    # @raise [PGMQ::Errors::ConnectionError] if the block raises any `PG::Error` (the original is in `#cause`) and it is
    #   not retried or the retry fails too, or a connection cannot be obtained
    #
    # @example Fire a custom NOTIFY on the PGMQ pool
    #   client.with_connection do |conn|
    #     conn.exec_params("SELECT pg_notify($1, $2)", ["my_channel", payload])
    #   end
    #
    # @example Run a query PGMQ does not wrap
    #   depth = client.with_connection do |conn|
    #     conn.exec("SELECT count(*) FROM pgmq.q_orders")[0]["count"].to_i
    #   end
    #
    # @note You receive the raw +PG::Connection+. PGMQ performs no type mapping (results come back as strings) and does
    #   not wrap your statement in a transaction. Use {#transaction} when you need atomicity.
    #
    # @note Do not retain or use the yielded connection outside the block. Once the block returns, the connection
    #   goes back to the pool and another thread may check it out; +PG::Connection+ is not thread-safe, so using it
    #   after the block can corrupt libpq state (nil results, wrong data, segfaults).
    #
    # @note The connection is returned to the pool *without* resetting session state. Anything session-scoped you
    #   create - +LISTEN+, +SET+, a session-level advisory lock (+pg_advisory_lock+), a prepared statement, a temp
    #   table - survives check-in and leaks to the next pool user. Undo it before the block exits (+UNLISTEN+,
    #   +RESET+, +pg_advisory_unlock+, etc.). For LISTEN/NOTIFY consumption, prefer {#wait_for_notify}, which manages
    #   +LISTEN+/+UNLISTEN+ for you.
    def with_connection(&)
      @connection.with_connection(&)
    end

    private

    # Validates a queue name
    #
    # Delegates to {PGMQ::QueueName.validate!}, the single source of truth for queue-name rules. See
    # {PGMQ::QueueName} for the +normalize+ and +sanitize+ helpers if you need to derive a valid name from
    # friendlier or untrusted input before calling a queue operation.
    #
    # @param queue_name [String] queue name to validate
    # @return [void]
    # @raise [PGMQ::Errors::InvalidQueueNameError] if name is invalid
    def validate_queue_name!(queue_name)
      QueueName.validate!(queue_name)
      nil
    end

    # Validates a batch of messages and their headers before they are bound
    #
    # @param messages [Array<String>] message payloads as JSON strings
    # @param headers [Array<String, nil>, nil] headers as JSON strings, one per message
    # @return [void]
    # @raise [PGMQ::Errors::MessageInvalidError] if messages is not an Array, headers is neither an Array nor nil,
    #   headers length doesn't match messages length, a message is not a String, or a header is neither a String nor
    #   nil
    def validate_messages!(messages, headers)
      BATCH_CONTRACT.validate!({ messages: messages, headers: headers }, Errors::MessageInvalidError)

      messages.each_with_index do |message, index|
        MESSAGE_CONTRACT.validate!(
          { message: message, headers: headers && headers[index] },
          Errors::MessageInvalidError,
          scope: ["messages", index]
        )
      end

      nil
    end

    # Builds the SQL argument and bind value for a +delay:+ given in seconds or as an absolute Time
    #
    # PostgreSQL rejects a Float such as +1.5+ for an +integer+ bind, so a non-Integer Numeric is passed to the
    # +timestamptz+ overload as +clock_timestamp()+ plus the delay. This is how PGMQ itself turns an integer delay
    # into a visibility time, so the database clock is used in both cases.
    #
    # +ActiveSupport::Duration+ (+5.minutes+) answers +is_a?+ for its value but is not a Numeric, so
    # +Integer === 5.minutes+ is false and it reaches the last branch. It is converted there to a plain number, which
    # keeps the +is_a?+ calls off the path of a plain Integer or Float.
    #
    # @param delay [Numeric, ActiveSupport::Duration, Time] delay in seconds or an absolute Time
    # @param index [Integer] position of the delay bind parameter in the query
    # @return [Array(String, Object)] SQL argument and its bind value
    def delay_argument(delay, index)
      case delay
      when Integer
        ["$#{index}::integer", delay]
      when Numeric
        ["clock_timestamp() + make_interval(secs => $#{index}::double precision)", delay.to_f]
      else
        return delay_argument(delay.is_a?(Integer) ? delay.to_i : delay.to_f, index) if delay.is_a?(Numeric)

        ["$#{index}::timestamptz", utc_iso8601(delay.to_time)]
      end
    end

    # Formats a Time as an ISO 8601 UTC timestamp for a +timestamptz+ bind, without changing the given Time
    #
    # +iso8601+ in the Time's own offset would drop the seconds of an offset such as +01:24:30, so a non-UTC Time is
    # converted on a copy. A UTC Time is formatted as it is, which saves the copy.
    #
    # @param time [Time] the time to format
    # @return [String] the time in UTC with microseconds
    def utc_iso8601(time)
      (time.utc? ? time : time.getutc).iso8601(6)
    end
  end
end
