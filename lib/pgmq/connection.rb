# frozen_string_literal: true

require "pg"
require "connection_pool"

module PGMQ
  # Manages database connections for PGMQ
  #
  # Supports multiple connection strategies:
  # - Connection strings
  # - Hash of connection parameters
  # - Callable objects (for Rails ActiveRecord integration)
  #
  # @example With connection string
  #   conn = PGMQ::Connection.new("postgres://localhost/mydb")
  #
  # @example With connection hash
  #   conn = PGMQ::Connection.new({ host: 'localhost', dbname: 'mydb' })
  #
  # @example With Rails ActiveRecord (reuses Rails connection pool)
  #   conn = PGMQ::Connection.new(-> { ActiveRecord::Base.connection.raw_connection })
  class Connection
    # Default connection pool size
    DEFAULT_POOL_SIZE = 5

    # Default connection pool timeout in seconds
    DEFAULT_POOL_TIMEOUT = 5

    # Thread.handle_interrupt mask that defers async interrupts, frozen once so a checkout allocates none
    DEFER_INTERRUPTS = { Exception => :never }.freeze

    # Thread.handle_interrupt mask that delivers async interrupts at once, for the block itself
    ALLOW_INTERRUPTS = { Exception => :immediate }.freeze

    private_constant :DEFER_INTERRUPTS, :ALLOW_INTERRUPTS

    # Validates the connection configuration
    CONTRACT = Contracts::Connection.new

    private_constant :CONTRACT

    class << self
      # Additional error message patterns (String or Regexp) that mean the connection is dead. With +auto_reconnect+, a
      # match makes {PGMQ::Connection#with_connection} run its block once more. Strings are matched as case-insensitive
      # substrings; Regexps match the original message. The built-in LOST_CONNECTION_MESSAGES are always checked first -
      # this list is appended to them.
      #
      # Thread-safe: reads are lock-free (frozen array swap); writes should be done at boot time before forking workers.
      #
      # @return [Array<String, Regexp>]
      # @example
      #   PGMQ::Connection.reconnectable_error_patterns = [
      #     "connection reset by peer",
      #     /\Abroken pipe\b/i
      #   ]
      attr_reader :reconnectable_error_patterns

      # Additional exception classes that mean the connection is dead. `PG::ConnectionBad` and `PG::UnableToSend` are
      # always matched - this list is appended to them. Subclasses also match.
      #
      # Thread-safe: reads are lock-free; writes should be done at boot time.
      #
      # @return [Array<Class>]
      # @example
      #   PGMQ::Connection.reconnectable_error_classes = [PG::ConnectionFailure]
      attr_reader :reconnectable_error_classes

      # Replaces the extra reconnectable error patterns.
      #
      # @param patterns [Array<String, Regexp>]
      # @raise [PGMQ::Errors::ConfigurationError] if any element is invalid
      def reconnectable_error_patterns=(patterns)
        CONTRACT.validate!({ reconnectable_error_patterns: patterns }, Errors::ConfigurationError)

        @reconnectable_error_patterns = normalize_patterns(patterns)
      end

      # Replaces the extra reconnectable error classes.
      #
      # @param classes [Array<Class>]
      # @raise [PGMQ::Errors::ConfigurationError] if any element is invalid
      def reconnectable_error_classes=(classes)
        CONTRACT.validate!({ reconnectable_error_classes: classes }, Errors::ConfigurationError)

        @reconnectable_error_classes = Array(classes).dup.freeze
      end

      private

      # Normalizes user-supplied reconnectable error patterns.
      #
      # Strings are downcased once at configuration time so the hot path (`connection_lost_error?`) only does substring
      # checks. Regexps are passed through unchanged.
      #
      # @param patterns [Array<String, Regexp>, String, Regexp, nil]
      # @return [Array<String, Regexp>]
      def normalize_patterns(patterns)
        Array(patterns).map { |pattern| pattern.is_a?(String) ? pattern.downcase : pattern }.freeze
      end
    end

    class << self
      # Registers a connection manager, so a forked child finds the connections it inherited
      #
      # @api private
      # @param connection [PGMQ::Connection]
      # @return [void]
      def track(connection)
        @instances[connection] = true
      end

      # Runs in every forked child before it runs any code of its own. Each connection manager drops the connections
      # it inherited, without closing them: the child shares their sockets with the parent, and a close there (or the
      # garbage collector's) would end the parent's sessions. The child's next checkout opens a connection of its own.
      #
      # @api private
      # @return [void]
      def after_fork
        @instances.keys.each { |connection| connection.__send__(:discard_inherited_connections) }
      end
    end

    # Every connection manager, held weakly so the registry keeps none of them alive. No lock: each WeakMap call is one
    # C call under the GVL, and {.after_fork} runs where a lock cannot be taken (a fork from a trap handler)
    @instances = ObjectSpace::WeakMap.new

    # Runs {.after_fork} in the child of every fork (Kernel#fork, Process.fork, IO.popen("-")), the way connection_pool
    # hooks its own
    module ForkTracker
      # @return [Integer, nil] the child's pid in the parent, 0 in the child
      def _fork
        pid = super
        PGMQ::Connection.after_fork if pid.zero?
        pid
      end
    end

    private_constant :ForkTracker

    Process.singleton_class.prepend(ForkTracker) if Process.respond_to?(:_fork)

    # Initialize class-level defaults (empty frozen arrays, users replace them at boot via the setters)
    @reconnectable_error_patterns = [].freeze
    @reconnectable_error_classes = [].freeze

    # @return [ConnectionPool] the connection pool
    attr_reader :pool

    # Creates a new connection manager
    #
    # @param conn_params [String, Hash, Proc] connection parameters or callable
    # @param pool_size [Integer] size of the connection pool
    # @param pool_timeout [Integer] connection pool timeout in seconds
    # @param auto_reconnect [Boolean] automatically reconnect on connection errors
    # @raise [PGMQ::Errors::ConfigurationError] if conn_params is nil or invalid
    def initialize(
      conn_params,
      pool_size: DEFAULT_POOL_SIZE,
      pool_timeout: DEFAULT_POOL_TIMEOUT,
      auto_reconnect: true
    )
      CONTRACT.validate!({ conn_params: conn_params }, Errors::ConfigurationError)

      @conn_params = normalize_connection_params(conn_params)
      @pool_size = pool_size
      @pool_timeout = pool_timeout
      @auto_reconnect = auto_reconnect
      # A callable hands us connections it may share with its owner (e.g. ActiveRecord's raw connection), so we never
      # reset or close them after a failure; only connections we open ourselves are reset.
      @owns_connections = !conn_params.respond_to?(:call)
      # Every PG::Connection the pool has opened or been handed, held weakly: a callable must not return one twice, and
      # a forked child detaches each from the socket it shares with the parent
      @connections = ObjectSpace::WeakMap.new
      @connections_mutex = Mutex.new
      @closed = false
      @pool = create_pool
      # Fiber-local key (Thread#[] is fiber-local) marking that the current fiber holds an outermost checkout, the
      # same scope as the pool's own re-entrant checkout
      @checkout_key = :"pgmq_checkout_#{object_id}"
      # Fiber-local key holding the first run's error while the outermost checkout runs its block again
      @first_error_key = :"pgmq_first_error_#{object_id}"
      Connection.track(self)
    end

    # Executes a block with a connection from the pool
    #
    # When the block raises `PG::ConnectionBad` or `PG::UnableToSend`, the connection is reset before it goes back to
    # the pool, so the next checkout gets a working one. Connections from a callable are left as they are.
    #
    # With `auto_reconnect`, a lost-connection error (see {#connection_lost_error?}) raised by the health check or the
    # block makes the whole block run once more, on whichever connection the pool hands out next. Statements the first
    # run already sent can run twice. A retry that succeeds returns normally.
    #
    # A call made inside the block on the same fiber (every PGMQ call inside {PGMQ::Client#transaction} is one) is a
    # nested checkout: it gets the same connection, and it neither health-checks, resets nor re-runs, so it never runs
    # again on a new session, where it would commit outside the transaction the outermost block opened. A lost
    # connection there raises {PGMQ::Errors::ConnectionError} and is marked for the outermost checkout: that one resets
    # the connection when its block ends, however it ends, and, with `auto_reconnect`, when the block raises, runs it
    # again as a whole. A call on another `PGMQ::Connection` is not nested and marks nothing here.
    #
    # @yield [PG::Connection] database connection
    # @return [Object] result of the block
    # @raise [PGMQ::Errors::ConnectionError] if the block raises any `PG::Error` (the original is in `#cause`) and it is
    #   not retried or the retry fails too, or a connection cannot be obtained. After a re-run, its
    #   {PGMQ::Errors::ConnectionError#first_error} is the error the first run raised (a nested call's lost
    #   connection when there was one) and {PGMQ::Errors::ConnectionError#attempts} is 2
    def with_connection(&)
      return with_nested_connection(&) if Thread.current[@checkout_key]

      retries = @auto_reconnect ? 1 : 0
      tries = 0
      first_error = nil

      begin
        tries += 1
        in_block = false
        nested_loss = nil

        @pool.with do |conn|
          # Health check: verify connection is alive
          verify_connection!(conn) if @auto_reconnect

          reset = false
          marker = nil
          begin
            # The checkout key is set and read back with async interrupts (Timeout, Thread#raise) deferred, as
            # connection_pool guards its own keys: a key left set would make every later call on this fiber nested
            Thread.handle_interrupt(DEFER_INTERRUPTS) do
              Thread.current[@checkout_key] = :held
              Thread.current[@first_error_key] = first_error
              in_block = true
              Thread.handle_interrupt(ALLOW_INTERRUPTS) { yield conn }
            ensure
              marker = Thread.current[@checkout_key]
              Thread.current[@checkout_key] = nil
              Thread.current[@first_error_key] = nil
            end
          rescue *LOST_CONNECTION_ERRORS
            reset = true
            reset_lost_connection(conn) if @owns_connections
            raise
          ensure
            # A nested call marks the loss it saw (its PG::Error), however the block then ends: rescued, wrapped or
            # converted
            nested_loss = marker if marker.is_a?(PG::Error)
            reset_lost_connection(conn) if nested_loss && !reset && @owns_connections
          end
        end
      rescue PG::Error => e
        # If connection error (here or in a nested call) and auto_reconnect enabled, try once more
        if tries <= retries && (nested_loss || connection_lost_error?(e))
          first_error = nested_loss || (e if in_block)
          retry
        end

        raise connection_error("Database connection error: #{e.message}", first_error, tries)
      rescue ConnectionPool::TimeoutError => e
        raise connection_error("Connection pool timeout: #{e.message}", first_error, tries)
      rescue ConnectionPool::PoolShuttingDownError => e
        raise connection_error("Connection pool is closed: #{e.message}", first_error, tries)
      rescue => e
        # A nested call lost the connection and the block raised: run it again as a whole
        if nested_loss && tries <= retries
          first_error = nested_loss
          retry
        end

        # Only pgmq's own ConnectionError takes the re-run details; a subclass keeps its class and identity
        raise unless tries > 1 && e.instance_of?(PGMQ::Errors::ConnectionError)

        raise connection_error(e.message, first_error, tries), cause: e.cause
      end
    end

    # The first run's error the outermost {#with_connection} on this fiber kept when it ran its block again, read from
    # inside that block's second run; nil during a first run and outside a checkout. {PGMQ::Client#transaction} uses it
    # to report the first run's error whatever error ends the second run.
    #
    # @api private
    # @return [PG::Error, nil]
    def rerun_first_error
      Thread.current[@first_error_key]
    end

    # Closes all connections in the pool. Connections from a callable are only let go, not closed: they belong to the
    # callable.
    #
    # @return [void]
    def close
      @closed = true
      @pool.shutdown { |conn| release(conn) }
    end

    # Drops every connection currently in the pool and lets the pool build fresh ones lazily on the next checkout.
    # Unlike {#close} (which shuts the pool down permanently), the pool stays usable afterwards. Connections from a
    # callable are let go without being closed, and the next checkout asks the callable again: a wedged one stays as it
    # is, and its owner has to discard it.
    #
    # Use this to recover from a connection that libpq still reports as +CONNECTION_OK+ but which is in fact wedged -
    # e.g. after a wall-clock timeout (+Timeout.timeout+) interrupted a query mid-flight, leaving the socket poisoned so
    # it re-hangs on reuse. {#verify_connection!} cannot catch that case (the connection still reports
    # +CONNECTION_OK+), so the caller must discard it explicitly; +reload+ is the safe, pool-wide way to do so.
    #
    # @return [void]
    # @example Discard the pool after a query had to be force-interrupted
    #   begin
    #     Timeout.timeout(5) { connection.with_connection { |conn| conn.exec("SELECT ...") } }
    #   rescue Timeout::Error
    #     connection.reload # drop the possibly-poisoned pooled connections
    #     raise
    #   end
    def reload
      # A reload reopens a pool that was shut down, so it is no longer closed
      @closed = false
      @pool.reload { |conn| release(conn) }
    end

    # Returns connection pool statistics
    #
    # @return [Hash] statistics about the connection pool
    # @example
    #   stats = connection.stats
    #   # => { size: 5, available: 3 }
    def stats
      {
        size: @pool_size,
        available: @pool.available
      }
    end

    private

    # libpq's dedicated connection-failure classes. A pooled connection that raises one of them mid-operation is reset.
    LOST_CONNECTION_ERRORS = [PG::ConnectionBad, PG::UnableToSend].freeze
    private_constant :LOST_CONNECTION_ERRORS

    # Messages libpq raises when the server/pooler has already torn down the socket. The list has grown organically with
    # each pooler/TLS variant we see in the wild; the class check below catches future variants that libpq raises as
    # `PG::ConnectionBad` or `PG::UnableToSend` without waiting for a new message to hit production.
    LOST_CONNECTION_MESSAGES = [
      "server closed the connection",
      "connection not open",
      "connection is closed",
      "connection has been closed",
      "no connection to the server",
      "terminating connection",
      "connection to server was lost",
      "could not receive data from server",
      "pqsocket() can't get socket descriptor",
      "ssl error: unexpected eof",
      "ssl syscall error"
    ].freeze
    private_constant :LOST_CONNECTION_MESSAGES

    # Checks if the error indicates a lost connection.
    #
    # Matches in three steps: first by class (`PG::ConnectionBad` / `PG::UnableToSend` are dedicated connection-failure
    # classes libpq raises regardless of message, plus any user-supplied classes), then by built-in message substrings
    # for the bare `PG::Error` cases where libpq doesn't reach for the specific subclass, and finally by user-supplied
    # patterns (strings matched as case-insensitive substrings, Regexps matched against the original message).
    #
    # @param error [PG::Error] the error to check
    # @return [Boolean] true if the connection was lost and a retry is appropriate
    def connection_lost_error?(error)
      return true if LOST_CONNECTION_ERRORS.any? { |klass| error.is_a?(klass) }

      extra_classes = self.class.reconnectable_error_classes
      return true if extra_classes.any? { |klass| error.is_a?(klass) }

      original_message = error.message.to_s
      downcased = original_message.downcase

      return true if LOST_CONNECTION_MESSAGES.any? { |pattern| downcased.include?(pattern) }

      self.class.reconnectable_error_patterns.any? do |pattern|
        case pattern
        when Regexp then pattern.match?(original_message)
        else downcased.include?(pattern)
        end
      end
    end

    # Builds the error {#with_connection} raises
    #
    # @param message [String]
    # @param first_error [PG::Error, nil] the error the block raised on its first run, when it ran again
    # @param tries [Integer] checkouts made, 1 or 2
    # @return [PGMQ::Errors::ConnectionError]
    def connection_error(message, first_error, tries)
      PGMQ::Errors::ConnectionError.new(message, first_error: first_error, attempts: tries)
    end

    # Runs a block on the connection the current fiber already holds through an outer {#with_connection}.
    #
    # It skips the health check, the reset and the re-run: the outer block owns the connection and any transaction on
    # it. Resetting here would end that transaction, and a re-run on the reset connection would commit on its own. A
    # lost connection is marked for the outermost checkout, which resets the connection however its block ends.
    #
    # @yield [PG::Connection] the outer checkout's connection
    # @return [Object] result of the block
    # @raise [PGMQ::Errors::ConnectionError] if the block raises any `PG::Error` (the original is in `#cause`), or the
    #   outer checkout was the parent's, inherited across a fork
    def with_nested_connection
      if Thread.current[@checkout_key] == :forked
        raise PGMQ::Errors::ConnectionError, "Database connection error: the connection was inherited across a fork"
      end

      @pool.with { |conn| yield conn }
    rescue PG::Error => e
      # Mark the first loss for the outermost checkout, which keeps it as the first run's error when it runs again
      if connection_lost_error?(e) && !Thread.current[@checkout_key].is_a?(PG::Error)
        Thread.current[@checkout_key] = e
      end

      raise PGMQ::Errors::ConnectionError, "Database connection error: #{e.message}"
    end

    # Verifies a connection is alive and working.
    #
    # Also resets when the connection reports any status other than `PG::CONNECTION_OK`: `CONNECTION_BAD` when the
    # server (or an intermediate pooler such as PgBouncer) closed the socket while the client-side `PG::Connection`
    # object still exists, and an intermediate state (`CONNECTION_STARTED`, `CONNECTION_MADE`, ...) when a previous
    # reset or connect was interrupted before it completed. libpq refuses to send on either. `#finished?` alone only
    # catches connections closed explicitly from the client side.
    #
    # @param conn [PG::Connection] connection to verify
    # @raise [PG::Error] if the reset itself fails
    def verify_connection!(conn)
      return conn.reset if conn.finished?
      return conn.reset unless conn.status == PG::CONNECTION_OK

      nil
    end

    # Resets a connection that failed mid-operation so it does not go back to the pool broken. A connection can pass
    # {#verify_connection!} at checkout (`CONNECTION_OK`) and still fail on the next send.
    #
    # A failing reset must not replace the error the caller sees, so it is swallowed and the connection is closed
    # instead. With `auto_reconnect`, the next checkout sees it as `finished?` and resets it. Without it, the next
    # operation on it fails with `PG::ConnectionBad` ("connection is closed"), and that failure resets it.
    #
    # @param conn [PG::Connection] connection the failed operation used
    # @return [void]
    def reset_lost_connection(conn)
      conn.reset
    rescue
      conn.close unless conn.finished?
    end

    # Normalizes various connection parameter formats
    # @param params [String, Hash, Proc]
    # @return [Hash, Proc]
    # @raise [PGMQ::Errors::ConfigurationError] if the connection string is invalid
    def normalize_connection_params(params)
      return parse_connection_string(params) if params.is_a?(String)

      params
    end

    # Parses a PostgreSQL connection string
    # @param conn_string [String] connection string (e.g., "postgres://user:pass@host/db")
    # @return [Hash] connection parameters
    def parse_connection_string(conn_string)
      # PG::Connection.conninfo_parse is available in pg >= 0.20
      if PG::Connection.respond_to?(:conninfo_parse)
        PG::Connection.conninfo_parse(conn_string).each_with_object({}) do |info, hash|
          hash[info[:keyword].to_sym] = info[:val] if info[:val]
        end
      else
        # Fallback: pass the string directly and let PG handle it
        { conninfo: conn_string }
      end
    rescue PG::Error => e
      raise PGMQ::Errors::ConfigurationError, "Invalid connection string: #{e.message}"
    end

    # Creates the connection pool
    #
    # connection_pool's own after-fork hook is off: in the child it closes every pooled connection, and libpq's goodbye
    # on the socket the child shares with the parent ends the parent's session. {.after_fork} drops them silently.
    #
    # @return [ConnectionPool]
    def create_pool
      params = @conn_params

      ConnectionPool.new(size: @pool_size, timeout: @pool_timeout, auto_reload_after_fork: false) do
        conn = create_connection(params)
        track_connection(conn) if conn.is_a?(PG::Connection)
        conn
      end
    rescue => e
      raise PGMQ::Errors::ConnectionError, "Failed to create connection pool: #{e.message}"
    end

    # Records a connection the pool is about to hand out
    #
    # A callable that returns the same PG::Connection object to two pool slots would have them use it concurrently,
    # which corrupts libpq state (nil results, segfaults, wrong data), so that fails fast with a clear message.
    #
    # @param conn [PG::Connection]
    # @return [void]
    # @raise [PGMQ::Errors::ConfigurationError] if the pool has already handed out this object
    def track_connection(conn)
      @connections_mutex.synchronize do
        if @connections.key?(conn)
          raise PGMQ::Errors::ConfigurationError,
            "Connection callable returned the same PG::Connection object " \
            "(object_id: #{conn.object_id}) to multiple pool slots. " \
            "PG::Connection is NOT thread-safe - concurrent use causes nil results, " \
            "segfaults, and data corruption. Ensure your callable returns a unique " \
            "PG::Connection instance on each invocation (for example, by calling " \
            "PG.connect inside the callable)."
        end

        @connections[conn] = true
      end
    end

    # Lets go of a connection the pool drops, closing it only when the pool opened it: a callable's connection belongs
    # to the callable (ActiveRecord's raw connection, say), which may hand it out again
    #
    # @param conn [PG::Connection]
    # @return [void]
    def release(conn)
      @connections_mutex.synchronize { @connections.delete(conn) }
      conn.close if @owns_connections && !conn.finished?
    end

    # Drops, in a forked child, every connection inherited from the parent (see {.after_fork})
    #
    # Each one's socket is pointed at /dev/null first, so whatever later closes it in the child (a call, the garbage
    # collector at exit) writes nothing to the server. That covers connections other threads had checked out at the
    # fork too. The child then starts an empty pool, and its first checkout opens (or asks the callable for) a new one.
    #
    # @return [void]
    def discard_inherited_connections
      @connections.each_key { |conn| detach_socket(conn) }
      @connections = ObjectSpace::WeakMap.new
      # A block this fiber was running inside {#with_connection} at the fork held the parent's connection (and its
      # transaction): a call nested in it must not run on a new session of the child's. Only the forking fiber's key
      # can be reached here; another fiber suspended inside a checkout is not marked
      Thread.current[@checkout_key] = :forked if Thread.current[@checkout_key]
      # A closed pool stays closed
      @pool = create_pool unless @closed
    end

    # Points a connection's socket at /dev/null, as ActiveRecord's PostgreSQL adapter does in a forked child
    #
    # @param conn [PG::Connection]
    # @return [void]
    def detach_socket(conn)
      return if conn.finished?

      conn.socket_io.reopen(IO::NULL)
    rescue PG::Error, IOError, SystemCallError
      # No socket left to detach (a failed reset closes it): nothing of the parent's can be reached through it
      nil
    end

    # Creates a single database connection
    # @param params [Hash, Proc] connection parameters or callable
    # @return [PG::Connection]
    def create_connection(params)
      # If we have a callable (e.g., for Rails), call it to get the connection
      return params.call if params.respond_to?(:call)

      # Create new connection from parameters.
      # Low-level library: return all values as strings from PostgreSQL.
      # No automatic type conversion - let higher-level frameworks handle parsing.
      # conn.type_map_for_results intentionally NOT set.
      PG.connect(params[:conninfo] || params)
    rescue PG::Error => e
      raise PGMQ::Errors::ConnectionError, "Failed to connect to database: #{e.message}"
    end
  end
end
