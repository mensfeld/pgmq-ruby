# frozen_string_literal: true

describe PGMQ::Connection do
  before { @conn_params = TEST_DB_PARAMS }

  describe "connection parameters" do
    it "raises ConfigurationError for nil connection parameters" do
      e = assert_raises(PGMQ::Errors::ConfigurationError) { PGMQ::Connection.new(nil) }

      assert_equal({ conn_params: "are required" }.to_s, e.message)
    end

    it "raises ConfigurationError for an empty Hash or another format" do
      [{}, 1].each do |conn_params|
        e = assert_raises(PGMQ::Errors::ConfigurationError) { PGMQ::Connection.new(conn_params) }

        assert_equal(
          { conn_params: "must be a connection String, a non-empty Hash or a callable" }.to_s,
          e.message
        )
      end
    end
  end

  describe "pool statistics" do
    it "provides pool size and available connections" do
      connection = PGMQ::Connection.new(@conn_params, pool_size: 3)

      stats = connection.stats

      assert_equal 3, stats[:size]
      assert_equal 3, stats[:available]

      connection.close
    end

    it "tracks available connections when in use" do
      connection = PGMQ::Connection.new(@conn_params, pool_size: 2)

      stats_before = connection.stats

      assert_equal 2, stats_before[:available]

      # Hold one connection
      connection.with_connection do |_conn|
        stats_during = connection.stats

        assert_equal 1, stats_during[:available]
      end

      # Connection should be returned
      stats_after = connection.stats

      assert_equal 2, stats_after[:available]

      connection.close
    end

    it "is accessible from client" do
      client = PGMQ::Client.new(@conn_params, pool_size: 4)

      stats = client.stats

      assert_equal 4, stats[:size]
      assert_equal 4, stats[:available]

      client.close
    end
  end

  describe "auto-reconnect" do
    it "is enabled by default" do
      client = PGMQ::Client.new(@conn_params)

      # Should not raise when enabled (default)
      client.list_queues

      client.close
    end

    it "can be disabled" do
      client = PGMQ::Client.new(@conn_params, auto_reconnect: false)

      # Should still work normally
      client.list_queues

      client.close
    end
  end

  describe "connection verification" do
    it "verifies connections before use when auto_reconnect enabled" do
      connection = PGMQ::Connection.new(@conn_params, auto_reconnect: true)

      verified = false

      connection.with_connection do |conn|
        # Connection should be verified (not finished)
        verified = !conn.finished?
      end

      assert verified
      connection.close
    end

    it "skips verification when auto_reconnect disabled" do
      connection = PGMQ::Connection.new(@conn_params, auto_reconnect: false)

      # Should work normally without verification
      connection.with_connection { |conn| conn.exec("SELECT 1") }

      connection.close
    end

    it "resets a connection left mid-reset (CONNECTION_STARTED) on the next checkout" do
      connection = PGMQ::Connection.new(@conn_params, pool_size: 1)

      # reset_start closes the socket and begins a reconnect that only advances when polled - the state an
      # interrupted reset leaves behind. libpq refuses to send on it.
      connection.with_connection(&:reset_start)

      result = connection.with_connection { |conn| conn.exec("SELECT 1").getvalue(0, 0) }

      assert_equal "1", result
    ensure
      connection&.close
    end

    it "recovers within the auto_reconnect retry when a send fails on a connection left mid-reset" do
      connection = PGMQ::Connection.new(@conn_params, pool_size: 1, auto_reconnect: true)

      attempts = 0
      result = connection.with_connection do |conn|
        attempts += 1
        conn.reset_start if attempts == 1

        conn.exec("SELECT 1").getvalue(0, 0)
      end

      assert_equal "1", result
      assert_equal 2, attempts, "expected the send on the mid-reset connection to fail once, then the retry to succeed"
    ensure
      connection&.close
    end
  end

  describe "pool close" do
    it "closes the connections it opened" do
      connection = PGMQ::Connection.new(@conn_params, pool_size: 1)
      opened = connection.with_connection { |conn| conn }

      connection.close

      assert_predicate opened, :finished?
    end

    it "leaves a callable's connection open" do
      shared = PG.connect(@conn_params)
      connection = PGMQ::Connection.new(-> { shared }, pool_size: 1)
      connection.with_connection { |conn| conn.exec("SELECT 1") }

      connection.close

      refute_predicate shared, :finished?, "close must not close a connection the callable owns"
      assert_equal "1", shared.exec("SELECT 1").getvalue(0, 0)
    ensure
      shared.close unless shared.nil? || shared.finished?
    end
  end

  describe "pool reload" do
    it "keeps the pool usable (unlike close)" do
      connection = PGMQ::Connection.new(@conn_params, pool_size: 2)
      connection.with_connection { |conn| conn.exec("SELECT 1") }

      connection.reload

      # A closed pool would raise here; a reloaded pool rebuilds lazily.
      result = connection.with_connection { |conn| conn.exec("SELECT 1")[0]["?column?"] }

      assert_equal "1", result
      connection.close
    end

    it "replaces the pooled backend connections" do
      connection = PGMQ::Connection.new(@conn_params, pool_size: 1)

      pid_before = connection.with_connection { |conn| conn.exec("SELECT pg_backend_pid()")[0]["pg_backend_pid"] }

      connection.reload

      pid_after = connection.with_connection { |conn| conn.exec("SELECT pg_backend_pid()")[0]["pg_backend_pid"] }

      # A brand-new backend connection after reload has a different backend PID.
      refute_equal pid_before, pid_after
      connection.close
    end

    it "closes the connections it drops" do
      connection = PGMQ::Connection.new(@conn_params, pool_size: 1)

      dropped = connection.with_connection { |conn| conn }

      refute_predicate dropped, :finished?

      connection.reload

      assert_predicate dropped, :finished?, "reload should close the connection it evicted"
      connection.close
    end

    it "leaves a callable's connection open, and takes it back on the next checkout" do
      shared = PG.connect(@conn_params)
      connection = PGMQ::Connection.new(-> { shared }, pool_size: 1)
      pid_before = connection.with_connection { |conn| conn.exec("SELECT pg_backend_pid()").getvalue(0, 0) }

      connection.reload

      refute_predicate shared, :finished?, "reload must not close a connection the callable owns"
      pid_after = connection.with_connection { |conn| conn.exec("SELECT pg_backend_pid()").getvalue(0, 0) }

      assert_equal pid_before, pid_after
    ensure
      connection&.close
      shared.close unless shared.nil? || shared.finished?
    end

    it "still refuses a callable's connection that another thread kept checked out through the reload" do
      shared = PG.connect(@conn_params)
      connection = PGMQ::Connection.new(-> { shared }, pool_size: 2)
      checked_out = Queue.new
      release = Queue.new
      holder = Thread.new do
        connection.with_connection do |_conn|
          checked_out << :held
          release.pop(timeout: 10)
        end
      end
      checked_out.pop(timeout: 10)

      connection.reload

      error = assert_raises(PGMQ::Errors::ConfigurationError) do
        connection.with_connection { |conn| conn.exec("SELECT 1") }
      end
      assert_match(/same PG::Connection object/, error.message)
    ensure
      release&.push(:done)
      holder&.join(10)
      connection&.close
      shared.close unless shared.nil? || shared.finished?
    end

    it "reports full availability again after reload" do
      connection = PGMQ::Connection.new(@conn_params, pool_size: 3)
      connection.with_connection { |conn| conn.exec("SELECT 1") }

      connection.reload

      assert_equal 3, connection.stats[:available]
      connection.close
    end

    it "is exposed on the client and delegates to the connection" do
      client = PGMQ::Client.new(@conn_params, pool_size: 1)

      client.with_connection { |conn| conn.exec("SELECT 1") }
      client.reload

      result = client.with_connection { |conn| conn.exec("SELECT 1")[0]["?column?"] }

      assert_equal "1", result
      client.close
    end
  end

  describe "connection pool timeout" do
    it "raises error when pool is exhausted" do
      client = PGMQ::Client.new(@conn_params, pool_size: 1, pool_timeout: 0.5)

      # Hold the only connection
      thread = Thread.new do
        client.instance_variable_get(:@connection).with_connection do |_conn|
          sleep 2 # Hold for longer than timeout
        end
      end

      sleep 0.1 # Let thread acquire connection

      # Try to acquire while exhausted
      assert_raises(PGMQ::Errors::ConnectionError) do
        client.list_queues
      end

      thread.join
      client.close
    end
  end

  describe "concurrent access" do
    it "handles multiple threads accessing pool" do
      client = PGMQ::Client.new(@conn_params, pool_size: 5)
      queue = unique_queue_name("concurrent")
      client.create(queue)

      threads = Array.new(10) do |i|
        Thread.new do
          client.produce(queue, to_json_msg({ thread: i }))
        end
      end

      threads.each(&:join)

      # All messages should have been sent
      messages = []
      10.times do
        msg = client.read(queue, vt: 1)
        messages << msg if msg
      end

      assert_equal 10, messages.size

      client.drop_queue(queue)
      client.close
    end

    it "properly returns connections to pool" do
      client = PGMQ::Client.new(@conn_params, pool_size: 2)

      # Use all connections multiple times
      10.times do
        threads = Array.new(2) do
          Thread.new do
            client.list_queues
          end
        end

        threads.each(&:join)
      end

      # Pool should still be healthy
      stats = client.stats

      assert_equal 2, stats[:available]

      client.close
    end
  end

  describe "fiber scheduler compatibility" do
    # ConnectionPool gem is Fiber-aware, so basic fiber usage works
    it "supports fiber-based concurrency" do
      client = PGMQ::Client.new(@conn_params, pool_size: 3)
      queue = unique_queue_name("fiber")
      client.create(queue)

      results = []
      fibers = []

      5.times do |i|
        fibers << Fiber.new do
          client.produce(queue, to_json_msg({ fiber: i }))
          results << i
          Fiber.yield
        end
      end

      # Resume all fibers
      fibers.each(&:resume)

      assert_equal 5, results.size

      client.drop_queue(queue)
      client.close
    end
  end

  describe "shared connection detection" do
    it "raises ConfigurationError when callable returns same connection to multiple slots" do
      shared_conn = PG.connect(TEST_DB_PARAMS)
      connection = PGMQ::Connection.new(-> { shared_conn }, pool_size: 2)

      # Deterministically force pool to create two slots using the same PG::Connection
      errors = []
      ready_queue = Queue.new

      # Hold one connection in a background thread to occupy the first slot
      holder_thread = Thread.new do
        connection.with_connection do |_c|
          ready_queue << :acquired
          sleep 0.5
        end
      rescue PGMQ::Errors::ConfigurationError => e
        errors << e
        ready_queue << :error
      rescue
        # Connection errors from corrupted state are also possible
        ready_queue << :error
      end

      # Wait until the first slot is definitely acquired or an error occurs
      ready_queue.pop

      # Now, from the main thread, force creation of the second slot
      begin
        connection.with_connection { |c| c.exec("SELECT 1") }
      rescue PGMQ::Errors::ConfigurationError => e
        errors << e
      rescue
        # Connection errors from corrupted state are also possible
      end

      holder_thread.join

      assert_predicate errors, :any?, "Expected ConfigurationError for shared connection"
      assert_match(/same PG::Connection object/, errors.first.message)
    ensure
      begin
        connection&.close
      rescue
        nil
      end

      begin
        shared_conn&.close
      rescue
        nil
      end
    end
  end

  describe "connection_lost_error? (private)" do
    let(:connection) { PGMQ::Connection.new(TEST_DB_PARAMS, pool_size: 1) }

    after { connection.close }

    it "matches the pg-gem 'PQsocket' error raised when the cached socket is gone" do
      # pg gem raises this (see pg_connection.c) when the libpq socket
      # descriptor has been closed out from under an open PG::Connection,
      # which happens when a connection pooler such as PgBouncer closes
      # the server link on idle/lifetime timeout.
      error = PG::ConnectionBad.new("PQsocket() can't get socket descriptor")

      assert connection.send(:connection_lost_error?, error)
    end

    it "still matches the pre-existing server-initiated disconnect messages" do
      %w[
        server_closed_the_connection_unexpectedly
        connection_to_server_was_lost
        no_connection_to_the_server
      ].each do |key|
        message = key.tr("_", " ")
        error = PG::ConnectionBad.new(message)

        assert connection.send(:connection_lost_error?, error), "expected match for #{message.inspect}"
      end
    end

    it "does not match unrelated PG errors" do
      error = PG::Error.new("duplicate key value violates unique constraint")

      refute connection.send(:connection_lost_error?, error)
    end

    it "matches SSL-layer EOF raised when libpq's read returns 0 on a dead socket" do
      # Observed in production behind a managed Postgres pooler: an idle
      # connection is torn down at the SSL layer and the next I/O raises
      # this exact message. Semantically identical to "could not receive
      # data from server" (which is already covered), just one layer down.
      error = PG::ConnectionBad.new(
        "PQconsumeInput() SSL error: unexpected eof while reading"
      )

      assert connection.send(:connection_lost_error?, error)
    end

    it "matches SSL SYSCALL teardown errors" do
      error = PG::ConnectionBad.new(
        "SSL SYSCALL error: EOF detected"
      )

      assert connection.send(:connection_lost_error?, error)
    end

    it "matches PG::ConnectionBad by class, even when the message is opaque" do
      # libpq doesn't promise a stable message for every pooler/OS/TLS
      # combination, but it does raise a dedicated class for connection
      # failures. Class-matching catches future message variants without
      # growing the string list.
      error = PG::ConnectionBad.new("")

      assert connection.send(:connection_lost_error?, error)
    end

    it "matches PG::UnableToSend by class" do
      # Raised by libpq when the write side of the connection is gone -
      # another dedicated connection-failure class.
      error = PG::UnableToSend.new("")

      assert connection.send(:connection_lost_error?, error)
    end
  end

  describe "class-level reconnectable error configuration" do
    let(:connection) { PGMQ::Connection.new(TEST_DB_PARAMS, pool_size: 1) }

    before do
      # Save original class-level settings
      @original_patterns = PGMQ::Connection.reconnectable_error_patterns
      @original_classes = PGMQ::Connection.reconnectable_error_classes
    end

    after do
      # Restore class-level settings
      PGMQ::Connection.reconnectable_error_patterns = @original_patterns
      PGMQ::Connection.reconnectable_error_classes = @original_classes
      connection.close
    end

    it "keeps the built-in defaults when no extras are configured" do
      error = PG::ConnectionBad.new("server closed the connection unexpectedly")

      assert connection.send(:connection_lost_error?, error)
    end

    it "matches class-level string patterns as case-insensitive substrings" do
      PGMQ::Connection.reconnectable_error_patterns = ["Connection Reset By Peer"]

      error = PG::Error.new("recv() failed: connection reset by peer")

      assert connection.send(:connection_lost_error?, error)
    end

    it "matches class-level Regexp patterns against the original message" do
      PGMQ::Connection.reconnectable_error_patterns = [/\Abroken pipe\b/i]

      error = PG::Error.new("Broken pipe while writing to server")

      assert connection.send(:connection_lost_error?, error)
    end

    it "still rejects unrelated errors when extra patterns are configured" do
      PGMQ::Connection.reconnectable_error_patterns = ["broken pipe"]

      error = PG::Error.new("duplicate key value violates unique constraint")

      refute connection.send(:connection_lost_error?, error)
    end

    it "matches class-level error classes" do
      stub_class = Class.new(PG::Error)
      PGMQ::Connection.reconnectable_error_classes = [stub_class]

      error = stub_class.new("anything")

      assert connection.send(:connection_lost_error?, error)
    end

    it "matches subclasses of class-level error classes" do
      stub_class = Class.new(PG::Error)
      child_class = Class.new(stub_class)
      PGMQ::Connection.reconnectable_error_classes = [stub_class]

      error = child_class.new("anything")

      assert connection.send(:connection_lost_error?, error)
    end

    it "accepts a single pattern instead of an array" do
      PGMQ::Connection.reconnectable_error_patterns = "broken pipe"

      error = PG::Error.new("broken pipe")

      assert connection.send(:connection_lost_error?, error)
    end

    it "raises ConfigurationError for non-String, non-Regexp patterns" do
      assert_raises(PGMQ::Errors::ConfigurationError) do
        PGMQ::Connection.reconnectable_error_patterns = [123]
      end
    end

    it "does not freeze the classes Array passed in" do
      classes = [PG::Error]
      PGMQ::Connection.reconnectable_error_classes = classes

      refute_predicate classes, :frozen?
      assert_predicate PGMQ::Connection.reconnectable_error_classes, :frozen?
    end

    it "raises ConfigurationError for non-Exception classes" do
      assert_raises(PGMQ::Errors::ConfigurationError) do
        PGMQ::Connection.reconnectable_error_classes = [String]
      end
    end

    it "raises ConfigurationError when classes contains a non-Class value" do
      assert_raises(PGMQ::Errors::ConfigurationError) do
        PGMQ::Connection.reconnectable_error_classes = ["PG::Error"]
      end
    end

    it "drives the auto_reconnect retry path for class-level patterns" do
      PGMQ::Connection.reconnectable_error_patterns = ["pretend-pooler-eof"]

      attempts = 0
      result = connection.with_connection do |conn|
        attempts += 1
        raise PG::Error, "pretend-pooler-eof on read" if attempts == 1

        conn.exec("SELECT 1").getvalue(0, 0)
      end

      assert_equal "1", result
      assert_equal 2, attempts, "expected one retry after the class-level pattern match"
    end

    it "reflects runtime changes to class-level settings" do
      error = PG::Error.new("novel-disconnection-error")

      refute connection.send(:connection_lost_error?, error), "should not match before config"

      PGMQ::Connection.reconnectable_error_patterns = ["novel-disconnection-error"]

      assert connection.send(:connection_lost_error?, error), "should match after config"
    end
  end

  describe "resetting a connection lost mid-operation" do
    let(:connection) { PGMQ::Connection.new(TEST_DB_PARAMS, pool_size: 1, auto_reconnect: false) }
    let(:pooled) { connection.with_connection { |conn| conn } }

    after { connection.close }

    it "resets the connection and re-raises on PG::ConnectionBad" do
      pooled.expects(:reset).once

      error = assert_raises(PGMQ::Errors::ConnectionError) do
        connection.with_connection { raise PG::ConnectionBad, "server closed the connection" }
      end

      assert_kind_of PG::ConnectionBad, error.cause
    end

    it "resets the connection and re-raises on PG::UnableToSend" do
      pooled.expects(:reset).once

      error = assert_raises(PGMQ::Errors::ConnectionError) do
        connection.with_connection { raise PG::UnableToSend, "no connection to the server" }
      end

      assert_kind_of PG::UnableToSend, error.cause
    end

    it "does not reset the connection on a query error" do
      pooled.expects(:reset).never

      error = assert_raises(PGMQ::Errors::ConnectionError) do
        connection.with_connection { |conn| conn.exec("SELECT * FROM pgmq_missing_table") }
      end

      assert_kind_of PG::UndefinedTable, error.cause
    end

    it "keeps the original error and closes the connection when the reset fails" do
      pooled.expects(:reset).once.raises(PG::ConnectionBad, "reset failed")

      error = assert_raises(PGMQ::Errors::ConnectionError) do
        connection.with_connection { raise PG::UnableToSend, "no connection to the server" }
      end

      assert_kind_of PG::UnableToSend, error.cause
      assert_includes error.message, "no connection to the server"
      assert_predicate pooled, :finished?
    end

    it "gives the next checkout a working connection after a failed reset when auto_reconnect is enabled" do
      connection = PGMQ::Connection.new(TEST_DB_PARAMS, pool_size: 1, auto_reconnect: true)
      pooled = connection.with_connection { |conn| conn }
      admin = PG.connect(TEST_DB_PARAMS)
      admin.exec_params("SELECT pg_terminate_backend($1)", [pooled.backend_pid])
      pooled.stubs(:reset).raises(PG::ConnectionBad, "reset failed")

      assert_raises(PGMQ::Errors::ConnectionError) do
        connection.with_connection { |conn| conn.exec("SELECT 1") }
      end

      assert_predicate pooled, :finished?

      pooled.unstub(:reset)

      assert_equal "1", connection.with_connection { |conn| conn.exec("SELECT 1").getvalue(0, 0) }
    ensure
      admin&.close
      connection&.close
    end

    it "resets a connection closed by a failed reset on its next failure when auto_reconnect is disabled" do
      pooled.expects(:reset).once.raises(PG::ConnectionBad, "reset failed")

      assert_raises(PGMQ::Errors::ConnectionError) do
        connection.with_connection { raise PG::UnableToSend, "no connection to the server" }
      end

      pooled.unstub(:reset)

      error = assert_raises(PGMQ::Errors::ConnectionError) do
        connection.with_connection { |conn| conn.exec("SELECT 1") }
      end

      assert_includes error.message, "connection is closed"
      assert_equal "1", connection.with_connection { |conn| conn.exec("SELECT 1").getvalue(0, 0) }
    end

    it "resets once when with_connection calls are nested" do
      pooled.expects(:reset).once

      assert_raises(PGMQ::Errors::ConnectionError) do
        connection.with_connection do
          connection.with_connection { raise PG::ConnectionBad, "server closed the connection" }
        end
      end
    end

    it "does not reset connections returned by a callable" do
      own_conn = PG.connect(TEST_DB_PARAMS)
      callable_connection = PGMQ::Connection.new(-> { own_conn }, pool_size: 1, auto_reconnect: false)
      own_conn.expects(:reset).never
      own_conn.expects(:close).never

      assert_raises(PGMQ::Errors::ConnectionError) do
        callable_connection.with_connection { raise PG::ConnectionBad, "server closed the connection" }
      end
    ensure
      own_conn.unstub(:close)
      own_conn.close
    end

    it "gives the next checkout a working connection after the backend was terminated" do
      admin = PG.connect(TEST_DB_PARAMS)
      admin.exec_params("SELECT pg_terminate_backend($1)", [pooled.backend_pid])

      assert_raises(PGMQ::Errors::ConnectionError) do
        connection.with_connection { |conn| conn.exec("SELECT 1") }
      end

      assert_equal "1", connection.with_connection { |conn| conn.exec("SELECT 1").getvalue(0, 0) }
    ensure
      admin&.close
    end

    it "gives the next checkout a working connection after the backend died inside a transaction" do
      client = PGMQ::Client.new(connection)
      admin = PG.connect(TEST_DB_PARAMS)

      assert_raises(PGMQ::Errors::ConnectionError) do
        client.transaction do |txn|
          txn.with_connection do |conn|
            admin.exec_params("SELECT pg_terminate_backend($1)", [conn.backend_pid])
            conn.exec("SELECT 1")
          end
        end
      end

      assert_equal "1", connection.with_connection { |conn| conn.exec("SELECT 1").getvalue(0, 0) }
    ensure
      admin&.close
    end
  end

  describe "nested checkouts" do
    let(:connection) { PGMQ::Connection.new(TEST_DB_PARAMS, pool_size: 2, auto_reconnect: true) }

    after { connection.close }

    def lose_first_run(runs)
      runs << runs.size + 1
      raise PG::ConnectionBad, "server closed the connection unexpectedly" if runs.size == 1
    end

    it "does not run a nested block again by itself after a lost connection" do
      outer_runs = 0
      inner_runs = 0

      assert_raises(PGMQ::Errors::ConnectionError) do
        connection.with_connection do
          outer_runs += 1
          connection.with_connection do
            inner_runs += 1
            raise PG::ConnectionBad, "server closed the connection unexpectedly"
          end
        end
      end

      assert_equal outer_runs, inner_runs, "the nested block must run once per run of the outermost block"
    end

    it "neither health-checks nor resets the connection of a nested checkout" do
      connection.with_connection do |outer|
        outer.stubs(:status).returns(PG::CONNECTION_BAD)
        outer.expects(:reset).never

        assert_raises(PGMQ::Errors::ConnectionError) do
          connection.with_connection do |inner|
            assert_same outer, inner
            raise PG::ConnectionBad, "server closed the connection unexpectedly"
          end
        end
      ensure
        outer.unstub(:status)
        outer.unstub(:reset)
      end
    end

    it "resets and runs the outermost block again, once, when a nested call loses the connection" do
      pooled = connection.with_connection { |conn| conn }
      pooled.expects(:reset).once
      outer_runs = 0
      inner_runs = []

      connection.with_connection do
        outer_runs += 1
        connection.with_connection { connection.with_connection { lose_first_run(inner_runs) } }
      end

      assert_equal 2, outer_runs
      assert_equal [1, 2], inner_runs
    end

    it "raises without another run when the outermost block's second run loses the connection in a nested call" do
      outer_runs = 0

      error = assert_raises(PGMQ::Errors::ConnectionError) do
        connection.with_connection do
          outer_runs += 1
          connection.with_connection { raise PG::ConnectionBad, "server closed the connection unexpectedly" }
        end
      end

      assert_equal 2, outer_runs
      assert_equal "Database connection error: server closed the connection unexpectedly", error.message
    end

    it "clears the checkout key when an async interrupt ends the block" do
      key = connection.instance_variable_get(:@checkout_key)
      interrupted = Class.new(StandardError)
      caller_thread = Thread.current

      assert_raises(interrupted) do
        connection.with_connection do
          assert_equal :held, Thread.current[key]
          caller_thread.raise(interrupted) # delivered the way Timeout delivers its error
          sleep 1
        end
      end

      assert_nil Thread.current[key]
      assert_equal "1", connection.with_connection { |conn| conn.exec("SELECT 1").getvalue(0, 0) }
    end

    it "does not run the block again when connecting fails with a lost-connection error" do
      attempts = 0
      failing = PGMQ::Connection.new(
        lambda {
          attempts += 1
          raise PG::ConnectionBad, "could not connect"
        },
        pool_size: 1
      )

      assert_raises(PGMQ::Errors::ConnectionError) { failing.with_connection { nil } }
      assert_equal 1, attempts
    end

    it "still runs the block again in a checkout made by another fiber" do
      runs = []
      outer_runs = 0

      connection.with_connection do
        outer_runs += 1
        Fiber.new { connection.with_connection { lose_first_run(runs) } }.resume
      end

      assert_equal [1, 2], runs, "the other fiber's checkout is outermost, so it runs its own block again"
      assert_equal 1, outer_runs, "this fiber's block must not run again for the other fiber's loss"
    end

    it "still runs the block again in a checkout made by another thread" do
      runs = []
      outer_runs = 0

      connection.with_connection do
        outer_runs += 1
        Thread.new { connection.with_connection { lose_first_run(runs) } }.join
      end

      assert_equal [1, 2], runs, "the other thread's checkout is outermost, so it runs its own block again"
      assert_equal 1, outer_runs, "this thread's block must not run again for the other thread's loss"
    end
  end

  describe "a connection lost in a nested call, against a real backend" do
    let(:admin) { PG.connect(TEST_DB_PARAMS) }

    after { admin.close }

    def terminate(client)
      admin.exec_params("SELECT pg_terminate_backend($1, 5000)", [client.with_connection(&:backend_pid)])
    end

    def stored(queue)
      admin.exec("SELECT count(*) FROM pgmq.q_#{queue}").getvalue(0, 0).to_i
    end

    def with_queues(client)
      queues = [unique_queue_name("src"), unique_queue_name("dst")]
      queues.each { |q| client.create(q) }
      yield(*queues)
    ensure
      queues.each { |q| client.drop_queue(q) rescue nil } # rubocop:disable Style/RescueModifier
    end

    it "resets the connection when the loss surfaced in a transaction wrapped by an outer with_connection" do
      client = PGMQ::Client.new(TEST_DB_PARAMS, pool_size: 1, auto_reconnect: false)

      with_queues(client) do |src, dst|
        msg_id = client.produce(src, '{"job":1}').to_i
        outer_runs = 0

        assert_raises(PGMQ::Errors::ConnectionError) do
          client.with_connection do
            outer_runs += 1
            client.transaction do |txn|
              txn.produce(dst, '{"job":1}')
              terminate(client)
              txn.delete(src, msg_id)
            end
          end
        end

        assert_equal 1, outer_runs
        assert_equal [1, 0], [stored(src), stored(dst)]
        assert_equal "1", client.with_connection { |conn| conn.exec("SELECT 1").getvalue(0, 0) }
      end
    ensure
      client&.connection&.close
    end

    it "runs the outer with_connection again as a whole when a wrapped transaction loses the connection once" do
      client = PGMQ::Client.new(TEST_DB_PARAMS, pool_size: 1)

      with_queues(client) do |src, dst|
        msg_id = client.produce(src, '{"job":1}').to_i
        outer_runs = 0

        client.with_connection do
          outer_runs += 1
          client.transaction do |txn|
            txn.produce(dst, '{"job":1}')
            terminate(client) if outer_runs == 1
            txn.delete(src, msg_id)
          end
        end

        assert_equal 2, outer_runs
        assert_equal [0, 1], [stored(src), stored(dst)]
      end
    ensure
      client&.connection&.close
    end

    it "resets the connection when the block rescued the nested call's loss and returned" do
      client = PGMQ::Client.new(TEST_DB_PARAMS, pool_size: 1, auto_reconnect: false)

      with_queues(client) do |src, _dst|
        outer_runs = 0

        client.with_connection do
          outer_runs += 1
          terminate(client)

          begin
            client.produce(src, '{"job":1}')
          rescue PGMQ::Errors::ConnectionError
            nil
          end
        end

        assert_equal 1, outer_runs
        assert_equal 0, stored(src)

        client.produce(src, '{"job":2}') # the next call gets a working connection

        assert_equal 1, stored(src)
      end
    ensure
      client&.connection&.close
    end

    it "neither resets nor re-runs when a call on another connection fails inside the block" do
      client = PGMQ::Client.new(TEST_DB_PARAMS, pool_size: 1)
      unreachable = PGMQ::Client.new(-> { raise PG::ConnectionBad, "could not connect to server" }, pool_size: 1)
      pooled = client.with_connection { |conn| conn }
      pooled.expects(:reset).never
      outer_runs = 0

      assert_raises(PGMQ::Errors::ConnectionError) do
        client.with_connection do
          outer_runs += 1
          unreachable.with_connection { nil }
        end
      end

      assert_equal 1, outer_runs
    ensure
      pooled&.unstub(:reset)
      client&.connection&.close
    end
  end

  describe "the first run's error after a re-run" do
    let(:connection) { PGMQ::Connection.new(TEST_DB_PARAMS, pool_size: 1, auto_reconnect: true) }
    let(:pooled) { connection.with_connection { |conn| conn } }

    after { connection.close }

    it "keeps the first run's error when both runs lose the connection" do
      runs = 0

      error = assert_raises(PGMQ::Errors::ConnectionError) do
        connection.with_connection do
          runs += 1
          raise PG::ConnectionBad, "server closed the connection unexpectedly" if runs == 1

          raise PG::UnableToSend, "no connection to the server"
        end
      end

      assert_equal 2, error.attempts
      assert_kind_of PG::ConnectionBad, error.first_error
      assert_equal "server closed the connection unexpectedly", error.first_error.message
      assert_kind_of PG::UnableToSend, error.cause
      assert_equal "Database connection error: no connection to the server", error.message
      assert_includes error.detailed_message, "(first attempt: server closed the connection unexpectedly)"
      assert_includes error.full_message(highlight: false), "(first attempt: server closed the connection unexpectedly)"
    end

    it "keeps the first run's error when the re-run fails with an error that is not a lost connection" do
      runs = 0

      error = assert_raises(PGMQ::Errors::ConnectionError) do
        connection.with_connection do |conn|
          runs += 1
          raise PG::ConnectionBad, "server closed the connection unexpectedly" if runs == 1

          conn.exec("SELECT * FROM pgmq_missing_table")
        end
      end

      assert_equal 2, error.attempts
      assert_equal "server closed the connection unexpectedly", error.first_error.message
      assert_kind_of PG::UndefinedTable, error.cause
    end

    it "has no first error and one attempt when the block ran once" do
      error = assert_raises(PGMQ::Errors::ConnectionError) do
        connection.with_connection { |conn| conn.exec("SELECT * FROM pgmq_missing_table") }
      end

      assert_equal 1, error.attempts
      assert_nil error.first_error
      refute_includes error.detailed_message, "first attempt"
    end

    it "has no first error and one attempt with auto_reconnect disabled" do
      connection = PGMQ::Connection.new(TEST_DB_PARAMS, pool_size: 1, auto_reconnect: false)

      error = assert_raises(PGMQ::Errors::ConnectionError) do
        connection.with_connection { raise PG::ConnectionBad, "server closed the connection unexpectedly" }
      end

      assert_equal 1, error.attempts
      assert_nil error.first_error
    ensure
      connection&.close
    end

    it "has no first error when the first attempt failed in the health check, before the block ran" do
      pooled.stubs(:finished?).returns(true).then.returns(false)
      pooled.stubs(:reset).raises(PG::ConnectionBad, "could not connect to server").then.returns(nil)
      runs = 0

      error = assert_raises(PGMQ::Errors::ConnectionError) do
        connection.with_connection do
          runs += 1
          raise PG::UnableToSend, "no connection to the server"
        end
      end

      assert_equal 1, runs
      assert_equal 2, error.attempts
      assert_nil error.first_error
    ensure
      pooled.unstub(:finished?)
      pooled.unstub(:reset)
    end

    it "keeps the first run's error when the re-run fails in the health check" do
      pooled.stubs(:status).returns(PG::CONNECTION_OK).then.returns(PG::CONNECTION_BAD)
      pooled.stubs(:reset).returns(nil).then.raises(PG::ConnectionBad, "could not connect to server")
      runs = 0

      error = assert_raises(PGMQ::Errors::ConnectionError) do
        connection.with_connection do
          runs += 1
          raise PG::ConnectionBad, "server closed the connection unexpectedly"
        end
      end

      assert_equal 1, runs
      assert_equal 2, error.attempts
      assert_equal "server closed the connection unexpectedly", error.first_error.message
      assert_equal "Database connection error: could not connect to server", error.message
    ensure
      pooled.unstub(:status)
      pooled.unstub(:reset)
    end

    it "re-raises a ConnectionError subclass from the re-run unchanged" do
      custom = Class.new(PGMQ::Errors::ConnectionError)
      raised = custom.new("custom")
      runs = 0

      error = assert_raises(custom) do
        connection.with_connection do
          runs += 1
          raise raised if runs == 2

          connection.with_connection { raise PG::ConnectionBad, "server closed the connection unexpectedly" }
        end
      end

      assert_equal 2, runs
      assert_same raised, error
    end

    it "keeps the first run's error when the re-run's nested call fails with an error that is not a lost connection" do
      runs = 0

      error = assert_raises(PGMQ::Errors::ConnectionError) do
        connection.with_connection do
          runs += 1
          connection.with_connection do |conn|
            raise PG::ConnectionBad, "server closed the connection unexpectedly" if runs == 1

            conn.exec("SELECT * FROM pgmq_missing_table")
          end
        end
      end

      assert_equal 2, error.attempts
      assert_equal "server closed the connection unexpectedly", error.first_error.message
      assert_kind_of PG::UndefinedTable, error.cause
      assert_match(/\ADatabase connection error: ERROR:  relation "pgmq_missing_table" does not exist/, error.message)
    end
  end

  describe "verify_connection! (private)" do
    let(:connection) { PGMQ::Connection.new(TEST_DB_PARAMS, pool_size: 1) }

    after { connection.close }

    it "resets connections that are closed client-side (finished? is true)" do
      pg_conn = PG.connect(TEST_DB_PARAMS)
      pg_conn.close

      assert_predicate pg_conn, :finished?

      connection.send(:verify_connection!, pg_conn)

      refute_predicate pg_conn, :finished?, "expected verify_connection! to reset a finished connection"
      assert_equal "1", pg_conn.exec("SELECT 1").getvalue(0, 0)
    ensure
      pg_conn.close if pg_conn && !pg_conn.finished?
    end

    it "resets connections whose status is CONNECTION_BAD without finished? flipping true" do
      pg_conn = PG.connect(TEST_DB_PARAMS)

      # Simulate a server-initiated disconnect (PgBouncer idle timeout, admin
      # kill, TCP RST) where the cached PG::Connection is still alive enough
      # that finished? returns false but status reports CONNECTION_BAD.
      # Return CONNECTION_BAD for the first query only so the subsequent
      # reset (which re-checks status) can succeed.
      pg_conn.stubs(:status).returns(PG::CONNECTION_BAD, PG::CONNECTION_OK)
      pg_conn.expects(:reset).once.returns(pg_conn)

      connection.send(:verify_connection!, pg_conn)
    ensure
      pg_conn.close if pg_conn && !pg_conn.finished?
    end

    it "resets connections in an intermediate state (CONNECTION_STARTED) without finished? flipping true" do
      pg_conn = PG.connect(TEST_DB_PARAMS)

      # Simulate a reset or connect interrupted before it completed (e.g. a Thread#raise during the polling loop):
      # the connection is neither finished nor CONNECTION_BAD, but libpq refuses to send on it.
      pg_conn.stubs(:status).returns(PG::CONNECTION_STARTED, PG::CONNECTION_OK)
      pg_conn.expects(:reset).once.returns(pg_conn)

      connection.send(:verify_connection!, pg_conn)
    ensure
      pg_conn.close if pg_conn && !pg_conn.finished?
    end

    it "resets connections in any other non-OK state (CONNECTION_MADE)" do
      pg_conn = PG.connect(TEST_DB_PARAMS)

      pg_conn.stubs(:status).returns(PG::CONNECTION_MADE, PG::CONNECTION_OK)
      pg_conn.expects(:reset).once.returns(pg_conn)

      connection.send(:verify_connection!, pg_conn)
    ensure
      pg_conn.close if pg_conn && !pg_conn.finished?
    end

    it "does not touch healthy connections" do
      pg_conn = PG.connect(TEST_DB_PARAMS)
      pg_conn.expects(:reset).never

      connection.send(:verify_connection!, pg_conn)
    ensure
      pg_conn&.close
    end
  end

  describe "connection lifecycle" do
    it "closes all connections properly" do
      client = PGMQ::Client.new(@conn_params, pool_size: 3)

      # Use connections
      3.times { client.list_queues }

      # Close should work without errors
      client.close

      # Further operations should fail
      assert_raises(PGMQ::Errors::ConnectionError) do
        client.list_queues
      end
    end

    it "handles closing with connections in use" do
      client = PGMQ::Client.new(@conn_params, pool_size: 2)

      thread = Thread.new do
        client.instance_variable_get(:@connection).with_connection do |_conn|
          sleep 0.5
        end
      end

      sleep 0.1 # Let thread acquire connection

      # Close while connection is in use
      client.close

      thread.join
    end
  end
end
