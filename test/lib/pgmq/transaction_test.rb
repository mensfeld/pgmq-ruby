# frozen_string_literal: true

describe PGMQ::Transaction do
  context "with mocked connections" do
    before do
      @client = PGMQ::Client.new(TEST_DB_PARAMS)
      @mock_pool_conn = stub_everything("pool_conn")
      @client.connection.stubs(:with_connection).yields(@mock_pool_conn)
    end

    describe "#transaction" do
      it "yields a transactional client" do
        @mock_pool_conn.stubs(:transaction).yields

        yielded = nil
        @client.transaction { |txn| yielded = txn }

        assert_kind_of PGMQ::Transaction::TransactionalClient, yielded
      end

      it "executes block within a database transaction" do
        # Need proper block return value propagation (mocha yields doesn't do this)
        conn = @mock_pool_conn
        conn.define_singleton_method(:transaction) { |&blk| blk.call }
        @client.connection.unstub(:with_connection)
        @client.connection.define_singleton_method(:with_connection) { |&blk| blk.call(conn) }

        result = @client.transaction do |_txn_client|
          "transaction_result"
        end

        assert_equal "transaction_result", result
      end

      it "rolls back on error" do
        @mock_pool_conn.stubs(:transaction).raises(PG::Error.new("test error"))

        e = assert_raises(PGMQ::Errors::ConnectionError) do
          @client.transaction { |txn_client| }
        end
        assert_match(/Transaction failed/, e.message)
      end
    end

    describe PGMQ::Transaction::TransactionalClient do
      before do
        @parent_client = PGMQ::Client.new(TEST_DB_PARAMS)
        @txn_conn = mock("txn_conn")
        @txn_client = PGMQ::Transaction::TransactionalClient.new(@parent_client, @txn_conn)
      end

      describe "#method_missing" do
        it "delegates to parent client" do
          @parent_client.stubs(:respond_to?).with(:list_queues, true).returns(true)
          @parent_client.stubs(:list_queues).returns([])

          result = @txn_client.list_queues

          assert_equal [], result
        end

        it "passes through method arguments" do
          @parent_client.stubs(:respond_to?).with(:create, true).returns(true)
          @parent_client.expects(:create).with("test_queue")

          @txn_client.create("test_queue")
        end

        it "raises NoMethodError for undefined methods" do
          assert_raises(NoMethodError) { @txn_client.undefined_method }
        end
      end

      describe "#respond_to_missing?" do
        it "returns true for methods parent responds to" do
          @parent_client.stubs(:respond_to?).with(:create, false).returns(true)

          assert_respond_to @txn_client, :create
        end

        it "returns false for methods parent does not respond to" do
          @parent_client.stubs(:respond_to?).with(:undefined, false).returns(false)

          refute_respond_to @txn_client, :undefined
        end
      end
    end
  end

  context "with real database" do
    before do
      @client = create_test_client
      @queue1 = unique_queue_name("txn1")
      @queue2 = unique_queue_name("txn2")
      ensure_test_queue(@client, @queue1)
      ensure_test_queue(@client, @queue2)
    end

    after do
      begin
        @client.drop_queue(@queue1)
      rescue
        nil
      end
      begin
        @client.drop_queue(@queue2)
      rescue
        nil
      end
      @client.close
    end

    describe "successful transactions" do
      it "commits messages to multiple queues atomically" do
        @client.transaction do |txn|
          txn.produce(@queue1, to_json_msg({ data: "message1" }))
          txn.produce(@queue2, to_json_msg({ data: "message2" }))
        end

        # Both messages should be committed
        msg1 = @client.read(@queue1, vt: 30)
        msg2 = @client.read(@queue2, vt: 30)

        refute_nil msg1
        assert_equal "message1", JSON.parse(msg1.message)["data"]
        refute_nil msg2
        assert_equal "message2", JSON.parse(msg2.message)["data"]
      end

      it "allows read and delete within transaction" do
        @client.produce(@queue1, to_json_msg({ order_id: 123 }))

        @client.transaction do |txn|
          msg = txn.read(@queue1, vt: 30)

          refute_nil msg
          txn.delete(@queue1, msg.msg_id)
        end

        # Message should be deleted
        msg = @client.read(@queue1, vt: 30)

        assert_nil msg
      end

      it "supports archive operations in transaction" do
        msg_id = @client.produce(@queue1, to_json_msg({ data: "to_archive" }))

        @client.transaction do |txn|
          txn.archive(@queue1, msg_id)
        end

        # Message should be archived (not in main queue)
        msg = @client.read(@queue1, vt: 30)

        assert_nil msg
      end

      it "returns transaction block result" do
        result = @client.transaction do |txn|
          txn.produce(@queue1, to_json_msg({ test: "data" }))
          "transaction_result"
        end

        assert_equal "transaction_result", result
      end
    end

    describe "transaction rollback" do
      it "rolls back on raised exception" do
        e = assert_raises(PGMQ::Errors::ConnectionError) do
          @client.transaction do |txn|
            txn.produce(@queue1, to_json_msg({ data: "will_rollback" }))
            raise "Test error"
          end
        end
        assert_match(/Transaction failed/, e.message)

        # Message should not be persisted
        msg = @client.read(@queue1, vt: 30)

        assert_nil msg
      end

      it "rolls back all queue operations on error" do
        assert_raises(PGMQ::Errors::ConnectionError) do
          @client.transaction do |txn|
            txn.produce(@queue1, to_json_msg({ data: "message1" }))
            txn.produce(@queue2, to_json_msg({ data: "message2" }))
            raise StandardError, "Rollback trigger"
          end
        end

        # Neither message should be persisted
        msg1 = @client.read(@queue1, vt: 30)
        msg2 = @client.read(@queue2, vt: 30)

        assert_nil msg1
        assert_nil msg2
      end

      it "does not persist messages after rollback" do
        # Send message outside transaction first
        @client.produce(@queue1, to_json_msg({ data: "before_txn" }))

        assert_raises(PGMQ::Errors::ConnectionError) do
          @client.transaction do |txn|
            txn.produce(@queue1, to_json_msg({ data: "in_txn" }))
            raise "Rollback"
          end
        end

        # Only the first message should exist
        msg1 = @client.read(@queue1, vt: 30)

        assert_equal "before_txn", JSON.parse(msg1.message)["data"]

        msg2 = @client.read(@queue1, vt: 30)

        assert_nil msg2
      end

      it "properly handles PG::Error during transaction" do
        e = assert_raises(PGMQ::Errors::ConnectionError) do
          @client.transaction do |txn|
            txn.produce(@queue1, to_json_msg({ data: "test" }))
            # Trigger a PG error by using invalid SQL
            txn.connection.with_connection do |conn|
              conn.exec("INVALID SQL STATEMENT")
            end
          end
        end
        assert_match(/Transaction failed/, e.message)

        # Message should not be persisted
        msg = @client.read(@queue1, vt: 30)

        assert_nil msg
      end
    end

    describe "ownership" do
      it "raises when used from another thread and rolls back" do
        thread_error = nil

        assert_raises(PGMQ::Errors::ConnectionError) do
          @client.transaction do |txn|
            Thread.new do
              txn.produce(@queue1, to_json_msg({ data: "from_thread" }))
            rescue PGMQ::Errors::TransactionError => e
              thread_error = e
            end.join

            raise "Rollback"
          end
        end

        assert_kind_of PGMQ::Errors::TransactionError, thread_error
        assert_match(/another thread or fiber/, thread_error.message)
        assert_nil @client.read(@queue1, vt: 30)
      end

      it "raises when used from another fiber and rolls back" do
        fiber_error = nil

        assert_raises(PGMQ::Errors::ConnectionError) do
          @client.transaction do |txn|
            Fiber.new do
              txn.produce(@queue1, to_json_msg({ data: "from_fiber" }))
            rescue PGMQ::Errors::TransactionError => e
              fiber_error = e
            end.resume

            raise "Rollback"
          end
        end

        assert_kind_of PGMQ::Errors::TransactionError, fiber_error
        assert_nil @client.read(@queue1, vt: 30)
      end

      it "propagates an unrescued TransactionError without wrapping it" do
        assert_raises(PGMQ::Errors::TransactionError) do
          @client.transaction do |txn|
            thread = Thread.new do
              Thread.current.report_on_exception = false
              txn.produce(@queue1, to_json_msg({ data: "from_thread" }))
            end
            thread.value
          end
        end

        assert_nil @client.read(@queue1, vt: 30)
      end

      it "raises on with_connection from another thread" do
        thread_error = nil

        @client.transaction do |txn|
          Thread.new do
            txn.with_connection { |conn| conn.exec("SELECT 1") }
          rescue PGMQ::Errors::TransactionError => e
            thread_error = e
          end.join
        end

        assert_kind_of PGMQ::Errors::TransactionError, thread_error
      end

      it "raises when used after the transaction ended" do
        leaked = @client.transaction { |txn| txn }

        e = assert_raises(PGMQ::Errors::TransactionError) do
          leaked.produce(@queue1, to_json_msg({ data: "after_commit" }))
        end
        assert_match(/already ended/, e.message)
        assert_nil @client.read(@queue1, vt: 30)
      end
    end

    describe "a connection lost between two calls" do
      before { @admin = PG.connect(TEST_DB_PARAMS) }
      after { @admin.close }

      # Terminates the transaction's backend and waits until it is gone, as a failover or pooler restart would
      def terminate_backend(txn)
        @admin.exec_params("SELECT pg_terminate_backend($1, 5000)", [txn.with_connection(&:backend_pid)])
      end

      def stored(queue)
        @admin.exec("SELECT count(*) FROM pgmq.q_#{queue}").getvalue(0, 0).to_i
      end

      # A message move: produce on the target, then delete from the source
      def move(client, msg_id, runs, lose_on:)
        client.transaction do |txn|
          runs << runs.size + 1
          txn.produce(@queue2, to_json_msg({ job: 1 }))
          terminate_backend(txn) if lose_on.include?(runs.size)
          txn.delete(@queue1, msg_id)
        end
      end

      it "commits nothing when the connection is lost on every run" do
        msg_id = @client.produce(@queue1, to_json_msg({ job: 1 })).to_i
        runs = []

        assert_raises(PGMQ::Errors::ConnectionError) { move(@client, msg_id, runs, lose_on: [1, 2]) }

        assert_equal 1, stored(@queue1), "the source message must stay"
        assert_equal 0, stored(@queue2), "the target must stay empty"
        assert_equal [1, 2], runs, "expected the whole block to run once more from BEGIN"
      end

      it "keeps the first run's error and both attempts when a call loses the connection on every run" do
        msg_id = @client.produce(@queue1, to_json_msg({ job: 1 })).to_i

        error = assert_raises(PGMQ::Errors::ConnectionError) { move(@client, msg_id, [], lose_on: [1, 2]) }

        assert_match(/\ATransaction failed: /, error.message)
        assert_equal 2, error.attempts
        assert_kind_of PG::Error, error.first_error
        assert_match(/terminating connection|server closed the connection/, error.first_error.message,
          "the first run's error is the delete's lost connection, not the ROLLBACK's")
      end

      it "keeps the nested call's lost error when the second run raises an application error" do
        msg_id = @client.produce(@queue1, to_json_msg({ job: 1 })).to_i
        runs = 0

        error = assert_raises(PGMQ::Errors::ConnectionError) do
          @client.transaction do |txn|
            runs += 1
            raise ArgumentError, "order exists" if runs == 2

            txn.produce(@queue2, to_json_msg({ job: 1 }))
            terminate_backend(txn)
            txn.delete(@queue1, msg_id)
          end
        end

        assert_equal "Transaction failed: order exists", error.message
        assert_equal 2, error.attempts
        assert_match(/terminating connection|server closed the connection/, error.first_error.message)
      end

      it "keeps the first run's error when COMMIT loses the connection and the second run raises an application error" do
        runs = 0

        error = assert_raises(PGMQ::Errors::ConnectionError) do
          @client.transaction do |txn|
            runs += 1
            raise "order exists" if runs == 2

            txn.produce(@queue2, to_json_msg({ job: 1 }))
            terminate_backend(txn)
          end
        end

        assert_equal "Transaction failed: order exists", error.message
        assert_equal 2, error.attempts
        assert_kind_of PG::Error, error.first_error
        refute_kind_of PG::UndefinedTable, error.first_error
      end

      it "keeps the first run's error when the reconnect fails before the second run" do
        runs = 0
        pooled = @client.connection.with_connection { |conn| conn }

        error = assert_raises(PGMQ::Errors::ConnectionError) do
          @client.transaction do |txn|
            runs += 1
            txn.produce(@queue2, to_json_msg({ job: 1 }))
            terminate_backend(txn)
            pooled.stubs(:reset).raises(PG::ConnectionBad, "connection to server failed: Connection refused")
          end
        end

        assert_equal 1, runs
        assert_equal 2, error.attempts
        assert_kind_of PG::Error, error.first_error
        assert_includes error.message, "Connection refused"
        refute_includes error.first_error.message, "Connection refused"
      ensure
        pooled&.unstub(:reset)
      end

      it "keeps the first run's error when the pool times out before the second run" do
        runs = 0
        pool = @client.connection.pool
        real_with = pool.method(:with)
        checkout_key = @client.connection.instance_variable_get(:@checkout_key)
        outermost_checkouts = 0
        pool.define_singleton_method(:with) do |*args, **kwargs, &blk|
          unless Thread.current[checkout_key] # nested calls reuse the outermost checkout's connection
            outermost_checkouts += 1
            raise ConnectionPool::TimeoutError, "timed out" if outermost_checkouts == 2
          end

          real_with.call(*args, **kwargs, &blk)
        end

        error = assert_raises(PGMQ::Errors::ConnectionError) do
          @client.transaction do |txn|
            runs += 1
            txn.produce(@queue2, to_json_msg({ job: 1 }))
            terminate_backend(txn)
          end
        end

        assert_equal 1, runs
        assert_equal 2, error.attempts
        assert_kind_of PG::Error, error.first_error
        assert_match(/Connection pool timeout/, error.message)
      ensure
        pool.singleton_class.send(:remove_method, :with) if pool.singleton_methods.include?(:with)
      end

      it "does not take an error the caller is handling as the first run's error" do
        error = nil

        begin
          @client.with_connection { |conn| conn.exec("SELECT * FROM pgmq_stale_unrelated_table") }
        rescue PGMQ::Errors::ConnectionError
          error = assert_raises(PGMQ::Errors::ConnectionError) do
            @client.transaction do |txn|
              txn.produce(@queue2, to_json_msg({ job: 1 }))
              terminate_backend(txn)
            end
          end
        end

        assert_equal 2, error.attempts
        refute_kind_of PG::UndefinedTable, error.first_error
        assert_kind_of PG::Error, error.first_error
      end

      it "keeps the lost call's error when the block swallowed it and then raised" do
        msg_id = @client.produce(@queue1, to_json_msg({ job: 1 })).to_i
        runs = 0

        error = assert_raises(PGMQ::Errors::ConnectionError) do
          @client.transaction do |txn|
            runs += 1
            raise ArgumentError, "gave up" if runs == 2

            terminate_backend(txn)
            begin
              txn.delete(@queue1, msg_id)
            rescue PGMQ::Errors::ConnectionError
              nil
            end
            raise ArgumentError, "gave up"
          end
        end

        assert_equal 2, error.attempts
        assert_match(/terminating connection|server closed the connection/, error.first_error.message)
      end

      it "does not take re-run details from another connection's error raised in its only run" do
        foreign = PGMQ::Errors::ConnectionError.new("foreign", first_error: PG::ConnectionBad.new("x"), attempts: 2)

        error = assert_raises(PGMQ::Errors::ConnectionError) { @client.transaction { raise foreign } }

        assert_equal "Transaction failed: foreign", error.message
        assert_equal 1, error.attempts
        assert_nil error.first_error
      end

      it "keeps the first run's error and both attempts when COMMIT loses the connection on every run" do
        runs = 0

        error = assert_raises(PGMQ::Errors::ConnectionError) do
          @client.transaction do |txn|
            runs += 1
            txn.produce(@queue2, to_json_msg({ job: 1 }))
            terminate_backend(txn)
          end
        end

        assert_equal 2, runs
        assert_equal 2, error.attempts
        assert_kind_of PG::Error, error.first_error
        refute_same error.cause.cause, error.first_error, "the first run's COMMIT error, not the second's"
        assert_equal 0, stored(@queue2)
      end

      it "has no first error and one attempt when the block fails without losing the connection" do
        error = assert_raises(PGMQ::Errors::ConnectionError) do
          @client.transaction { |txn| txn.with_connection { |conn| conn.exec("SELECT * FROM pgmq_missing_table") } }
        end

        assert_equal 1, error.attempts
        assert_nil error.first_error
      end

      it "runs the whole block again from BEGIN when only the first run loses the connection" do
        msg_id = @client.produce(@queue1, to_json_msg({ job: 1 })).to_i
        runs = []

        move(@client, msg_id, runs, lose_on: [1])

        assert_equal 0, stored(@queue1)
        assert_equal 1, stored(@queue2)
        assert_equal [1, 2], runs
      end

      it "commits nothing with a callable pool when the connection is lost on every run" do
        callable_client = PGMQ::Client.new(-> { PG.connect(TEST_DB_PARAMS) }, pool_size: 1)
        msg_id = callable_client.produce(@queue1, to_json_msg({ job: 1 })).to_i
        runs = []

        assert_raises(PGMQ::Errors::ConnectionError) { move(callable_client, msg_id, runs, lose_on: [1, 2]) }

        assert_equal 1, stored(@queue1)
        assert_equal 0, stored(@queue2)
        assert_equal [1, 2], runs
      ensure
        callable_client&.connection&.close
      end

      it "runs the whole block again from BEGIN with a callable pool when only the first run loses the connection" do
        callable_client = PGMQ::Client.new(-> { PG.connect(TEST_DB_PARAMS) }, pool_size: 1)
        msg_id = callable_client.produce(@queue1, to_json_msg({ job: 1 })).to_i
        runs = []

        move(callable_client, msg_id, runs, lose_on: [1])

        assert_equal 0, stored(@queue1)
        assert_equal 1, stored(@queue2)
        assert_equal [1, 2], runs
      ensure
        callable_client&.connection&.close
      end

      it "does not run a later call outside the transaction after the block rescued the lost connection" do
        assert_raises(PGMQ::Errors::ConnectionError) do
          @client.transaction do |txn|
            txn.produce(@queue1, to_json_msg({ call: 1 }))
            terminate_backend(txn)

            begin
              txn.produce(@queue1, to_json_msg({ call: 2 }))
            rescue PGMQ::Errors::ConnectionError
              nil
            end

            txn.produce(@queue2, to_json_msg({ call: 3 }))
          end
        end

        assert_equal 0, stored(@queue1)
        assert_equal 0, stored(@queue2)
      end
    end

    describe "connection management" do
      it "does not leak connections from transaction" do
        pool_size_before = @client.connection.pool.available

        10.times do
          @client.transaction do |txn|
            txn.produce(@queue1, to_json_msg({ iteration: "test" }))
          end
        end

        # Clean up messages
        @client.purge_queue(@queue1)

        pool_size_after = @client.connection.pool.available

        assert_equal pool_size_before, pool_size_after
      end
    end
  end
end
