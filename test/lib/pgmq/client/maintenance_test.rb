# frozen_string_literal: true

describe PGMQ::Client::Maintenance do
  before { setup_client_and_queue }
  after { teardown_client_and_queue }

  describe "#purge_queue" do
    it "purges all messages from queue" do
      batch = [to_json_msg({ a: 1 }), to_json_msg({ b: 2 }), to_json_msg({ c: 3 })]
      @client.produce_batch(@queue_name, batch)

      count = @client.purge_queue(@queue_name)

      assert_equal "3", count

      msg = @client.read(@queue_name, vt: 30)

      assert_nil msg
    end

    it "returns 0 for empty queue" do
      count = @client.purge_queue(@queue_name)

      assert_equal "0", count
    end
  end

  describe "#enable_notify_insert" do
    it "enables notifications on the queue" do
      @client.enable_notify_insert(@queue_name)
    end

    it "accepts custom throttle interval" do
      @client.enable_notify_insert(@queue_name, throttle_interval_ms: 1000)
    end

    it "accepts zero throttle interval for immediate notifications" do
      @client.enable_notify_insert(@queue_name, throttle_interval_ms: 0)
    end

    it "raises error for invalid queue name" do
      assert_raises(PGMQ::Errors::InvalidQueueNameError) do
        @client.enable_notify_insert("123invalid")
      end
    end
  end

  describe "#list_notify_insert_throttles" do
    it "returns an empty array when no queues have notifications enabled" do
      result = @client.list_notify_insert_throttles

      assert_instance_of Array, result
      assert result.none? { |t| t.queue_name == @queue_name }
    end

    it "includes the queue after enable_notify_insert is called" do
      @client.enable_notify_insert(@queue_name, throttle_interval_ms: 500)

      result = @client.list_notify_insert_throttles
      throttle = result.find { |t| t.queue_name == @queue_name }

      refute_nil throttle
      assert_equal "500", throttle.throttle_interval_ms
    ensure
      @client.disable_notify_insert(@queue_name)
    end

    it "reflects updated throttle interval after update_notify_insert" do
      @client.enable_notify_insert(@queue_name, throttle_interval_ms: 500)
      @client.update_notify_insert(@queue_name, throttle_interval_ms: 100)

      result = @client.list_notify_insert_throttles
      throttle = result.find { |t| t.queue_name == @queue_name }

      assert_equal "100", throttle.throttle_interval_ms
    ensure
      @client.disable_notify_insert(@queue_name)
    end

    it "returns NotifyThrottle instances" do
      @client.enable_notify_insert(@queue_name)

      result = @client.list_notify_insert_throttles

      assert result.all? { |t| t.is_a?(PGMQ::NotifyThrottle) }
    ensure
      @client.disable_notify_insert(@queue_name)
    end

    it "no longer includes queue after disable_notify_insert" do
      @client.enable_notify_insert(@queue_name)
      @client.disable_notify_insert(@queue_name)

      result = @client.list_notify_insert_throttles

      assert result.none? { |t| t.queue_name == @queue_name }
    end
  end

  describe "#update_notify_insert" do
    it "updates the throttle interval on an enabled notification trigger" do
      @client.enable_notify_insert(@queue_name, throttle_interval_ms: 500)
      @client.update_notify_insert(@queue_name, throttle_interval_ms: 100)
    end

    it "accepts zero to remove throttling" do
      @client.enable_notify_insert(@queue_name)
      @client.update_notify_insert(@queue_name, throttle_interval_ms: 0)
    end

    it "raises error for invalid queue name" do
      assert_raises(PGMQ::Errors::InvalidQueueNameError) do
        @client.update_notify_insert("123invalid", throttle_interval_ms: 250)
      end
    end
  end

  describe "#disable_notify_insert" do
    it "disables notifications on the queue" do
      @client.enable_notify_insert(@queue_name)
      @client.disable_notify_insert(@queue_name)
    end

    it "raises error for invalid queue name" do
      assert_raises(PGMQ::Errors::InvalidQueueNameError) do
        @client.disable_notify_insert("123invalid")
      end
    end
  end

  describe "#wait_for_notify" do
    it "returns nil when timeout expires with no notification" do
      result = @client.wait_for_notify(@queue_name, timeout: 0.1)

      assert_nil result
    end

    it "receives a notification sent from another thread" do
      queue_name = @queue_name
      channel = "pgmq.q_#{queue_name}.INSERT"

      Thread.new do
        sleep 0.1
        @client.with_connection { |c| c.exec("NOTIFY \"#{channel}\"") }
      end

      result = @client.wait_for_notify(queue_name, timeout: 3)

      refute_nil result
    end

    it "yields channel, pid, and payload to the block" do
      queue_name = @queue_name
      channel = "pgmq.q_#{queue_name}.INSERT"
      yielded_channel = nil
      yielded_pid = nil

      Thread.new do
        sleep 0.1
        @client.with_connection { |c| c.exec("NOTIFY \"#{channel}\", 'hello'") }
      end

      @client.wait_for_notify(queue_name, timeout: 3) do |ch, pid, _payload|
        yielded_channel = ch
        yielded_pid = pid
      end

      assert_equal channel, yielded_channel
      assert_kind_of Integer, yielded_pid
    end

    it "unlistens even when an exception is raised inside the block" do
      queue_name = @queue_name
      channel = "pgmq.q_#{queue_name}.INSERT"

      Thread.new do
        sleep 0.1
        @client.with_connection { |c| c.exec("NOTIFY \"#{channel}\"") }
      end

      assert_raises(RuntimeError) do
        @client.wait_for_notify(queue_name, timeout: 3) { raise "boom" }
      end

      # Connection should be returned to pool and UNLISTEN should have fired;
      # a subsequent call must not hang or error
      result = @client.wait_for_notify(queue_name, timeout: 0.1)

      assert_nil result
    end

    it "works end-to-end with enable_notify_insert" do
      @client.enable_notify_insert(@queue_name)
      queue_name = @queue_name

      Thread.new do
        sleep 0.2
        @client.produce(queue_name, '{"event":"test"}')
      end

      result = @client.wait_for_notify(@queue_name, timeout: 3)

      refute_nil result
    ensure
      @client.disable_notify_insert(@queue_name)
    end

    it "raises error for invalid queue name" do
      assert_raises(PGMQ::Errors::InvalidQueueNameError) do
        @client.wait_for_notify("123invalid")
      end
    end
  end

  describe "#convert_archive_partitioned" do
    it "raises error for invalid queue name" do
      assert_raises(PGMQ::Errors::InvalidQueueNameError) do
        @client.convert_archive_partitioned("123invalid")
      end
    end

    it "returns nil when archive table does not exist (early return before pg_partman is touched)" do
      # pgmq checks table existence first; a missing archive table returns without error regardless
      # of whether pg_partman is installed - this verifies that early-return path
      result = @client.convert_archive_partitioned("nonexistent_queue_xyz")

      assert_nil result
    end

    describe "without pg_partman" do
      before do
        @no_partman_client = create_no_partman_client
        @no_partman_client.create(@queue_name)
      end

      after do
        @no_partman_client.drop_queue(@queue_name)
        @no_partman_client.close
      end

      it "raises ConnectionError when archive table exists but pg_partman is not installed" do
        refute pg_partman_available?(@no_partman_client)

        msg_id = @no_partman_client.produce(@queue_name, to_json_msg({ x: 1 }))
        @no_partman_client.archive(@queue_name, msg_id)

        assert_raises(PGMQ::Errors::ConnectionError) do
          @no_partman_client.convert_archive_partitioned(@queue_name)
        end
      end
    end

    it "converts archive table and it becomes partitioned" do
      skip "pg_partman not installed" unless pg_partman_available?(@client)

      msg_id = @client.produce(@queue_name, to_json_msg({ x: 1 }))
      @client.archive(@queue_name, msg_id)

      @client.convert_archive_partitioned(@queue_name)

      is_partitioned = @client.with_connection do |conn|
        result = conn.exec_params(
          "SELECT relkind FROM pg_class " \
          "JOIN pg_namespace ON pg_namespace.oid = pg_class.relnamespace " \
          "WHERE nspname = 'pgmq' AND relname = $1",
          ["a_#{@queue_name}"]
        )
        result.ntuples.positive? && result[0]["relkind"] == "p"
      end

      assert is_partitioned, "archive table should be partitioned (relkind='p') after conversion"
    end

    it "converts archive table with custom partition and retention intervals" do
      skip "pg_partman not installed" unless pg_partman_available?(@client)

      @client.convert_archive_partitioned(@queue_name,
        partition_interval: "1 day",
        retention_interval: "30 days",
        leading_partition: 5)

      is_partitioned = @client.with_connection do |conn|
        result = conn.exec_params(
          "SELECT relkind FROM pg_class " \
          "JOIN pg_namespace ON pg_namespace.oid = pg_class.relnamespace " \
          "WHERE nspname = 'pgmq' AND relname = $1",
          ["a_#{@queue_name}"]
        )
        result.ntuples.positive? && result[0]["relkind"] == "p"
      end

      config = @client.with_connection do |conn|
        schema = conn.exec("SELECT extnamespace::regnamespace AS name FROM pg_extension WHERE extname = 'pg_partman'")
        conn.exec_params(
          "SELECT partition_interval, retention FROM #{schema[0]["name"]}.part_config WHERE parent_table = $1",
          ["pgmq.a_#{@queue_name}"]
        )[0]
      end

      assert is_partitioned
      assert_equal "1 day", config["partition_interval"]
      assert_equal "30 days", config["retention"]
    end

    it "is idempotent when archive table is already partitioned" do
      skip "pg_partman not installed" unless pg_partman_available?(@client)

      @client.convert_archive_partitioned(@queue_name)

      result = @client.convert_archive_partitioned(@queue_name)

      assert_nil result
    end
  end
end
