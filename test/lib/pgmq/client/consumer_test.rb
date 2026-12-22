# frozen_string_literal: true

describe PGMQ::Client::Consumer do
  before { setup_client_and_queue }
  after { teardown_client_and_queue }

  describe "#read" do
    it "reads a message from the queue" do
      message_data = { order_id: 123, status: "pending" }
      msg_id = @client.produce(@queue_name, to_json_msg(message_data))

      msg = @client.read(@queue_name, vt: 30)

      assert_kind_of PGMQ::Message, msg
      assert_equal msg_id, msg.msg_id
      assert_equal({ "order_id" => 123, "status" => "pending" }, JSON.parse(msg.message))
    end

    it "returns last_read_at as nil or timestamp depending on PGMQ version" do
      # The last_read_at field was added in PGMQ v1.8.1
      # For older versions it will be nil, for newer versions it will be a timestamp
      @client.produce(@queue_name, to_json_msg({ test: 1 }))

      msg = @client.read(@queue_name, vt: 30)

      assert_respond_to msg, :last_read_at
      # last_read_at can be nil (older PGMQ) or a timestamp string (PGMQ v1.8.1+)
      assert(msg.last_read_at.nil? || msg.last_read_at.is_a?(String))
    end

    it "returns nil when queue is empty" do
      msg = @client.read(@queue_name, vt: 30)

      assert_nil msg
    end

    it "handles conditional JSONB filtering by single key-value" do
      @client.produce(@queue_name, to_json_msg({ status: "pending", priority: "high" }))
      @client.produce(@queue_name, to_json_msg({ status: "completed", priority: "low" }))

      msg = @client.read(@queue_name, vt: 30, conditional: { status: "pending" })

      refute_nil msg
      assert_equal "pending", JSON.parse(msg.message)["status"]
    end

    it "handles conditional filtering with multiple conditions (AND logic)" do
      @client.produce(@queue_name, to_json_msg({ status: "pending", priority: "high" }))
      @client.produce(@queue_name, to_json_msg({ status: "pending", priority: "low" }))
      @client.produce(@queue_name, to_json_msg({ status: "completed", priority: "high" }))

      msg = @client.read(@queue_name, vt: 30, conditional: { status: "pending", priority: "high" })

      refute_nil msg
      assert_equal "pending", JSON.parse(msg.message)["status"]
      assert_equal "high", JSON.parse(msg.message)["priority"]
    end

    it "handles conditional filtering with nested objects" do
      @client.produce(@queue_name, to_json_msg({ user: { role: "admin", active: true } }))
      @client.produce(@queue_name, to_json_msg({ user: { role: "user", active: true } }))

      msg = @client.read(@queue_name, vt: 30, conditional: { user: { role: "admin" } })

      refute_nil msg
      assert_equal "admin", JSON.parse(msg.message)["user"]["role"]
    end

    it "returns nil when no messages match condition" do
      @client.produce(@queue_name, to_json_msg({ status: "pending" }))

      msg = @client.read(@queue_name, vt: 30, conditional: { status: "completed" })

      assert_nil msg
    end

    it "preserves visibility timeout with filtering" do
      @client.produce(@queue_name, to_json_msg({ status: "pending" }))

      msg1 = @client.read(@queue_name, vt: 2, conditional: { status: "pending" })

      refute_nil msg1

      msg2 = @client.read(@queue_name, vt: 2, conditional: { status: "pending" })

      assert_nil msg2

      sleep 2.5
      msg3 = @client.read(@queue_name, vt: 30, conditional: { status: "pending" })

      refute_nil msg3
    end
  end

  describe "#read_batch" do
    it "reads multiple messages from the queue" do
      messages = [
        to_json_msg({ id: 1, data: "first" }),
        to_json_msg({ id: 2, data: "second" }),
        to_json_msg({ id: 3, data: "third" })
      ]

      @client.produce_batch(@queue_name, messages)

      read_messages = @client.read_batch(@queue_name, vt: 30, qty: 3)

      assert_equal 3, read_messages.size
      parsed_data = read_messages.map { |m| JSON.parse(m.message)["data"] }

      assert_equal %w[first second third].sort, parsed_data.sort
    end

    it "returns only matching messages up to qty limit with conditional" do
      @client.produce(@queue_name, to_json_msg({ priority: "high", id: 1 }))
      @client.produce(@queue_name, to_json_msg({ priority: "low", id: 2 }))
      @client.produce(@queue_name, to_json_msg({ priority: "high", id: 3 }))
      @client.produce(@queue_name, to_json_msg({ priority: "high", id: 4 }))

      messages = @client.read_batch(@queue_name, vt: 30, qty: 2, conditional: { priority: "high" })

      assert_equal 2, messages.length
      messages.each do |msg|
        assert_equal "high", JSON.parse(msg.message)["priority"]
      end
    end

    it "returns empty array when no matches with conditional" do
      @client.produce(@queue_name, to_json_msg({ priority: "low" }))

      messages = @client.read_batch(@queue_name, vt: 30, qty: 10, conditional: { priority: "high" })

      assert_empty messages
    end
  end

  describe "#read_with_poll" do
    it "waits for messages with long-polling" do
      Thread.new do
        sleep 1
        @client.produce(@queue_name, to_json_msg({ delayed: "message" }))
      end

      start_time = Time.now
      messages = @client.read_with_poll(
        @queue_name,
        vt: 30,
        qty: 1,
        max_poll_seconds: 3,
        poll_interval_ms: 100
      )
      elapsed = Time.now - start_time

      refute_empty messages
      assert_operator elapsed, :>=, 1
      assert_equal({ "delayed" => "message" }, JSON.parse(messages.first.message))
    end

    it "returns empty array if no messages within timeout" do
      start_time = Time.now
      messages = @client.read_with_poll(
        @queue_name,
        vt: 30,
        qty: 1,
        max_poll_seconds: 1,
        poll_interval_ms: 100
      )
      elapsed = Time.now - start_time

      assert_empty messages
      assert_operator elapsed, :>=, 1
    end

    it "polls until matching message arrives with conditional" do
      Thread.new do
        sleep 0.5
        @client.produce(@queue_name, to_json_msg({ type: "urgent", data: "test" }))
      end

      start_time = Time.now
      messages = @client.read_with_poll(
        @queue_name,
        vt: 30,
        qty: 1,
        max_poll_seconds: 2,
        poll_interval_ms: 100,
        conditional: { type: "urgent" }
      )
      elapsed = Time.now - start_time

      refute_empty messages
      assert_equal "urgent", JSON.parse(messages.first.message)["type"]
      assert_operator elapsed, :>=, 0.5
      assert_operator elapsed, :<=, 2.0
    end

    it "times out if no matching messages with conditional" do
      @client.produce(@queue_name, to_json_msg({ type: "normal" }))

      start_time = Time.now
      messages = @client.read_with_poll(
        @queue_name,
        vt: 30,
        qty: 1,
        max_poll_seconds: 1,
        poll_interval_ms: 100,
        conditional: { type: "urgent" }
      )
      elapsed = Time.now - start_time

      assert_empty messages
      assert_operator elapsed, :>=, 1
    end
  end

  describe "visibility timeout behavior" do
    it "makes message invisible during visibility timeout" do
      @client.produce(@queue_name, to_json_msg({ test: "vt" }))

      msg1 = @client.read(@queue_name, vt: 3)

      refute_nil msg1

      msg2 = @client.read(@queue_name, vt: 3)

      assert_nil msg2

      sleep 3.5

      msg3 = @client.read(@queue_name, vt: 3)

      refute_nil msg3
      assert_equal msg1.msg_id, msg3.msg_id
      assert_equal "2", msg3.read_ct
    end
  end

  # Groups are determined by the x-pgmq-group key in message headers.
  # Messages without that header all land in a single implicit default group.
  def group_header(name)
    { "x-pgmq-group" => name }.to_json
  end

  describe "#read_grouped" do
    it "returns an empty array for an empty queue" do
      assert_equal [], @client.read_grouped(@queue_name, vt: 30, qty: 5)
    end

    it "returns PGMQ::Message objects" do
      @client.produce(@queue_name, to_json_msg({ user_id: "u1", seq: 1 }))

      messages = @client.read_grouped(@queue_name, vt: 30, qty: 1)

      assert_equal 1, messages.size
      assert_kind_of PGMQ::Message, messages.first
    end

    it "returns all expected message fields" do
      @client.produce(@queue_name, to_json_msg({ user_id: "u1", val: 42 }))

      msg = @client.read_grouped(@queue_name, vt: 30, qty: 1).first

      assert_respond_to msg, :msg_id
      assert_respond_to msg, :message
      assert_respond_to msg, :read_ct
      assert_respond_to msg, :enqueued_at
      assert_respond_to msg, :vt
      assert_equal({ "user_id" => "u1", "val" => 42 }, JSON.parse(msg.message))
    end

    it "respects the qty limit" do
      5.times { |i| @client.produce(@queue_name, to_json_msg({ user_id: "u1", seq: i })) }

      messages = @client.read_grouped(@queue_name, vt: 30, qty: 3)

      assert_equal 3, messages.size
    end

    it "reads fewer messages than qty when queue has less" do
      2.times { |i| @client.produce(@queue_name, to_json_msg({ user_id: "u1", seq: i })) }

      messages = @client.read_grouped(@queue_name, vt: 30, qty: 10)

      assert_equal 2, messages.size
    end

    it "respects visibility timeout - message hidden during vt" do
      @client.produce(@queue_name, to_json_msg({ user_id: "u1" }))

      first = @client.read_grouped(@queue_name, vt: 2, qty: 1)

      assert_equal 1, first.size

      second = @client.read_grouped(@queue_name, vt: 2, qty: 1)

      assert_empty second

      sleep 2.5

      third = @client.read_grouped(@queue_name, vt: 30, qty: 1)

      assert_equal 1, third.size
      assert_equal first.first.msg_id, third.first.msg_id
    end

    it "drains the oldest group first (SQS-style throughput ordering)" do
      # user1 has 3 messages, user2 has 1 in between - requesting qty: 3 should drain user1 first
      @client.produce(@queue_name, to_json_msg({ user_id: "user1", seq: 1 }), headers: group_header("user1"))
      @client.produce(@queue_name, to_json_msg({ user_id: "user2", seq: 1 }), headers: group_header("user2"))
      @client.produce(@queue_name, to_json_msg({ user_id: "user1", seq: 2 }), headers: group_header("user1"))
      @client.produce(@queue_name, to_json_msg({ user_id: "user1", seq: 3 }), headers: group_header("user1"))

      messages = @client.read_grouped(@queue_name, vt: 30, qty: 3)

      assert_equal 3, messages.size
      user_ids = messages.map { |m| JSON.parse(m.message)["user_id"] }
      # All 3 should be from user1 - oldest group drained first
      assert_equal ["user1"] * 3, user_ids
    end

    it "reads from next group once the first is exhausted" do
      @client.produce(@queue_name, to_json_msg({ user_id: "user1", seq: 1 }), headers: group_header("user1"))
      @client.produce(@queue_name, to_json_msg({ user_id: "user2", seq: 1 }), headers: group_header("user2"))
      @client.produce(@queue_name, to_json_msg({ user_id: "user2", seq: 2 }), headers: group_header("user2"))

      messages = @client.read_grouped(@queue_name, vt: 30, qty: 3)

      assert_equal 3, messages.size
      user_ids = messages.map { |m| JSON.parse(m.message)["user_id"] }

      assert_includes user_ids, "user1"
      assert_includes user_ids, "user2"
    end

    it "handles a single-group queue" do
      3.times do |i|
        @client.produce(@queue_name, to_json_msg({ tenant: "acme", seq: i }), headers: group_header("acme"))
      end

      messages = @client.read_grouped(@queue_name, vt: 30, qty: 3)

      assert_equal 3, messages.size
      messages.each { |m| assert_equal "acme", JSON.parse(m.message)["tenant"] }
    end

    it "handles many groups with qty smaller than total messages" do
      %w[a b c d e].each do |user|
        2.times do |i|
          @client.produce(@queue_name, to_json_msg({ user_id: user, seq: i }), headers: group_header(user))
        end
      end

      messages = @client.read_grouped(@queue_name, vt: 30, qty: 4)

      assert_equal 4, messages.size
      messages.each { |m| assert_kind_of PGMQ::Message, m }
    end

    it "validates the queue name" do
      assert_raises(PGMQ::Errors::InvalidQueueNameError) do
        @client.read_grouped("invalid queue!", vt: 30, qty: 1)
      end
    end

    it "increments read_ct on subsequent reads after vt expires" do
      @client.produce(@queue_name, to_json_msg({ user_id: "u1" }))

      first = @client.read_grouped(@queue_name, vt: 2, qty: 1).first

      assert_equal "1", first.read_ct

      sleep 2.5

      second = @client.read_grouped(@queue_name, vt: 30, qty: 1).first

      assert_equal "2", second.read_ct
    end

    it "uses DEFAULT_VT when vt not specified" do
      @client.produce(@queue_name, to_json_msg({ user_id: "u1" }))

      messages = @client.read_grouped(@queue_name, qty: 1)

      assert_equal 1, messages.size
    end
  end

  describe "#read_grouped_with_poll" do
    it "returns an empty array when queue stays empty within timeout" do
      start_time = Time.now
      messages = @client.read_grouped_with_poll(
        @queue_name,
        vt: 30,
        qty: 1,
        max_poll_seconds: 1,
        poll_interval_ms: 100
      )
      elapsed = Time.now - start_time

      assert_empty messages
      assert_operator elapsed, :>=, 1
    end

    it "returns immediately when messages already exist" do
      @client.produce(@queue_name, to_json_msg({ user_id: "u1" }))

      start_time = Time.now
      messages = @client.read_grouped_with_poll(
        @queue_name,
        vt: 30,
        qty: 1,
        max_poll_seconds: 5,
        poll_interval_ms: 100
      )
      elapsed = Time.now - start_time

      assert_equal 1, messages.size
      assert_operator elapsed, :<, 1.0
    end

    it "waits for a message that arrives during polling" do
      Thread.new do
        sleep 0.5
        @client.produce(@queue_name, to_json_msg({ user_id: "u1", arrived: true }))
      end

      start_time = Time.now
      messages = @client.read_grouped_with_poll(
        @queue_name,
        vt: 30,
        qty: 1,
        max_poll_seconds: 3,
        poll_interval_ms: 100
      )
      elapsed = Time.now - start_time

      refute_empty messages
      assert_operator elapsed, :>=, 0.5
      assert_operator elapsed, :<, 3.0
      assert JSON.parse(messages.first.message)["arrived"]
    end

    it "returns PGMQ::Message objects" do
      @client.produce(@queue_name, to_json_msg({ user_id: "u1" }))

      messages = @client.read_grouped_with_poll(
        @queue_name,
        vt: 30,
        qty: 1,
        max_poll_seconds: 2,
        poll_interval_ms: 100
      )

      assert_kind_of PGMQ::Message, messages.first
    end

    it "respects the qty limit" do
      5.times { |i| @client.produce(@queue_name, to_json_msg({ user_id: "u1", seq: i })) }

      messages = @client.read_grouped_with_poll(
        @queue_name,
        vt: 30,
        qty: 3,
        max_poll_seconds: 2,
        poll_interval_ms: 50
      )

      assert_equal 3, messages.size
    end

    it "drains the oldest group first (same SQS-style semantics as read_grouped)" do
      @client.produce(@queue_name, to_json_msg({ user_id: "user1", seq: 1 }), headers: group_header("user1"))
      @client.produce(@queue_name, to_json_msg({ user_id: "user2", seq: 1 }), headers: group_header("user2"))
      @client.produce(@queue_name, to_json_msg({ user_id: "user1", seq: 2 }), headers: group_header("user1"))

      messages = @client.read_grouped_with_poll(
        @queue_name,
        vt: 30,
        qty: 2,
        max_poll_seconds: 2,
        poll_interval_ms: 50
      )

      assert_equal 2, messages.size
      user_ids = messages.map { |m| JSON.parse(m.message)["user_id"] }

      assert_equal ["user1", "user1"], user_ids
    end

    it "uses default poll parameters" do
      @client.produce(@queue_name, to_json_msg({ user_id: "u1" }))

      messages = @client.read_grouped_with_poll(@queue_name)

      assert_equal 1, messages.size
    end

    it "validates the queue name" do
      assert_raises(PGMQ::Errors::InvalidQueueNameError) do
        @client.read_grouped_with_poll("bad name!", vt: 30, qty: 1)
      end
    end

    it "respects visibility timeout on polled messages" do
      @client.produce(@queue_name, to_json_msg({ user_id: "u1" }))

      first = @client.read_grouped_with_poll(
        @queue_name, vt: 2, qty: 1, max_poll_seconds: 2, poll_interval_ms: 50
      )

      assert_equal 1, first.size

      second = @client.read_grouped_with_poll(
        @queue_name, vt: 2, qty: 1, max_poll_seconds: 1, poll_interval_ms: 50
      )

      assert_empty second

      sleep 2.5

      third = @client.read_grouped_with_poll(
        @queue_name, vt: 30, qty: 1, max_poll_seconds: 2, poll_interval_ms: 50
      )

      assert_equal 1, third.size
      assert_equal first.first.msg_id, third.first.msg_id
    end
  end

  describe "#read_grouped_head" do
    it "returns an empty array for an empty queue" do
      assert_equal [], @client.read_grouped_head(@queue_name, vt: 30, qty: 5)
    end

    it "returns PGMQ::Message objects" do
      @client.produce(@queue_name, to_json_msg({ seq: 1 }), headers: group_header("g1"))

      messages = @client.read_grouped_head(@queue_name, vt: 30, qty: 1)

      assert_equal 1, messages.size
      assert_kind_of PGMQ::Message, messages.first
    end

    it "returns all expected message fields" do
      @client.produce(@queue_name, to_json_msg({ val: 99 }), headers: group_header("g1"))

      msg = @client.read_grouped_head(@queue_name, vt: 30, qty: 1).first

      assert_respond_to msg, :msg_id
      assert_respond_to msg, :message
      assert_respond_to msg, :read_ct
      assert_respond_to msg, :enqueued_at
      assert_respond_to msg, :vt
      assert_respond_to msg, :last_read_at
      assert_respond_to msg, :headers
      assert_equal({ "val" => 99 }, JSON.parse(msg.message))
      # x-pgmq-group header must survive the round-trip
      assert_equal "g1", JSON.parse(msg.headers)["x-pgmq-group"]
    end

    it "returns exactly one message per x-pgmq-group header group" do
      # group1 has 3 messages, group2 has 2 - should get one from each
      3.times { |i| @client.produce(@queue_name, to_json_msg({ seq: i }), headers: group_header("group1")) }
      2.times { |i| @client.produce(@queue_name, to_json_msg({ seq: i }), headers: group_header("group2")) }

      messages = @client.read_grouped_head(@queue_name, vt: 30, qty: 10)
      groups = messages.map { |m| JSON.parse(m.headers)["x-pgmq-group"] }

      assert_equal 2, messages.size
      assert_equal %w[group1 group2].sort, groups.sort
    end

    it "respects the qty limit - caps the number of groups sampled" do
      %w[a b c d e].each do |g|
        2.times { |i| @client.produce(@queue_name, to_json_msg({ seq: i }), headers: group_header(g)) }
      end

      messages = @client.read_grouped_head(@queue_name, vt: 30, qty: 3)
      groups = messages.map { |m| JSON.parse(m.headers)["x-pgmq-group"] }

      assert_equal 3, messages.size
      assert_equal 3, groups.uniq.size
    end

    it "reads fewer than qty when fewer groups exist" do
      @client.produce(@queue_name, to_json_msg({ seq: 0 }), headers: group_header("ga"))
      @client.produce(@queue_name, to_json_msg({ seq: 0 }), headers: group_header("gb"))

      messages = @client.read_grouped_head(@queue_name, vt: 30, qty: 10)
      groups = messages.map { |m| JSON.parse(m.headers)["x-pgmq-group"] }

      assert_equal 2, messages.size
      assert_equal %w[ga gb].sort, groups.sort
    end

    it "returns the head (oldest) message from each group" do
      @client.produce(@queue_name, to_json_msg({ seq: 1 }), headers: group_header("g1"))
      @client.produce(@queue_name, to_json_msg({ seq: 2 }), headers: group_header("g1"))

      messages = @client.read_grouped_head(@queue_name, vt: 30, qty: 5)

      # Only one message per group, and it must be the oldest (seq: 1)
      assert_equal 1, messages.size
      assert_equal 1, JSON.parse(messages.first.message)["seq"]
    end

    it "messages without x-pgmq-group header all share one default group" do
      # Without headers, all messages land in the implicit default group
      3.times { |i| @client.produce(@queue_name, to_json_msg({ seq: i })) }

      messages = @client.read_grouped_head(@queue_name, vt: 30, qty: 10)

      # All in the same default group - only 1 returned
      assert_equal 1, messages.size
    end

    it "respects visibility timeout - message hidden during vt" do
      @client.produce(@queue_name, to_json_msg({ seq: 1 }), headers: group_header("g1"))

      first = @client.read_grouped_head(@queue_name, vt: 2, qty: 1)

      assert_equal 1, first.size

      second = @client.read_grouped_head(@queue_name, vt: 2, qty: 1)

      assert_empty second

      sleep 2.5

      third = @client.read_grouped_head(@queue_name, vt: 30, qty: 1)

      assert_equal 1, third.size
      assert_equal first.first.msg_id, third.first.msg_id
    end

    it "validates the queue name" do
      assert_raises(PGMQ::Errors::InvalidQueueNameError) do
        @client.read_grouped_head("bad queue!", vt: 30, qty: 1)
      end
    end

    it "uses DEFAULT_VT when vt not specified" do
      @client.produce(@queue_name, to_json_msg({ seq: 1 }), headers: group_header("g1"))

      messages = @client.read_grouped_head(@queue_name, qty: 1)

      assert_equal 1, messages.size
    end
  end

  describe "#read_grouped_rr" do
    it "reads messages in round-robin order across groups" do
      # user1 has 3 messages, user2 has 2, user3 has 1
      @client.produce(@queue_name, to_json_msg({ user_id: "user1", seq: 1 }), headers: group_header("user1"))
      @client.produce(@queue_name, to_json_msg({ user_id: "user1", seq: 2 }), headers: group_header("user1"))
      @client.produce(@queue_name, to_json_msg({ user_id: "user1", seq: 3 }), headers: group_header("user1"))
      @client.produce(@queue_name, to_json_msg({ user_id: "user2", seq: 1 }), headers: group_header("user2"))
      @client.produce(@queue_name, to_json_msg({ user_id: "user2", seq: 2 }), headers: group_header("user2"))
      @client.produce(@queue_name, to_json_msg({ user_id: "user3", seq: 1 }), headers: group_header("user3"))

      messages = @client.read_grouped_rr(@queue_name, vt: 30, qty: 5)

      messages.each { |m| assert_kind_of PGMQ::Message, m }

      order = messages.map { |m| JSON.parse(m.message).values_at("user_id", "seq") }

      # One message per user on the first pass, then the second pass over the users that have more
      assert_equal [["user1", 1], ["user2", 1], ["user3", 1], ["user1", 2], ["user2", 2]], order
    end

    it "returns empty array for empty queue" do
      messages = @client.read_grouped_rr(@queue_name, vt: 30, qty: 5)

      assert_equal [], messages
    end

    it "respects visibility timeout" do
      @client.produce(@queue_name, to_json_msg({ user_id: "user1", data: "test" }))

      messages1 = @client.read_grouped_rr(@queue_name, vt: 2, qty: 1)

      assert_equal 1, messages1.size

      # Should not be visible immediately
      messages2 = @client.read_grouped_rr(@queue_name, vt: 2, qty: 1)

      assert_empty messages2

      sleep 2.5

      # Should be visible again
      messages3 = @client.read_grouped_rr(@queue_name, vt: 30, qty: 1)

      assert_equal 1, messages3.size
    end
  end

  describe "#read_grouped_rr_with_poll" do
    it "waits for messages with long-polling in round-robin order" do
      Thread.new do
        sleep 0.5
        @client.produce(@queue_name, to_json_msg({ user_id: "user1", delayed: true }))
      end

      start_time = Time.now
      messages = @client.read_grouped_rr_with_poll(
        @queue_name,
        vt: 30,
        qty: 1,
        max_poll_seconds: 2,
        poll_interval_ms: 100
      )
      elapsed = Time.now - start_time

      refute_empty messages
      assert_operator elapsed, :>=, 0.5
      assert_operator elapsed, :<, 2.0
    end

    it "returns empty array if no messages within timeout" do
      start_time = Time.now
      messages = @client.read_grouped_rr_with_poll(
        @queue_name,
        vt: 30,
        qty: 1,
        max_poll_seconds: 1,
        poll_interval_ms: 100
      )
      elapsed = Time.now - start_time

      assert_empty messages
      assert_operator elapsed, :>=, 1
    end

    it "provides fair ordering with multiple groups" do
      # Pre-populate queue
      @client.produce(@queue_name, to_json_msg({ user_id: "userA", n: 1 }), headers: group_header("userA"))
      @client.produce(@queue_name, to_json_msg({ user_id: "userA", n: 2 }), headers: group_header("userA"))
      @client.produce(@queue_name, to_json_msg({ user_id: "userB", n: 1 }), headers: group_header("userB"))

      messages = @client.read_grouped_rr_with_poll(
        @queue_name,
        vt: 30,
        qty: 3,
        max_poll_seconds: 1,
        poll_interval_ms: 50
      )

      order = messages.map { |m| JSON.parse(m.message).values_at("user_id", "n") }

      assert_equal [["userA", 1], ["userB", 1], ["userA", 2]], order
    end
  end
end
