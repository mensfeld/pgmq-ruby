# frozen_string_literal: true

describe PGMQ::Client::Producer do
  before { setup_client_and_queue }
  after { teardown_client_and_queue }

  describe "#send" do
    it "sends a message to the queue" do
      message_data = { order_id: 123, status: "pending" }
      msg_id = @client.produce(@queue_name, to_json_msg(message_data))

      assert_kind_of String, msg_id
      assert_operator msg_id.to_i, :>, 0

      msg = @client.read(@queue_name, vt: 30)

      assert_kind_of PGMQ::Message, msg
      assert_equal msg_id, msg.msg_id
      assert_equal({ "order_id" => 123, "status" => "pending" }, JSON.parse(msg.message))
    end

    it "sends message with integer delay" do
      msg_id = @client.produce(@queue_name, to_json_msg({ test: "data" }), delay: 2)

      assert_kind_of String, msg_id

      # Message should not be visible immediately
      msg = @client.read(@queue_name, vt: 30)

      assert_nil msg

      # Wait for delay
      sleep 2.5

      # Now message should be visible
      msg = @client.read(@queue_name, vt: 30)

      refute_nil msg
      assert_equal({ "test" => "data" }, JSON.parse(msg.message))
    end

    it "supports a float delay" do
      [1.5, 1.2, 1.0].each do |delay|
        msg_id = @client.produce(@queue_name, to_json_msg({ delay: delay }), delay: delay)

        assert_visibility_delay(delay, @client, @queue_name, msg_id)
      end

      assert_nil @client.read(@queue_name, vt: 30)
    end

    it "sends message with absolute timestamp delay (Time)" do
      future = Time.now + 2

      msg_id = @client.produce(@queue_name, to_json_msg({ ts: "delayed" }), delay: future)

      assert_kind_of String, msg_id

      # Message should not be visible yet
      msg = @client.read(@queue_name, vt: 30)

      assert_nil msg

      # Wait past the timestamp
      sleep 2.5

      msg = @client.read(@queue_name, vt: 30)

      refute_nil msg
      assert_equal({ "ts" => "delayed" }, JSON.parse(msg.message))
    end

    it "accepts a frozen non-UTC Time delay" do
      delay = Time.new(2099, 1, 1, 12, 0, 0, "+01:24:30").freeze

      @client.produce(@queue_name, to_json_msg({ ts: "frozen" }), delay: delay)

      stored_vt = @client.with_connection { |conn| conn.exec("SELECT vt FROM pgmq.q_#{@queue_name}").getvalue(0, 0) }

      assert_equal delay, Time.parse(stored_vt)
    end

    it "leaves a non-UTC Time delay in its offset" do
      delay = Time.new(2099, 1, 1, 12, 0, 0, "+01:24:30")

      @client.produce(@queue_name, to_json_msg({ ts: "offset" }), delay: delay)

      assert_equal 5070, delay.utc_offset
    end

    it "sends message immediately when timestamp delay is in the past" do
      past = Time.now - 10

      @client.produce(@queue_name, to_json_msg({ ts: "past" }), delay: past)

      msg = @client.read(@queue_name, vt: 30)

      refute_nil msg
      assert_equal({ "ts" => "past" }, JSON.parse(msg.message))
    end

    context "with headers" do
      it "sends a message with headers" do
        message = to_json_msg({ order_id: 456 })
        headers = to_json_msg({ trace_id: "abc123", priority: "high" })

        msg_id = @client.produce(@queue_name, message, headers: headers)

        assert_kind_of String, msg_id

        msg = @client.read(@queue_name, vt: 30)

        assert_kind_of PGMQ::Message, msg
        assert_equal msg_id, msg.msg_id
        assert_equal({ "order_id" => 456 }, JSON.parse(msg.message))
        assert_equal({ "trace_id" => "abc123", "priority" => "high" }, JSON.parse(msg.headers))
      end

      it "sends a message with headers and integer delay" do
        message = to_json_msg({ order_id: 789 })
        headers = to_json_msg({ correlation_id: "req-001" })

        msg_id = @client.produce(@queue_name, message, headers: headers, delay: 2)

        assert_kind_of String, msg_id

        # Message should not be visible immediately
        msg = @client.read(@queue_name, vt: 30)

        assert_nil msg

        # Wait for delay
        sleep 2.5

        # Now message should be visible with headers
        msg = @client.read(@queue_name, vt: 30)

        refute_nil msg
        assert_equal({ "order_id" => 789 }, JSON.parse(msg.message))
        assert_equal({ "correlation_id" => "req-001" }, JSON.parse(msg.headers))
      end

      it "supports a float delay" do
        headers = to_json_msg({ correlation_id: "req-002" })

        [1.5, 1.0].each do |delay|
          msg_id = @client.produce(@queue_name, to_json_msg({ delay: delay }), headers: headers, delay: delay)

          assert_visibility_delay(delay, @client, @queue_name, msg_id)
        end

        assert_nil @client.read(@queue_name, vt: 30)
      end

      it "sends a message with headers and absolute timestamp delay (Time)" do
        message = to_json_msg({ order_id: 999 })
        headers = to_json_msg({ correlation_id: "req-ts" })
        future = Time.now + 2

        msg_id = @client.produce(@queue_name, message, headers: headers, delay: future)

        assert_kind_of String, msg_id

        msg = @client.read(@queue_name, vt: 30)

        assert_nil msg

        sleep 2.5

        msg = @client.read(@queue_name, vt: 30)

        refute_nil msg
        assert_equal({ "order_id" => 999 }, JSON.parse(msg.message))
        assert_equal({ "correlation_id" => "req-ts" }, JSON.parse(msg.headers))
      end

      it "sends a message with complex nested headers" do
        message = to_json_msg({ data: "test" })
        headers = to_json_msg({
          trace: { id: "trace-123", span_id: "span-456" },
          routing: { region: "us-east", priority: 1 },
          content_type: "application/json"
        })

        @client.produce(@queue_name, message, headers: headers)
        msg = @client.read(@queue_name, vt: 30)

        parsed_headers = JSON.parse(msg.headers)

        assert_equal "trace-123", parsed_headers["trace"]["id"]
        assert_equal "us-east", parsed_headers["routing"]["region"]
        assert_equal "application/json", parsed_headers["content_type"]
      end

      it "sends a message with empty headers object" do
        message = to_json_msg({ data: "test" })
        headers = "{}"

        @client.produce(@queue_name, message, headers: headers)
        msg = @client.read(@queue_name, vt: 30)

        assert_equal "{}", msg.headers
      end

      it "returns nil headers when sent without headers" do
        message = to_json_msg({ data: "no headers" })

        @client.produce(@queue_name, message)
        msg = @client.read(@queue_name, vt: 30)

        assert_nil msg.headers
      end
    end

    context "with payload types" do
      it "raises MessageInvalidError for a Hash message" do
        e = assert_raises(PGMQ::Errors::MessageInvalidError) do
          @client.produce(@queue_name, { "order_id" => 1 })
        end
        assert_equal({ message: "must be a JSON String" }.to_s, e.message)
        assert_nil @client.read(@queue_name, vt: 30)
      end

      it "raises MessageInvalidError for a nil message" do
        e = assert_raises(PGMQ::Errors::MessageInvalidError) do
          @client.produce(@queue_name, nil)
        end
        assert_equal({ message: "must be a JSON String" }.to_s, e.message)
        assert_nil @client.read(@queue_name, vt: 30)
      end

      it "raises MessageInvalidError for JSON-compatible non-String messages" do
        [1, 1.5, true, [1, 2]].each do |message|
          e = assert_raises(PGMQ::Errors::MessageInvalidError) do
            @client.produce(@queue_name, message)
          end
          assert_equal({ message: "must be a JSON String" }.to_s, e.message)
        end
        assert_nil @client.read(@queue_name, vt: 30)
      end

      it "raises MessageInvalidError for Hash headers" do
        e = assert_raises(PGMQ::Errors::MessageInvalidError) do
          @client.produce(@queue_name, to_json_msg({ a: 1 }), headers: { "trace" => "t" })
        end
        assert_equal({ headers: "must be a JSON String or nil" }.to_s, e.message)
        assert_nil @client.read(@queue_name, vt: 30)
      end

      it "raises MessageInvalidError for Array headers" do
        e = assert_raises(PGMQ::Errors::MessageInvalidError) do
          @client.produce(@queue_name, to_json_msg({ a: 1 }), headers: [1])
        end
        assert_equal({ headers: "must be a JSON String or nil" }.to_s, e.message)
        assert_nil @client.read(@queue_name, vt: 30)
      end

      it "rejects a Hash message inside a transaction" do
        e = assert_raises(PGMQ::Errors::ConnectionError) do
          @client.transaction do |txn|
            txn.produce(@queue_name, { "order_id" => 1 })
          end
        end
        assert_equal("Transaction failed: #{{ message: "must be a JSON String" }.inspect}", e.message)
        assert_nil @client.read(@queue_name, vt: 30)
      end

      it "accepts a String message with explicit nil headers" do
        @client.produce(@queue_name, to_json_msg({ a: 1 }), headers: nil)
        msg = @client.read(@queue_name, vt: 30)

        assert_equal({ "a" => 1 }, JSON.parse(msg.message))
        assert_nil msg.headers
      end
    end
  end

  describe "#send_batch" do
    it "sends multiple messages to the queue" do
      messages = [
        to_json_msg({ id: 1, data: "first" }),
        to_json_msg({ id: 2, data: "second" }),
        to_json_msg({ id: 3, data: "third" })
      ]

      msg_ids = @client.produce_batch(@queue_name, messages)

      assert_kind_of Array, msg_ids
      assert_equal 3, msg_ids.size

      read_messages = @client.read_batch(@queue_name, vt: 30, qty: 3)

      assert_equal 3, read_messages.size
      parsed_data = read_messages.map { |m| JSON.parse(m.message)["data"] }

      assert_equal %w[first second third].sort, parsed_data.sort
    end

    it "handles empty batch" do
      msg_ids = @client.produce_batch(@queue_name, [])

      assert_equal [], msg_ids
    end

    it "sends batch with integer delay" do
      messages = [to_json_msg({ id: 1 }), to_json_msg({ id: 2 })]

      @client.produce_batch(@queue_name, messages, delay: 2)

      # Messages should not be visible immediately
      msg = @client.read(@queue_name, vt: 30)

      assert_nil msg

      # Wait for delay
      sleep 2.5

      # Now messages should be visible
      read_messages = @client.read_batch(@queue_name, vt: 30, qty: 2)

      assert_equal 2, read_messages.size
    end

    it "supports a float batch delay" do
      messages = [to_json_msg({ id: 1 }), to_json_msg({ id: 2 })]

      [1.5, 1.0].each do |delay|
        msg_ids = @client.produce_batch(@queue_name, messages, delay: delay)

        assert_equal 2, msg_ids.size
        msg_ids.each { |msg_id| assert_visibility_delay(delay, @client, @queue_name, msg_id) }
      end

      assert_nil @client.read(@queue_name, vt: 30)
    end

    it "sends batch with absolute timestamp delay (Time)" do
      messages = [to_json_msg({ id: 1 }), to_json_msg({ id: 2 })]
      future = Time.now + 2

      @client.produce_batch(@queue_name, messages, delay: future)

      # Messages should not be visible yet
      msg = @client.read(@queue_name, vt: 30)

      assert_nil msg

      # Wait past the timestamp
      sleep 2.5

      read_messages = @client.read_batch(@queue_name, vt: 30, qty: 2)

      assert_equal 2, read_messages.size
    end

    it "accepts a frozen non-UTC Time delay" do
      delay = Time.new(2099, 1, 1, 12, 0, 0, "+01:24:30").freeze

      @client.produce_batch(@queue_name, [to_json_msg({ id: 1 }), to_json_msg({ id: 2 })], delay: delay)

      stored_vt = @client.with_connection { |conn| conn.exec("SELECT vt FROM pgmq.q_#{@queue_name}").getvalue(0, 0) }

      assert_equal delay, Time.parse(stored_vt)
    end

    it "sends batch immediately when timestamp delay is in the past" do
      messages = [to_json_msg({ id: 1 }), to_json_msg({ id: 2 })]
      past = Time.now - 10

      @client.produce_batch(@queue_name, messages, delay: past)

      read_messages = @client.read_batch(@queue_name, vt: 30, qty: 2)

      assert_equal 2, read_messages.size
    end

    context "with headers" do
      it "sends batch with headers" do
        messages = [
          to_json_msg({ order_id: 1 }),
          to_json_msg({ order_id: 2 }),
          to_json_msg({ order_id: 3 })
        ]
        headers = [
          to_json_msg({ priority: "high", trace_id: "trace-1" }),
          to_json_msg({ priority: "medium", trace_id: "trace-2" }),
          to_json_msg({ priority: "low", trace_id: "trace-3" })
        ]

        msg_ids = @client.produce_batch(@queue_name, messages, headers: headers)

        assert_equal 3, msg_ids.size

        read_messages = @client.read_batch(@queue_name, vt: 30, qty: 3)

        assert_equal 3, read_messages.size

        # Verify each message has its corresponding headers
        read_messages.each do |msg|
          parsed_msg = JSON.parse(msg.message)
          parsed_headers = JSON.parse(msg.headers)

          case parsed_msg["order_id"]
          when 1
            assert_equal "high", parsed_headers["priority"]
            assert_equal "trace-1", parsed_headers["trace_id"]
          when 2
            assert_equal "medium", parsed_headers["priority"]
            assert_equal "trace-2", parsed_headers["trace_id"]
          when 3
            assert_equal "low", parsed_headers["priority"]
            assert_equal "trace-3", parsed_headers["trace_id"]
          end
        end
      end

      it "sends batch with headers and integer delay" do
        messages = [
          to_json_msg({ id: 1 }),
          to_json_msg({ id: 2 })
        ]
        headers = [
          to_json_msg({ correlation_id: "corr-1" }),
          to_json_msg({ correlation_id: "corr-2" })
        ]

        @client.produce_batch(@queue_name, messages, headers: headers, delay: 2)

        # Messages should not be visible immediately
        msg = @client.read(@queue_name, vt: 30)

        assert_nil msg

        # Wait for delay
        sleep 2.5

        # Now messages should be visible with headers
        read_messages = @client.read_batch(@queue_name, vt: 30, qty: 2)

        assert_equal 2, read_messages.size
        read_messages.each do |msg|
          refute_nil msg.headers
          parsed_headers = JSON.parse(msg.headers)

          assert_match(/corr-\d/, parsed_headers["correlation_id"])
        end
      end

      it "supports a float batch delay with headers" do
        messages = [to_json_msg({ id: 1 }), to_json_msg({ id: 2 })]
        headers = [to_json_msg({ correlation_id: "f-1" }), to_json_msg({ correlation_id: "f-2" })]

        [1.5, 1.0].each do |delay|
          msg_ids = @client.produce_batch(@queue_name, messages, headers: headers, delay: delay)

          assert_equal 2, msg_ids.size
          msg_ids.each { |msg_id| assert_visibility_delay(delay, @client, @queue_name, msg_id) }
        end

        assert_nil @client.read(@queue_name, vt: 30)
      end

      it "sends batch with headers and absolute timestamp delay (Time)" do
        messages = [
          to_json_msg({ id: 1 }),
          to_json_msg({ id: 2 })
        ]
        headers = [
          to_json_msg({ correlation_id: "ts-1" }),
          to_json_msg({ correlation_id: "ts-2" })
        ]
        future = Time.now + 2

        @client.produce_batch(@queue_name, messages, headers: headers, delay: future)

        msg = @client.read(@queue_name, vt: 30)

        assert_nil msg

        sleep 2.5

        read_messages = @client.read_batch(@queue_name, vt: 30, qty: 2)

        assert_equal 2, read_messages.size
        read_messages.each do |msg|
          refute_nil msg.headers
          parsed_headers = JSON.parse(msg.headers)

          assert_match(/ts-\d/, parsed_headers["correlation_id"])
        end
      end

      it "raises MessageInvalidError when headers length does not match messages length" do
        messages = [
          to_json_msg({ id: 1 }),
          to_json_msg({ id: 2 }),
          to_json_msg({ id: 3 })
        ]
        headers = [
          to_json_msg({ priority: "high" }),
          to_json_msg({ priority: "low" })
        ]

        e = assert_raises(PGMQ::Errors::MessageInvalidError) do
          @client.produce_batch(@queue_name, messages, headers: headers)
        end
        assert_equal({ headers: "must have one element per message" }.to_s, e.message)
      end

      it "raises MessageInvalidError when headers is shorter than messages" do
        messages = [to_json_msg({ id: 1 }), to_json_msg({ id: 2 })]
        headers = [to_json_msg({ h: 1 })]

        e = assert_raises(PGMQ::Errors::MessageInvalidError) do
          @client.produce_batch(@queue_name, messages, headers: headers)
        end
        assert_equal({ headers: "must have one element per message" }.to_s, e.message)
      end

      it "raises MessageInvalidError when headers is longer than messages" do
        messages = [to_json_msg({ id: 1 })]
        headers = [to_json_msg({ h: 1 }), to_json_msg({ h: 2 }), to_json_msg({ h: 3 })]

        e = assert_raises(PGMQ::Errors::MessageInvalidError) do
          @client.produce_batch(@queue_name, messages, headers: headers)
        end
        assert_equal({ headers: "must have one element per message" }.to_s, e.message)
      end

      it "sends batch without headers (backward compatibility)" do
        messages = [
          to_json_msg({ id: 1 }),
          to_json_msg({ id: 2 })
        ]

        msg_ids = @client.produce_batch(@queue_name, messages)

        assert_equal 2, msg_ids.size

        read_messages = @client.read_batch(@queue_name, vt: 30, qty: 2)

        assert_equal 2, read_messages.size
        read_messages.each do |msg|
          assert_nil msg.headers
        end
      end

      it "raises MessageInvalidError when headers is not an Array" do
        e = assert_raises(PGMQ::Errors::MessageInvalidError) do
          @client.produce_batch(@queue_name, [to_json_msg({ id: 1 })], headers: to_json_msg({ h: 1 }))
        end
        assert_equal({ headers: "must be an Array or nil" }.to_s, e.message)
        assert_nil @client.read(@queue_name, vt: 30)
      end

      it "raises MessageInvalidError when messages is not an Array" do
        e = assert_raises(PGMQ::Errors::MessageInvalidError) do
          @client.produce_batch(@queue_name, to_json_msg({ id: 1 }))
        end
        assert_equal({ messages: "must be an Array" }.to_s, e.message)
      end

      it "handles empty headers array with empty messages array" do
        msg_ids = @client.produce_batch(@queue_name, [], headers: [])

        assert_equal [], msg_ids
      end

      it "raises MessageInvalidError for headers with an empty messages array" do
        e = assert_raises(PGMQ::Errors::MessageInvalidError) do
          @client.produce_batch(@queue_name, [], headers: [to_json_msg({ h: 1 })])
        end
        assert_equal({ headers: "must have one element per message" }.to_s, e.message)

        e = assert_raises(PGMQ::Errors::MessageInvalidError) do
          @client.produce_batch(@queue_name, [], headers: to_json_msg({ h: 1 }))
        end
        assert_equal({ headers: "must be an Array or nil" }.to_s, e.message)
      end

      it "sends batch with complex nested headers" do
        messages = [
          to_json_msg({ event: "user.created" }),
          to_json_msg({ event: "order.placed" })
        ]
        headers = [
          to_json_msg({
            metadata: { version: "1.0", source: "api" },
            tracing: { trace_id: "t1", span_id: "s1" }
          }),
          to_json_msg({
            metadata: { version: "1.0", source: "web" },
            tracing: { trace_id: "t2", span_id: "s2" }
          })
        ]

        @client.produce_batch(@queue_name, messages, headers: headers)
        read_messages = @client.read_batch(@queue_name, vt: 30, qty: 2)

        read_messages.each do |msg|
          parsed_headers = JSON.parse(msg.headers)

          assert_equal "1.0", parsed_headers["metadata"]["version"]
          assert_kind_of Hash, parsed_headers["tracing"]
        end
      end
    end

    context "with payload types" do
      it "raises MessageInvalidError for a nil message" do
        e = assert_raises(PGMQ::Errors::MessageInvalidError) do
          @client.produce_batch(@queue_name, [to_json_msg({ id: 1 }), nil])
        end
        assert_equal({ "messages.1.message": "must be a JSON String" }.to_s, e.message)
        assert_nil @client.read(@queue_name, vt: 30)
      end

      it "raises MessageInvalidError for a Hash message" do
        e = assert_raises(PGMQ::Errors::MessageInvalidError) do
          @client.produce_batch(@queue_name, [{ "id" => 1 }])
        end
        assert_equal({ "messages.0.message": "must be a JSON String" }.to_s, e.message)
      end

      it "raises MessageInvalidError for Integer and Array messages" do
        e = assert_raises(PGMQ::Errors::MessageInvalidError) do
          @client.produce_batch(@queue_name, [to_json_msg({ id: 1 }), 2, [3]])
        end
        assert_equal({ "messages.1.message": "must be a JSON String" }.to_s, e.message)
        assert_nil @client.read(@queue_name, vt: 30)
      end

      it "raises MessageInvalidError for a Hash header" do
        messages = [to_json_msg({ id: 1 }), to_json_msg({ id: 2 })]

        e = assert_raises(PGMQ::Errors::MessageInvalidError) do
          @client.produce_batch(@queue_name, messages, headers: [to_json_msg({ h: 1 }), { "h" => 2 }])
        end
        assert_equal({ "messages.1.headers": "must be a JSON String or nil" }.to_s, e.message)
        assert_nil @client.read(@queue_name, vt: 30)
      end

      it "accepts String and nil headers" do
        messages = [to_json_msg({ id: 1 }), to_json_msg({ id: 2 })]

        @client.produce_batch(@queue_name, messages, headers: [to_json_msg({ h: 1 }), nil])
        read_messages = @client.read_batch(@queue_name, vt: 30, qty: 2).sort_by { |m| m.msg_id.to_i }

        assert_equal({ "h" => 1 }, JSON.parse(read_messages[0].headers))
        assert_nil read_messages[1].headers
      end
    end
  end
end
