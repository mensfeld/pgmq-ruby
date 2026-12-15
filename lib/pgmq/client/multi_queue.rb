# frozen_string_literal: true

module PGMQ
  class Client
    # Multi-queue operations
    #
    # This module handles efficient operations across multiple queues, reading them with a single UNION ALL
    # query whenever that reads exactly the messages it returns, and queue by queue otherwise.
    module MultiQueue
      # Reads from multiple queues
      #
      # This is the most efficient way to monitor multiple queues with a single database connection. With no
      # limit, or a limit no queue's read can overshoot, it reads all queues in one UNION ALL query. Otherwise
      # it reads the queues in order, one query each, until the limit is reached, in one transaction. Either
      # way it reads only the messages it returns.
      #
      # @param queue_names [Array<String>] array of queue names to read from
      # @param vt [Integer] visibility timeout in seconds
      # @param qty [Integer] max messages to read per queue
      # @param limit [Integer, nil] max total messages across all queues (nil = all); messages past it are not read
      # @return [Array<PGMQ::Message>] array of messages with queue_name attribute
      # @raise [PGMQ::Errors::MultiQueueInvalidError] if queue_names is not an Array, is empty or has more than 50
      #   names
      #
      # @example Read from multiple queues (gets first available from any queue)
      #   msg = client.read_multi(['orders', 'notifications', 'emails'], vt: 30, limit: 1).first
      #   puts "Got message from: #{msg.queue_name}"
      #
      # @example Read up to 5 messages from any of the queues
      #   messages = client.read_multi(['queue1', 'queue2', 'queue3'], vt: 30, qty: 5, limit: 5)
      #   messages.each do |msg|
      #     puts "Processing #{msg.queue_name}: #{msg.message}"
      #     client.delete(msg.queue_name, msg.msg_id)
      #   end
      #
      # @example Poll all queues efficiently (single connection)
      #   loop do
      #     messages = client.read_multi(
      #       ['orders', 'emails', 'webhooks'],
      #       vt: 30,
      #       qty: 10,
      #       limit: 10
      #     )
      #     break if messages.empty?
      #     messages.each { |msg| process(msg) }
      #   end
      def read_multi(
        queue_names,
        vt: DEFAULT_VT,
        qty: 1,
        limit: nil
      )
        MULTI_QUEUE_CONTRACT.validate!({ queue_names: queue_names }, Errors::MultiQueueInvalidError)

        # Validate all queue names (prevents SQL injection)
        queue_names.each { |qn| validate_queue_name!(qn) }

        rows =
          if single_query_read?(qty, limit, queue_names.size)
            read_multi_union(queue_names, vt, qty, limit)
          else
            read_multi_in_order(queue_names, vt, qty, limit)
          end

        rows.map { |row| Message.new(row) }
      end

      # Reads from multiple queues with long-polling (waits for messages)
      #
      # Efficiently polls multiple queues waiting for the first available message. This uses a single connection with
      # periodic polling until a message arrives or the timeout is reached.
      #
      # @param queue_names [Array<String>] array of queue names to poll
      # @param vt [Integer] visibility timeout in seconds
      # @param qty [Integer] max messages to read per queue
      # @param limit [Integer, nil] max total messages across all queues; messages past it are not read
      # @param max_poll_seconds [Integer] maximum seconds to wait for messages
      # @param poll_interval_ms [Integer] milliseconds between polls
      # @return [Array<PGMQ::Message>] array of messages (empty if timeout)
      # @raise [PGMQ::Errors::MultiQueueInvalidError] if queue_names is not an Array, is empty or has more than 50
      #   names
      #
      # @example Wait for first available message from any queue
      #   msg = client.read_multi_with_poll(
      #     ['orders', 'notifications', 'emails'],
      #     vt: 30,
      #     max_poll_seconds: 5
      #   ).first
      #
      # @example Worker loop with efficient multi-queue polling
      #   loop do
      #     messages = client.read_multi_with_poll(
      #       ['queue1', 'queue2', 'queue3'],
      #       vt: 30,
      #       qty: 10,
      #       limit: 10,
      #       max_poll_seconds: 5
      #     )
      #
      #     messages.each do |msg|
      #       process(msg.queue_name, msg.message)
      #       client.delete(msg.queue_name, msg.msg_id)
      #     end
      #   end
      def read_multi_with_poll(
        queue_names,
        vt: DEFAULT_VT,
        qty: 1,
        limit: nil,
        max_poll_seconds: 5,
        poll_interval_ms: 100
      )
        MULTI_QUEUE_CONTRACT.validate!({ queue_names: queue_names }, Errors::MultiQueueInvalidError)

        start_time = Time.now
        poll_interval_seconds = poll_interval_ms / 1000.0

        loop do
          # Try to read from any queue
          messages = read_multi(queue_names, vt: vt, qty: qty, limit: limit)
          return messages if messages.any?

          # Check timeout
          elapsed = Time.now - start_time
          break if elapsed >= max_poll_seconds

          # Sleep for poll interval (or remaining time, whichever is less)
          remaining = max_poll_seconds - elapsed
          sleep [poll_interval_seconds, remaining].min
        end

        [] # Return empty array on timeout
      end

      # Pops a message from multiple queues (atomic read + delete)
      #
      # Efficiently gets and immediately deletes the first available message from any of the specified queues. Uses a
      # single query with UNION ALL.
      #
      # @param queue_names [Array<String>] array of queue names
      # @return [PGMQ::Message, nil] message with queue_name attribute, or nil if no messages
      # @raise [PGMQ::Errors::MultiQueueInvalidError] if queue_names is not an Array, is empty or has more than 50
      #   names
      #
      # @example Get first available message from any queue and auto-delete
      #   msg = client.pop_multi(['orders', 'notifications', 'emails'])
      #   if msg
      #     puts "Got message from #{msg.queue_name}"
      #     process(msg.message)
      #     # No need to delete - already deleted!
      #   end
      #
      # @example Worker loop with atomic pop from multiple queues
      #   loop do
      #     msg = client.pop_multi(['queue1', 'queue2', 'queue3'])
      #     break unless msg
      #     process(msg.queue_name, msg.message)
      #   end
      def pop_multi(queue_names)
        MULTI_QUEUE_CONTRACT.validate!({ queue_names: queue_names }, Errors::MultiQueueInvalidError)

        # Validate all queue names
        queue_names.each { |qn| validate_queue_name!(qn) }

        # Build UNION ALL query for all queues
        union_queries = queue_names.map do |queue_name|
          escaped_name = queue_name.gsub("'", "''")
          "SELECT '#{escaped_name}'::text as queue_name, * FROM pgmq.pop('#{escaped_name}'::text)"
        end

        sql = "#{union_queries.join("\nUNION ALL\n")}\nLIMIT 1"

        result = with_connection do |conn|
          conn.exec(sql)
        end

        return nil if result.ntuples.zero?

        Message.new(result[0])
      end

      private

      # Whether the single UNION ALL query reads exactly the messages it returns
      #
      # When all queues together cannot return more than the limit, LIMIT cannot cut a read short. With qty <= 1
      # each queue read returns at most one message and PostgreSQL stops the Append once the limit is reached,
      # so no queue reads past it. A nil limit reads everything and takes the same path: +nil.to_i+ is 0.
      #
      # @param qty [Integer] max messages to read per queue
      # @param limit [Integer, nil] max total messages across all queues
      # @param queue_count [Integer] number of queues to read
      # @return [Boolean] true when the UNION ALL query is exact
      def single_query_read?(qty, limit, queue_count)
        return true if qty.to_i <= 1
        return true if limit.to_i <= 0

        qty.to_i * queue_count <= limit.to_i
      end

      # Reads all queues with one UNION ALL query
      #
      # @param queue_names [Array<String>] validated queue names to read
      # @param vt [Integer] visibility timeout in seconds
      # @param qty [Integer] max messages to read per queue
      # @param limit [Integer, nil] max total messages across all queues
      # @return [PG::Result] rows with the queue_name column
      def read_multi_union(queue_names, vt, qty, limit)
        # Note: Queue names are validated, so this is safe from SQL injection.
        sql = queue_names.map { |queue_name| multi_read_sql(queue_name, vt, qty) }.join("\nUNION ALL\n")
        sql += "\nLIMIT #{limit.to_i}" if limit

        with_connection do |conn|
          conn.exec(sql)
        end
      end

      # Reads the queues one by one, in order, until the limit is reached
      #
      # Each read takes only what the limit still allows, so no message is read without being returned. The
      # reads run in one transaction, atomic the way the single UNION ALL query is: a failed queue read rolls
      # back what the earlier queues read.
      #
      # @param queue_names [Array<String>] validated queue names to read
      # @param vt [Integer] visibility timeout in seconds
      # @param qty [Integer] max messages to read per queue
      # @param limit [Integer] max total messages across all queues, positive
      # @return [Array<Hash>] rows with the queue_name column
      def read_multi_in_order(queue_names, vt, qty, limit)
        with_connection do |conn|
          # A nested BEGIN would end a transaction the caller opened at its COMMIT, so only a connection that
          # runs no transaction of its own gets one here; inside client.transaction the reads join that one.
          if conn.transaction_status == PG::PQTRANS_IDLE
            conn.transaction { read_queues_in_order(conn, queue_names, vt, qty, limit) }
          else
            read_queues_in_order(conn, queue_names, vt, qty, limit)
          end
        end
      end

      # Runs one pgmq.read per queue until the limit is reached
      #
      # @param conn [PG::Connection] connection to read on
      # @param queue_names [Array<String>] validated queue names to read
      # @param vt [Integer] visibility timeout in seconds
      # @param qty [Integer] max messages to read per queue
      # @param limit [Integer] max total messages across all queues, positive
      # @return [Array<Hash>] rows with the queue_name column
      def read_queues_in_order(conn, queue_names, vt, qty, limit)
        rows = []
        remaining = limit.to_i

        queue_names.each do |queue_name|
          break if remaining.zero?

          result = conn.exec(multi_read_sql(queue_name, vt, [qty.to_i, remaining].min))
          result.each { |row| rows << row }
          remaining -= result.ntuples
        end

        rows
      end

      # Builds one queue's SELECT of a multi-queue read
      #
      # Queue names are validated by the caller, so the query is safe from SQL injection.
      #
      # @param queue_name [String] validated queue name to read
      # @param vt [Integer] visibility timeout in seconds
      # @param qty [Integer] max messages to read from this queue
      # @return [String] the SELECT statement
      def multi_read_sql(queue_name, vt, qty)
        # Escape single quotes in queue name (though validation should prevent this)
        escaped_name = queue_name.gsub("'", "''")
        "SELECT '#{escaped_name}'::text as queue_name, * " \
          "FROM pgmq.read('#{escaped_name}'::text, #{vt.to_i}, #{qty.to_i})"
      end
    end
  end
end
