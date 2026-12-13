# frozen_string_literal: true

# A forked child shares every inherited socket with its parent. Whatever the child does with an inherited connection
# (close it, let GC finish it, or send a query) reaches the parent's PostgreSQL session.
describe "PGMQ::Connection across a fork" do
  # Runs the block in a forked child and returns what it wrote to the pipe. The child leaves through exit!, so no
  # finalizer and no at_exit hook (minitest, SimpleCov) runs there: only what the block does reaches the sockets.
  def in_child
    reader, writer = IO.pipe
    pid = fork do
      reader.close
      begin
        writer.write(yield.to_s)
        writer.close
        exit!(0)
      rescue Exception => e # rubocop:disable Lint/RescueException
        writer.write("#{e.class}: #{e.message}")
        writer.close
        exit!(1)
      end
    end
    writer.close
    output = reader.read
    _, status = Process.wait2(pid)

    assert_predicate status, :success?, "child failed: #{output}"

    output
  ensure
    reader&.close
  end

  def backend_pid(conn)
    conn.exec("SELECT pg_backend_pid()").getvalue(0, 0)
  end

  describe "with connections it opens itself" do
    before { @connection = PGMQ::Connection.new(TEST_DB_PARAMS, pool_size: 2) }
    after { @connection.close }

    it "leaves the parent's idle pooled connection alive" do
      held = @connection.with_connection { |conn| conn }
      pid_before = backend_pid(held)

      in_child { :ok }

      assert_equal pid_before, backend_pid(held)
    end

    it "points the inherited sockets at /dev/null, so a close in the child writes nowhere" do
      held = @connection.with_connection { |conn| conn }
      pid_before = backend_pid(held)

      in_child { held.close }

      assert_equal pid_before, backend_pid(held)
    end

    it "also covers a connection another thread has checked out while the process forks" do
      checked_out = Queue.new
      release = Queue.new
      holder = Thread.new do
        @connection.with_connection do |conn|
          checked_out << conn
          release.pop(timeout: 10)
        end
      end
      busy = checked_out.pop(timeout: 10)
      # The holder only waits on the queue, so asking the raw connection here does not race it.
      pid_before = backend_pid(busy)

      in_child { busy.close }

      release << :done

      assert_equal holder, holder.join(10)
      assert_equal pid_before, backend_pid(busy)
    end

    it "skips a connection that is already closed" do
      closed = @connection.with_connection { |conn| conn }
      closed.close

      assert_equal "ok", in_child { :ok }
      # The parent's next checkout resets the closed connection it finds in the pool
      @connection.with_connection { |conn| conn.exec("SELECT 1") }
    end

    it "skips a connection whose socket cannot be read" do
      broken = @connection.with_connection { |conn| conn }
      broken.expects(:socket_io).raises(PG::ConnectionBad, "PQsocket() can't get socket descriptor")

      # What the hook does in a child, run here, so the rescue is seen by coverage (a child's is not)
      @connection.__send__(:discard_inherited_connections)

      refute_same broken, @connection.with_connection { |conn| conn }
    ensure
      broken&.close
    end

    it "keeps the parent's sessions through many forks, and a grandchild keeps the child's" do
      held = @connection.with_connection { |conn| conn }
      pid_before = backend_pid(held)

      3.times { in_child { held.close } }

      assert_equal pid_before, backend_pid(held)

      child_ok = in_child do
        own = @connection.with_connection { |conn| conn }
        own_pid = backend_pid(own)
        in_child { own.close }
        backend_pid(own) == own_pid
      end

      assert_equal "true", child_ok
      assert_equal pid_before, backend_pid(held)
    end

    it "refuses a call nested in a block the parent was running when it forked" do
      parent_pid = nil
      nested_error = @connection.with_connection do |conn|
        parent_pid = backend_pid(conn)
        in_child do
          @connection.with_connection { |_conn| "ran on a new session" }
        rescue PGMQ::Errors::ConnectionError => e
          e.message
        end
      end

      assert_match(/inherited across a fork/, nested_error)
      assert_equal parent_pid, @connection.with_connection { |conn| backend_pid(conn) }
    end

    it "lets the child of a closed connection manager find it still closed" do
      held = @connection.with_connection { |conn| conn }
      @connection.close

      child_error = in_child do
        @connection.with_connection { |_conn| "reopened" }
      rescue PGMQ::Errors::ConnectionError => e
        e.message
      end

      assert_match(/pool is closed/, child_error)
      assert_predicate held, :finished?
    end

    it "gives the child a pool of its own when a reload reopened a closed one" do
      # Without auto_reconnect, a detached connection handed out in the child fails its first call instead of being reset
      connection = PGMQ::Connection.new(TEST_DB_PARAMS, pool_size: 1, auto_reconnect: false)
      connection.close
      connection.reload
      parent_pid = connection.with_connection { |conn| backend_pid(conn) }

      child_pid = in_child { connection.with_connection { |conn| backend_pid(conn) } }

      refute_equal parent_pid, child_pid
      assert_equal parent_pid, connection.with_connection { |conn| backend_pid(conn) }
    ensure
      connection&.close
    end

    it "runs when a trap handler forks" do
      parent = Process.pid
      child = nil
      previous = Signal.trap("USR2") do
        child = fork { exit!(0) }
      rescue Exception # rubocop:disable Lint/RescueException
        # A child the hook broke would go on running this test as a second copy of the suite
        exit!(3) unless Process.pid == parent
        raise
      end
      Process.kill("USR2", Process.pid)
      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 10
      sleep 0.01 until child || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline

      refute_nil child, "the trap handler never forked"
      _, status = Process.wait2(child)

      assert_predicate status, :success?, "child exited #{status.exitstatus}"
    ensure
      Signal.trap("USR2", previous || "DEFAULT")
    end

    it "gives the child fresh connections of its own" do
      parent_pid = @connection.with_connection { |conn| backend_pid(conn) }

      child_pid = in_child { @connection.with_connection { |conn| backend_pid(conn) } }

      refute_equal parent_pid, child_pid
      assert_equal parent_pid, @connection.with_connection { |conn| backend_pid(conn) }
    end
  end

  describe "with connections from a callable" do
    it "never closes the caller's connection" do
      shared = PG.connect(TEST_DB_PARAMS)
      connection = PGMQ::Connection.new(-> { shared }, pool_size: 1)
      connection.with_connection { |conn| conn.exec("SELECT 1") }
      pid_before = backend_pid(shared)

      in_child { :ok }

      refute_predicate shared, :finished?
      assert_equal pid_before, backend_pid(shared)
    ensure
      connection&.close
      shared.close unless shared.nil? || shared.finished?
    end

    it "asks the callable again for the child's connections" do
      opened = []
      connection = PGMQ::Connection.new(-> { PG.connect(TEST_DB_PARAMS).tap { |conn| opened << conn } }, pool_size: 1)
      parent_pid = connection.with_connection { |conn| backend_pid(conn) }

      child_pid = in_child { connection.with_connection { |conn| backend_pid(conn) } }

      refute_equal parent_pid, child_pid
      assert_equal parent_pid, connection.with_connection { |conn| backend_pid(conn) }
    ensure
      connection&.close
      opened&.each { |conn| conn.close unless conn.finished? }
    end
  end
end
