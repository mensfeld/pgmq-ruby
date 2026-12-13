# frozen_string_literal: true

# Example: Forking with a live client
#
# A preforking server or job runner creates its client in the parent, then forks. Each child shares the parent's open
# sockets, so a connection closed in the child (by the code, the garbage collector or Ruby's exit) would end the
# parent's session. This forks children that use the client, run the garbage collector and exit normally, so every
# finalizer runs, and checks that the parent's pooled sessions, and a callable's connection, are still alive.
#

def backend_pid(conn)
  conn.exec("SELECT pg_backend_pid()").getvalue(0, 0)
end

# Forks a child that runs the block, collects garbage and exits normally (at_exit hooks and finalizers included)
def fork_and_exit_normally(&block)
  pid = fork do
    block.call
    GC.start
  end
  _, status = Process.wait2(pid)
  raise "Child failed: #{status.inspect}" unless status.success?
end

ExampleHelper.run_example("Forking with a live client") do |client, queues, _interrupted|
  queue = ExampleHelper.unique_queue_name("fork")
  queues << queue
  client.create(queue)

  # 1. Connections the pool opened itself: keep two idle sessions, fork, and use the client in the child
  forking_client = ExampleHelper.create_client(pool_size: 2)
  idle = []
  forking_client.connection.with_connection do |first|
    idle << first
    Thread.new { forking_client.connection.with_connection { |second| idle << second } }.join
  end
  pids_before = idle.map { |conn| backend_pid(conn) }
  puts "Parent holds idle sessions #{pids_before.inspect}"

  fork_and_exit_normally do
    forking_client.produce(queue, ExampleHelper.to_json({ from: "child" }))
  end

  pids_after = idle.map { |conn| backend_pid(conn) }
  raise "Parent sessions changed: #{pids_before} -> #{pids_after}" unless pids_after == pids_before

  message = forking_client.read(queue, vt: 30)
  raise "Child's message missing" unless message && ExampleHelper.parse_message(message)["from"] == "child"

  puts "Parent sessions survived the child's exit; the child produced on a connection of its own"

  # 2. A callable's connection (as with ActiveRecord's raw connection) survives too
  shared = PG.connect(ExampleHelper::DB_PARAMS)
  callable_client = PGMQ::Client.new(-> { shared }, pool_size: 1)
  callable_client.list_queues
  shared_pid = backend_pid(shared)

  fork_and_exit_normally { :nothing }

  raise "Callable's connection was closed" if shared.finished?
  raise "Callable's session changed" unless backend_pid(shared) == shared_pid

  puts "Callable's connection #{shared_pid} survived the child's exit"
ensure
  forking_client&.close
  callable_client&.close
  shared&.close unless shared.nil? || shared.finished?
end
