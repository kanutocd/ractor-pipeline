# frozen_string_literal: true

require "test_helper"

# Compute-based delay, callable from worker Ractors (top-level method).
# Not Kernel#sleep: sub-ms sleep inside a Ractor is unreliable (Ruby 4.0.x
# returns early from it).
def busy_wait(n) = (i = 0; i += 1 while i < n; i)

class TrackedPipelineSource < Ractor::Pipeline::Source
  attr_reader :spawned_workers

  def initialize(source, **options)
    super
    @spawned_workers = []
  end

  private

  def spawn_worker(ctrl, node, index)
    worker = super
    @spawned_workers << worker
    worker
  end
end

class PartiallyFailingPipelineSource < TrackedPipelineSource
  private

  def spawn_worker(ctrl, node, index)
    raise "worker startup failed" if @spawned_workers.any?

    super
  end
end

class Ractor::PipelineTest < Test::Unit::TestCase
  include Ractor::Pipeline

  test "VERSION" do
    assert do
      ::Ractor::Pipeline.const_defined?(:VERSION)
    end
  end

  test "pipe + reduce" do
    sum = stream([1, 2, 3]).
            pipe{ it * 2 }.
            reduce(0){ |acc, n| acc + n }
    assert_equal 12, sum
  end

  test "single-lane stages preserve order" do
    result = stream(1..10).
               pipe{ it * 10 }.
               pipe{ it + 1 }.
               to_a
    assert_equal((1..10).map{ it * 10 + 1 }, result)
  end

  test "filter_pipe sends the original element" do
    result = stream(1..10).
               filter_pipe{ it.even? }.
               to_a
    assert_equal [2, 4, 6, 8, 10], result
  end

  test "flat_pipe expands one input to many outputs" do
    result = stream([1, 2, 3]).
               flat_pipe{ [it] * it }.
               to_a
    assert_equal [1, 2, 2, 3, 3, 3], result.sort
  end

  test "multi-lane stage processes every element" do
    result = stream(1..100).
               pipe(lanes: 4){ it * 2 }.
               to_a
    assert_equal((1..100).map{ it * 2 }, result.sort)
  end

  test "routed stage keeps each partition on its selected lane in order" do
    route = Ractor.shareable_proc { |record| record[0] }
    setup = Ractor.shareable_proc { |worker_index| worker_index }
    records = 60.times.map { |sequence| [sequence % 3, sequence] }
    result = stream(records, batch: 5).
               pipe(lanes: 3, route:, worker_setup: setup) do |record, worker_index|
                 [record[0], record[1], worker_index]
               end.to_a

    assert result.all? { |key, _sequence, worker_index| key == worker_index }
    result.group_by(&:first).each do |key, rows|
      assert_equal records.select { |record| record[0] == key }.map(&:last), rows.map { |row| row[1] }
    end
  end

  test "routed stage keeps nil routes on demand scheduling" do
    route = Ractor.shareable_proc { |record| record[0] }
    records = [[0, :affine_a], [nil, :dynamic_a], [1, :affine_b], [nil, :dynamic_b]]
    result = stream(records, batch: 1).
               pipe(lanes: 2, route:) { |record| record }.to_a

    assert_equal records.sort_by(&:last), result.sort_by(&:last)
  end

  test "an upstream lane can route results to a selected downstream lane" do
    route = Ractor.shareable_proc { |record| record[0] }
    setup = Ractor.shareable_proc { |worker_index| worker_index }
    result = stream(0...80).
               pipe(lanes: 2) { |value| [value % 3, value] }.
               pipe(lanes: 3, route:, worker_setup: setup) do |record, worker_index|
                 [record[0], record[1], worker_index]
               end.to_a

    assert_equal 80, result.size
    assert result.all? { |key, _value, worker_index| key == worker_index }
  end

  test "routed head stage waits for the selected lane's demand" do
    source = Object.new
    class << source
      attr_reader :reads

      def each
        @reads = 0
        loop { yield (@reads += 1) }
      end
    end
    route = Ractor.shareable_proc { |_value| 0 }
    feed_probe = FEED_PROBE
    stream(source).pipe(lanes: 3, route:) do |value|
      feed_probe << 1
      busy_wait(20_000)
      value
    end.first(3)
    sleep 0.2
    feed_probe << :end_marker
    started = 0
    started += 1 until feed_probe.receive == :end_marker

    assert_operator source.reads, :<=, started + Ractor::Pipeline::CREDIT
  end

  LIFECYCLE_EVENTS = Ractor::Port.new

  test "worker setup state is local, reused, and torn down in each lane" do
    events = LIFECYCLE_EVENTS
    setup = Ractor.shareable_proc do |worker_index|
      state = [worker_index, Ractor.current.object_id]
      events << [:setup, *state]
      state
    end
    teardown = Ractor.shareable_proc do |state|
      events << [:teardown, state[0], state[1], Ractor.current.object_id]
    end
    job = Ractor.shareable_proc do |value, state|
      events << [:work, value, state[0], state[1], Ractor.current.object_id]
      [value, state[0], state[1]]
    end

    result = stream(1..40).pipe(lanes: 4, worker_setup: setup, worker_teardown: teardown, &job).to_a
    events_seen = []
    until events_seen.count { |event| event[0] == :teardown } == 4
      events_seen << events.receive
    end
    setup_events = events_seen.select { |event| event[0] == :setup }
    work_events = events_seen.select { |event| event[0] == :work }
    teardown_events = events_seen.select { |event| event[0] == :teardown }

    assert_equal 4, setup_events.size
    assert_equal 4, teardown_events.size
    assert_equal 40, work_events.size
    assert work_events.all? { |event| event[3] == event[4] }
    assert teardown_events.all? { |event| event[2] == event[3] }
    assert_equal 4, result.map { |row| row[1] }.uniq.size
  end

  test "worker setup failure is reported instead of hanging startup" do
    setup = Ractor.shareable_proc do |worker_index|
      raise "setup failed for lane #{worker_index}" if worker_index == 1

      worker_index
    end
    error = assert_raise(Ractor::Pipeline::WorkerStartupError) do
      stream([1]).pipe(lanes: 3, worker_setup: setup) { |value, state| [value, state] }.to_a
    end
    assert_equal 1, error.worker_index
    assert_match "setup failed for lane 1", error.message
  end

  test "worker teardown failure is delivered to the terminal" do
    teardown = Ractor.shareable_proc { |_state| raise "teardown failed" }
    error = assert_raise(Ractor::Pipeline::WorkerCleanupError) do
      stream([1]).pipe(lanes: 1, worker_setup: Ractor.shareable_proc { :state },
                       worker_teardown: teardown) { |value, _state| value }.to_a
    end
    assert_equal 0, error.worker_index
    assert_match "teardown failed", error.message
  end

  test "worker execution failure retains lane identity and original exception" do
    error = assert_raise(RuntimeError) do
      stream([:failed]).pipe(lanes: 2) { |_value| raise "stage failed" }.to_a
    end

    assert_includes [0, 1], error.instance_variable_get(:@ractor_pipeline_worker_index)
    assert_equal "stage failed", error.message
  end

  test "empty pipeline just forwards the source" do
    assert_equal [1, 2, 3], stream([1, 2, 3]).to_a
  end

  test "raising SKIP drops the element in every stage kind" do
    assert_equal [1, 2, 4], stream(["1", "2", "x", "4"]).
                              pipe{ Integer(it) rescue raise(SKIP) }.
                              to_a
    # nil stays ordinary data
    assert_equal [nil, 1], stream([:nil, 1, :skip]).
                             pipe{ raise SKIP if it == :skip; it == :nil ? nil : it }.
                             to_a
    assert_equal [2, 4], stream(1..5).
                           filter_pipe{ raise SKIP if it == 5; it.even? }.
                           to_a
    assert_equal [1, 1, 3, 3], stream([1, 2, 3], batch: 2).
                                 flat_pipe{ raise SKIP if it.even?; [it, it] }.
                                 to_a.sort
    # a bare `rescue => e` in the block cannot swallow a SKIP
    assert_equal [1, 3], stream(1..3).
                           pipe{ begin; raise SKIP if it.even?; rescue => e; :swallowed; end; it }.
                           to_a
  end

  test "batching is transparent and keeps single-lane order" do
    assert_equal((1..50).map{ it * 2 }, stream(1..50, batch: 7).pipe{ it * 2 }.to_a)
    assert_equal [2, 4, 6, 8, 10], stream(1..10, batch: 3).filter_pipe{ it.even? }.to_a
    assert_equal [1, 2, 2, 3, 3, 3], stream([1, 2, 3], batch: 2).flat_pipe{ [it] * it }.to_a.sort
    assert_equal 500, stream(1..1000, batch: 64).filter_pipe(lanes: 3){ it.odd? }.count
    assert_equal [], stream(1..10, batch: 4).filter_pipe{ false }.to_a
  end

  test "deep mixed chain with batching" do
    expected = (1..300).map{ it + 1 }.reject{ it % 3 == 0 }.map{ it * 2 }.
                        flat_map{ [it, it + 1] }.select(&:even?).map{ it - 1 }.sort
    [1, 7].each do |b|
      result = stream(1..300, batch: b).
                 pipe{ it + 1 }.
                 filter_pipe{ it % 3 != 0 }.
                 pipe(lanes: 4){ it * 2 }.
                 flat_pipe{ [it, it + 1] }.
                 filter_pipe(lanes: 2){ it.even? }.
                 pipe{ it - 1 }.
                 to_a
      assert_equal expected, result.sort
    end
  end

  FEED_PROBE = Ractor::Port.new

  test "a multi-lane head pulls: the feeder never outruns worker demand" do
    # The throttling guarantee is a credit invariant: every read is
    # backed by a demand token, and tokens issued = CREDIT * lanes
    # initially + one per processed batch. So at any point
    #   reads <= processed + CREDIT * lanes
    # independent of how long the terminal takes to cancel (the absolute
    # read count does depend on scheduling; the margin does not).
    src = Object.new
    class << src
      attr_reader :reads
      def each
        @reads = 0
        loop { yield (@reads += 1) }
      end
    end
    feed_probe = FEED_PROBE
    stream(src).pipe(lanes: 2) { feed_probe << 1; busy_wait(20_000); it }.first(3)
    sleep 0.2 # let cancelled workers finish their current element
    feed_probe << :end_marker
    processed = 0
    processed += 1 until feed_probe.receive == :end_marker
    assert_operator src.reads, :<=, processed + Ractor::Pipeline::CREDIT * 2
  end

  test "stream1 flows one object as a single element" do
    assert_equal [42], stream1(42).to_a
    # even an each-able object is a single element
    assert_equal [[1, 2, 3]], stream1([1, 2, 3]).to_a
    assert_equal 6, stream1([1, 2, 3]).pipe{ it.sum }.first
  end

  test "count" do
    assert_equal 50, stream(1..100).filter_pipe(lanes: 2){ it.odd? }.count
  end

  DRAIN_PROBE = Ractor::Port.new

  test "join runs the pipeline for side effects and returns self" do
    drain_probe = DRAIN_PROBE
    pl = stream(1..10).pipe(lanes: 2) { drain_probe << it }
    assert_same pl, pl.join
    drain_probe << :end_marker
    seen = []
    until (v = drain_probe.receive) == :end_marker
      seen << v
    end
    assert_equal (1..10).to_a, seen.sort
  end

  test "each yields every element and returns self" do
    seen = []
    pl = stream(1..5).pipe{ it + 1 }
    assert_same pl, pl.each{ seen << it }
    assert_equal [2, 3, 4, 5, 6], seen
  end

  test "first terminates an infinite stream" do
    assert_equal [1, 4, 9], stream(1..).pipe{ it * it }.first(3)
    assert_equal 1, stream(1..).pipe{ it }.first
    assert_equal [], stream(1..).pipe{ it }.first(0)
  end

  PROBE = Ractor::Port.new

  test "cancellation stops workers without draining the backlog" do
    probe = PROBE
    stream(1..20_000).
      pipe{ it }.                                    # fast stage builds up a backlog
      pipe{ probe << it; busy_wait(30_000); it }.     # slow stage reports what it processed
      first(2)
    sleep 0.2 # without cancellation the slow stage would drain ~600 more elements here
    probe << :end_marker
    processed = 0
    processed += 1 until probe.receive == :end_marker
    assert_operator processed, :<, 100
  end

  test "tee broadcasts to every branch" do
    result = stream(1..3).
               tee(
                 pipe{ [:a, it] },
                 pipe{ [:b, it] },
               ).
               to_a
    assert_equal [[:a, 1], [:a, 2], [:a, 3], [:b, 1], [:b, 2], [:b, 3]],
                 result.sort_by{ |tag, n| [tag.to_s, n] }
  end

  test "stage exception is re-raised at the terminal operation" do
    e = assert_raise(RuntimeError) do
      stream(1..10).pipe{ raise "boom at #{it}" if it == 5; it }.to_a
    end
    assert_equal "boom at 5", e.message
  end

  test "source exception is re-raised at the terminal operation" do
    src = Object.new
    def src.each = raise IOError, "broken source"
    stream = TrackedPipelineSource.new(src).pipe(lanes: 2){ it }
    assert_raise(IOError) do
      stream.to_a
    end
    assert_equal 2, stream.spawned_workers.size
    assert_equal stream.spawned_workers.size, stream.spawned_workers.count { |worker| worker.join }
  end

  test "terminal callback exceptions clean up feeder and workers" do
    stream = TrackedPipelineSource.new(1..10).pipe(lanes: 2){ it }
    assert_raise(RuntimeError) do
      stream.each { raise "terminal failed" }
    end
    assert_equal 2, stream.spawned_workers.size
    assert_equal stream.spawned_workers.size, stream.spawned_workers.count { |worker| worker.join }
  end

  test "partial worker startup failure cleans up workers already created" do
    source = PartiallyFailingPipelineSource.new([1]).pipe(lanes: 2){ it }
    error = assert_raise(RuntimeError) { source.to_a }
    assert_equal "worker startup failed", error.message
    assert_equal 1, source.spawned_workers.size
    assert_equal source.spawned_workers.size, source.spawned_workers.count { |worker| worker.join }
  end

  test "capturing a non-shareable value raises at construction time" do
    buf = String.new("mutable")
    assert_raise(Ractor::IsolationError) do
      stream(1..3).pipe{ buf + it.to_s }
    end
  end

  test "capturing a shareable value snapshots it" do
    factor = 10
    assert_equal [10, 20, 30], stream(1..3).pipe{ it * factor }.to_a
  end

  test "argument validation" do
    assert_raise(ArgumentError){ stream(nil) }
    assert_raise(ArgumentError){ stream([]).pipe(lanes: 0){ it } }
    assert_raise(ArgumentError){ stream([]).pipe }
    assert_raise(ArgumentError){ stream([]).tee(pipe{ it }, Object.new) }
  end
end
