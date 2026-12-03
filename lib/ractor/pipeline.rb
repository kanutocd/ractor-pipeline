# frozen_string_literal: true

require_relative "pipeline/version"

# Ractor::Pipeline: a DSL to build stream processing pipelines with Ractors.
#
#   include Ractor::Pipeline
#
#   stream(File.foreach(name)).
#     filter_pipe(lanes: 4){ it.include?("foo") }.
#     reduce([0, 0, 0]) do |(lines, words, bytes), line|
#       [lines + 1, words + line.scan(/\S+/).size, bytes + line.bytesize]
#     end
#
# Execution model:
#   * stream(source, batch: k) feeds the source into the pipeline from a
#     Thread in the caller Ractor, k elements per message (default 1).
#     Batching is transparent: stage blocks always see single elements.
#   * pipe/filter_pipe/flat_pipe are persistent Ractor stages; each stage
#     spawns `lanes:` (default 1) worker Ractors at terminal-operation
#     time. Workers process many elements; no Ractor is created per
#     element.
#   * Boundaries into a multi-lane stage (lanes > 1) are demand-driven
#     (pull): a lane worker sends a ready token upstream when it can take
#     more work, and producers send a batch only to a worker they hold a
#     token for (CREDIT tokens per producer/consumer pair). A busy worker
#     stops sending tokens, so work never piles up behind it. Boundaries
#     with a single consumer (lanes: 1 stages, and the terminal) are plain
#     push.
#   * When the head stage is multi-lane, the feeder reads the source only
#     while it holds tokens, so a fast or infinite source cannot flood the
#     pipeline.
#   * tee broadcasts each element to every branch; branch outputs are
#     merged (unordered) into one downstream stream.
#   * reduce/each/to_a/count/first/join are terminal operations executed
#     in the caller Ractor (join runs the pipeline purely for its side
#     effects, discarding output).
#
# Semantics notes:
#   * Ordering: a chain of lanes: 1 stages preserves input order (also
#     with batch:). Multi-lane stages are unordered.
#   * End of stream is an in-band EOS message: each worker counts EOS from
#     its upstream producers, drains its buffered output, and then
#     broadcasts EOS downstream, so fan-in and fan-out shut down cleanly.
#   * Cancellation (first, exceptions): the terminal closes its out_port
#     and broadcasts a cancel message to every worker. Workers exit
#     immediately, dropping their backlog; sends to closed ports raise
#     Ractor::ClosedError and cascade the closure upstream (SIGPIPE-style).
#   * Non-shareable objects are deep-copied at each Ractor boundary
#     (Ractor::Port#send default). tee copies an element once per branch.
#   * Stage blocks are isolated with Ractor.shareable_proc at DSL
#     construction time: they may capture shareable outer values (they are
#     snapshotted), and capturing a non-shareable value raises
#     Ractor::IsolationError at pipe/filter_pipe/flat_pipe call time.
#   * An exception raised in a stage block cancels the pipeline and is
#     re-raised by the terminal operation in the caller Ractor.
#   * Push links are unbounded (no backpressure); pull links are bounded
#     by CREDIT batches per producer/consumer pair.
#
# Message protocol (one input Port per worker; messages are tagged):
#   [:init, groups, ups, n_producers, batch_size]
#            groups: [[ports, pull?, route, lanes], ...] per destination
#   [:data, batch, from]   # from: replenish target on pull links, else nil
#   [:ready, port]         # demand token (pull links only)
#   [:eos]                 # counted per upstream producer
#   [:failure, exception]  # forwarded to the terminal, which raises it
#   [:cancel]
class Ractor
  module Pipeline
    class Error < StandardError
      def secondary_errors = @secondary_errors || [].freeze

      def add_secondary_error(error)
        (@secondary_errors ||= []) << error
      end
    end

    # Raised in a stage block to drop the current element:
    #
    #   pipe{ Integer(it) rescue raise(SKIP) }
    #   pipe{ raise SKIP if broken?(it); fix(it) }
    #
    # SKIP is for exceptional cases (systematic thinning is what
    # filter_pipe is for), so it is priced accordingly: the happy path
    # costs nothing and each skip costs one exception (~0.5us). It
    # inherits Exception, not StandardError, so a bare `rescue => e` in
    # the block cannot swallow it by accident.
    class SKIP < Exception; end

    CREDIT = 2 # ready tokens per (producer, consumer) pair on pull links

    STOP = Object.new # throw tag for early termination (caller Ractor only)
    private_constant :STOP

    Stage = Struct.new(:kind, :lanes, :job, :branches, :worker_setup, :worker_teardown, :route)

    # Common stage-building vocabulary for Source and Branch.
    module Stages
      def stages = @stages ||= []

      # Apply the block to each element and send the return value downstream.
      # `worker_setup` creates one state object in each lane Ractor, which is
      # passed as the stage block's second argument. `worker_teardown` closes
      # that state in its owner. `route` selects an input lane by index.
      def pipe(lanes: 1, worker_setup: nil, worker_teardown: nil, route: nil, &block)
        add_stage(:pipe, lanes, block, worker_setup:, worker_teardown:, route:)
      end

      # Send the element itself downstream iff the block returns truthy.
      def filter_pipe(lanes: 1, worker_setup: nil, worker_teardown: nil, route: nil, &block)
        add_stage(:filter_pipe, lanes, block, worker_setup:, worker_teardown:, route:)
      end

      # The block returns an each-able object; each of its elements is sent
      # downstream (1 input -> N outputs).
      def flat_pipe(lanes: 1, worker_setup: nil, worker_teardown: nil, route: nil, &block)
        add_stage(:flat_pipe, lanes, block, worker_setup:, worker_teardown:, route:)
      end

      # Broadcast each element to every branch. Branch outputs are merged
      # (unordered) into one downstream stream.
      #
      #   stream(src).tee(
      #     pipe{ A(it) },
      #     pipe{ B(it) },
      #   ).to_a
      def tee(*branches)
        branches.each do |br|
          raise ArgumentError, "tee branch must be a stage list (use pipe{}/filter_pipe{})" unless Branch === br
          raise ArgumentError, "tee branch must have at least one stage" if br.stages.empty?
        end
        stages << Stage.new(:tee, nil, nil, branches.map(&:stages))
        self
      end

      private def add_stage(kind, lanes, block, worker_setup:, worker_teardown:, route:)
        raise ArgumentError, "no block given" unless block
        raise ArgumentError, "lanes: must be an Integer >= 1" unless Integer === lanes && lanes >= 1

        # Isolate the block here so that capturing outer variables fails
        # early, at DSL construction time.
        job = Ractor.shareable_proc(&block)
        setup = Ractor.shareable_proc(&worker_setup) if worker_setup
        teardown = Ractor.shareable_proc(&worker_teardown) if worker_teardown
        router = Ractor.shareable_proc(&route) if route
        raise ArgumentError, "worker_teardown: requires worker_setup:" if teardown && !setup
        stages << Stage.new(kind, lanes, job, nil, setup, teardown, router)
        self
      end
    end

    # A source-less pipeline fragment, used as a tee branch.
    class Branch
      include Stages
    end

    # A pipeline with a source. Terminal operations are defined here.
    class Source
      include Stages

      def initialize(source, batch: 1)
        raise ArgumentError, "source must respond to #each" unless source.respond_to?(:each)
        raise ArgumentError, "batch: must be an Integer >= 1" unless Integer === batch && batch >= 1
        @source = source
        @batch = batch
      end

      # -- terminal operations (executed in the caller Ractor) -----------

      def each(&block)
        raise ArgumentError, "no block given" unless block
        run { |msg| block.call(msg) }
        self
      end

      def reduce(initial, &block)
        raise ArgumentError, "no block given" unless block
        acc = initial
        run { |msg| acc = block.call(acc, msg) }
        acc
      end

      def to_a
        result = []
        run { |msg| result << msg }
        result
      end

      def count
        n = 0
        run { n += 1 }
        n
      end

      # Runs the pipeline for its side effects, discarding all output, and
      # returns self when the stream is fully processed -- like
      # Thread#join, but for a pipeline (conceptually `> /dev/null`).
      def join
        run { }
        self
      end

      # Terminates the pipeline as soon as enough elements are received.
      def first(n = nil)
        want = n || 1
        result = []
        if want > 0
          run do |msg|
            result << msg
            throw STOP, true if result.size >= want
          end
        end
        n ? result : result.first
      end

      private

      # A concrete stage placement in the wiring graph. downs holds the
      # fan-out destinations (Node or :out); producers the upstream Nodes
      # (empty = fed by the source feeder).
      Node = Struct.new(:kind, :lanes, :job, :downs, :producers, :ports,
                        :worker_setup, :worker_teardown, :route)

      # Builds Nodes for a stage list, from downstream to upstream.
      # Returns the head destinations (what the previous producer feeds).
      def plan(stage_list, downs, nodes)
        stage_list.reverse_each.inject(downs) do |dwn, st|
          if st.kind == :tee
            st.branches.flat_map { |br_stages| plan(br_stages, dwn, nodes) }
          else
            node = Node.new(st.kind, st.lanes, st.job, dwn, [], nil,
                            st.worker_setup, st.worker_teardown, st.route)
            nodes << node
            [node]
          end
        end
      end

      def run
        nodes = []
        heads = plan(stages, [:out], nodes)
        nodes.each do |node|
          node.downs.each { |dest| dest.producers << node if Node === dest }
        end
        n_out = nodes.sum { |node| node.downs.include?(:out) ? node.lanes : 0 }
        n_out = 1 if stages.empty? # fed directly by the feeder

        out_port = Ractor::Port.new
        feed_port = Ractor::Port.new
        ctrl = Ractor::Port.new
        workers = []
        feeder = nil
        primary_error = nil

        begin
          # Spawn and register each worker before waiting for the next one.
          # This keeps partial startup failures within our ownership boundary.
          nodes.each do |node|
            node.ports = []
            node.lanes.times do |i|
              worker = spawn_worker(ctrl, node, i)
              workers << worker
              response = ctrl.receive
              if response[0] == :worker_failed
                raise WorkerStartupError.new(response[1], response[2], response[3], response[4])
              end
              node.ports << response[1]
            end
          end
          # wire up
          group_for = ->(dest) do
          dest == :out ? [[out_port], false, nil, 1] : [dest.ports, dest.lanes > 1, dest.route, dest.lanes]
          end
          nodes.each do |node|
            groups = node.downs.map(&group_for)
            ups = if node.lanes > 1
                    node.producers.empty? ? [feed_port] : node.producers.flat_map(&:ports)
                  else
                    []
                  end
            npro = node.producers.empty? ? 1 : node.producers.sum(&:lanes)
            node.ports.each { |port| port << [:init, groups, ups, npro, @batch] }
          end
          head_groups = heads.map(&group_for)

          feeder = Thread.new { feed(feed_port, head_groups) }

          eos = 0
          catch(STOP) do
            loop do
              msg = out_port.receive
              case msg[0]
              when :data
                msg[1].each { |obj| yield obj }
              when :eos
                eos += 1
                break if eos == n_out
              when :failure
                raise msg[1]
              end
            end
          end
        rescue Exception => e # rubocop:disable Lint/RescueException
          primary_error = e
          raise
        ensure
          cleanup_errors = cleanup(feeder, out_port, feed_port, ctrl, workers, nodes.flat_map(&:ports))
          if cleanup_errors.any?
            cleanup_errors.reject! do |error|
              primary_error.is_a?(WorkerCleanupError) && error.is_a?(WorkerCleanupError) &&
                primary_error.worker_index == error.worker_index
            end if primary_error
            if primary_error
              cleanup_errors.each do |error|
                if primary_error.respond_to?(:add_secondary_error)
                  primary_error.add_secondary_error(error)
                else
                  (primary_error.instance_variable_get(:@secondary_errors) ||
                    primary_error.instance_variable_set(:@secondary_errors, [])).push(error)
                end
              end
            else
              raise cleanup_errors.first
            end
          end
        end
        nil
      end

      def spawn_worker(ctrl, node, index)
        Ractor.new(ctrl, node.job, node.kind, node.worker_setup, node.worker_teardown,
                   index, name: "pipeline/#{node.kind}[#{index}]") do |ctrl, job, kind, setup, teardown, worker_index|
          Ractor::Pipeline.worker_loop(ctrl, job, kind, setup, teardown, worker_index)
        end
      end

      # Feed the source, batching elements. Pull destinations receive a
      # batch only when they granted a token, so the feeder never runs far
      # ahead of a multi-lane head stage; push destinations are direct.
      def feed(feed_port, head_groups)
        tokens = Pipeline.token_pools(head_groups)
        port_group = {}
        head_groups.each_with_index do |(ports, pull, _route, _lanes), gi|
          ports.each { |port| port_group[port] = gi } if pull
        end

        fill = lambda do |gi, target = nil|
          until (port = tokens[gi].take(target))
            msg = feed_port.receive
            case msg[0]
            when :ready then tokens[port_group[msg[1]]].add(msg[1])
            when :cancel then throw :cancelled
            end
          end
          port
        end
        emit = lambda do |buf|
          head_groups.each_with_index do |(ports, pull, route, lanes), gi|
            if route
              batches = Hash.new { |hash, lane| hash[lane] = [] }
              buf.each { |obj| batches[Pipeline.lane_for(route, obj, lanes)] << obj }
              batches.each do |lane, batch|
                port = if lane.nil?
                         pull ? fill.call(gi) : ports.first
                       else
                         pull ? fill.call(gi, ports[lane]) : ports[lane]
                       end
                port << [:data, batch, pull ? feed_port : nil]
              end
            elsif pull
              fill.call(gi) << [:data, buf, feed_port]
            else
              ports.first << [:data, buf, nil]
            end
          end
        end

        catch(:cancelled) do
          begin
            buf = []
            @source.each do |obj|
              buf << obj
              if buf.size >= @batch
                emit.call(buf)
                buf = []
              end
            end
            emit.call(buf) unless buf.empty?
          rescue Ractor::ClosedError
            next # cancelled
          rescue Exception => e
            head_groups.first.first.first << [:failure, e] rescue nil
          end
          head_groups.each { |ports, *_details| ports.each { |port| port << [:eos] rescue nil } }
        end
      end

      # Ensure exceptions from setup, source iteration, or the terminal
      # callback cannot leave a feeder thread or worker Ractors behind.
      def cleanup(feeder, out_port, feed_port, ctrl, workers, all_ports)
        feeder&.kill
        feeder&.join
        feed_port.close
        all_ports.compact.each do |port|
          # A partially started worker may still be waiting for its initial
          # wiring message. Complete the handshake so it can observe cancel.
          port << [:init, [], [], 0, @batch] rescue nil
          port << [:cancel] rescue nil
        end
        out_port.close
        worker_errors = []
        workers.each do |worker|
          worker.join
        rescue Ractor::Error => e
          # Preserve the exception that caused cleanup; join still waits when
          # the worker terminated with an exception.
          worker_errors << e
        end
        exits = 0
        until exits == workers.size
          message = ctrl.receive
          next unless message[0] == :worker_exited

          exits += 1
          next unless message[2]

          worker_index, original_class, error_message, backtrace = message[1], *message[2]
          worker_errors << WorkerCleanupError.new(worker_index, original_class, error_message, backtrace)
        end
        ctrl.close
        worker_errors
      end
    end

    # Demand tokens of one pull group. Tokens are granted round-robin over
    # the consumers (not in token arrival order): each consumer sends its
    # CREDIT initial tokens in a burst, and handing them out in arrival
    # order would cluster consecutive batches on the same worker.
    class TokenPool
      def initialize
        @counts = Hash.new(0)
        @order = []
      end

      def add(port)
        @order << port unless @counts.key?(port)
        @counts[port] += 1
      end

      def take(target = nil)
        if target
          return unless @counts[target].positive?

          @counts[target] -= 1
          return target
        end

        @order.size.times do
          port = @order.shift
          @order.push(port)
          return port if @counts[port] > 0 && (@counts[port] -= 1 || true)
        end
        nil
      end
    end

    class WorkerStartupError < Error
      attr_reader :worker_index, :original_class, :original_message, :original_backtrace

      def initialize(worker_index, original_class, message, backtrace)
        @worker_index = worker_index
        @original_class = original_class
        @original_message = message
        @original_backtrace = backtrace
        super("worker #{worker_index} setup failed with #{original_class}: #{message}")
      end
    end

    class WorkerCleanupError < Error
      attr_reader :worker_index, :original_class, :original_message, :original_backtrace

      def initialize(worker_index, original_class, message, backtrace)
        @worker_index = worker_index
        @original_class = original_class
        @original_message = message
        @original_backtrace = backtrace
        super("worker #{worker_index} cleanup failed with #{original_class}: #{message}")
      end
    end

    class << self
      def token_pools(groups)
        groups.map { TokenPool.new }
      end

      def lane_for(route, object, lanes)
        lane = route.call(object)
        return if lane.nil?
        return lane if Integer === lane && lane >= 0 && lane < lanes

        raise ArgumentError, "route must return an Integer in 0...#{lanes}"
      end

      # The main loop of a stage worker. Stateless between streams except
      # for the demand bookkeeping of its (per-run) wiring.
      def worker_loop(ctrl, job, kind, setup = nil, teardown = nil, worker_index = nil)
        setup_complete = false
        cleanup_error = nil
        worker_state = setup.call(worker_index) if setup
        setup_complete = true if setup
        in_port = Ractor::Port.new
        ctrl << [:worker_ready, in_port]
        startup_complete = true

        # wait for [:init]; queue anything that arrives earlier
        early = []
        msg = in_port.receive
        until msg[0] == :init
          early << msg
          msg = in_port.receive
        end
        _, groups, ups, n_producers, batch_size = msg

        tokens = Pipeline.token_pools(groups) # demand tokens, per pull group
        pending = groups.map { [] }           # batches waiting for a token
        deferred = []
        port_group = {}
        groups.each_with_index do |(ports, pull, _route, _lanes), gi|
          ports.each { |port| port_group[port] = gi } if pull
        end
        eos = 0
        dispatch = lambda do |batch|
          groups.each_with_index do |(ports, pull, route, lanes), gi|
            if route
              routed_batches = Hash.new { |hash, lane| hash[lane] = [] }
              batch.each { |obj| routed_batches[Pipeline.lane_for(route, obj, lanes)] << obj }
              routed_batches.each do |lane, routed_batch|
                port = lane && ports[lane]
                while pull && !(port ? tokens[gi].take(port) : (port = tokens[gi].take))
                  message = in_port.receive
                  case message[0]
                  when :ready then tokens[port_group[message[1]]].add(message[1])
                  when :cancel then throw :cancelled
                  else deferred << message
                  end
                end
                port ||= ports.first if lane.nil?
                port << [:data, routed_batch, pull ? in_port : nil]
              end
            elsif !pull
              ports.first << [:data, batch, nil]
            elsif (port = tokens[gi].take)
              port << [:data, batch, in_port]
            else
              pending[gi] << batch
            end
          end
        end

        handle = lambda do |m|
          case m[0]
          when :data
            begin
              case kind
              when :pipe
                out = []
                m[1].each do |obj|
                out << invoke(job, obj, worker_state, setup)
                rescue SKIP
                end
                dispatch.call(out) unless out.empty?
              when :filter_pipe
                out = m[1].select do |obj|
                  begin
                  invoke(job, obj, worker_state, setup)
                  rescue SKIP
                    false
                  end
                end
                dispatch.call(out) unless out.empty?
              when :flat_pipe
                out = []
                m[1].each do |obj|
                invoke(job, obj, worker_state, setup).each { |o| out << o }
                rescue SKIP
                end
                out.each_slice(batch_size) { |slice| dispatch.call(slice) }
              end
            rescue Ractor::ClosedError
              raise
            rescue Exception => e
              # Preserve the exception class while exposing lane identity to
              # callers that need to settle work assigned to this worker.
              e.instance_variable_set(:@ractor_pipeline_worker_index, worker_index)
              groups.first.first.first << [:failure, e] rescue nil
            end
            (m[2] << [:ready, in_port] rescue nil) if m[2] # replenish credit
          when :ready
            gi = port_group[m[1]]
            if (batch = pending[gi].shift)
              m[1] << [:data, batch, in_port]
            else
              tokens[gi].add(m[1])
            end
          when :eos
            eos += 1
          when :failure
            groups.first.first.first << m rescue nil # pass through
          when :cancel
            throw :cancelled
          end
        end

        catch(:cancelled) do
          ups.each { |up| CREDIT.times { up << [:ready, in_port] rescue nil } }
          early.each { |m| handle.call(m) }
          until eos == n_producers
            handle.call(deferred.empty? ? in_port.receive : deferred.shift)
          end
          # all producers finished: drain buffered batches, then EOS
          until pending.all?(&:empty?)
            handle.call(deferred.empty? ? in_port.receive : deferred.shift)
          end
          cleanup_error = close_worker_state(teardown, worker_state, setup_complete, worker_index, groups)
          setup_complete = false
          groups.each { |ports, _| ports.each { |port| port << [:eos] rescue nil } } unless cleanup_error
        end
      rescue Ractor::ClosedError
        # a consumer is gone: the stream was cancelled (SIGPIPE-style)
      rescue Exception => e # rubocop:disable Lint/RescueException
        ctrl << [:worker_failed, worker_index, e.class.name || e.class.to_s, e.message, e.backtrace] unless startup_complete
        raise if startup_complete
      ensure
        begin
          if setup_complete
            cleanup_error = close_worker_state(teardown, worker_state, setup_complete, worker_index, groups)
          end
          ctrl << [:worker_exited, worker_index,
          cleanup_error && [cleanup_error.original_class, cleanup_error.original_message, cleanup_error.original_backtrace]]
        rescue Ractor::ClosedError
          nil
        end
      end

      def close_worker_state(teardown, worker_state, setup_complete, worker_index, groups)
        return unless teardown && setup_complete

        teardown.call(worker_state)
        nil
      rescue Exception => e # rubocop:disable Lint/RescueException
        failure = WorkerCleanupError.new(worker_index, e.class.name || e.class.to_s, e.message, e.backtrace)
        groups&.each do |ports, _pull|
          ports.each { |port| port << [:failure, failure] rescue nil }
        end
        failure
      end

      def invoke(job, object, worker_state, setup)
        setup ? job.call(object, worker_state) : job.call(object)
      end
    end

    # -- DSL entry points ------------------------------------------------

    def stream(source, batch: 1) = Source.new(source, batch:)

    # A stream of exactly one element: stream1(obj) == stream([obj]).
    # Use it to flow an object (even an each-able one) as a single element.
    def stream1(obj) = Source.new([obj])

    # Source-less fragments for tee branches.
    def pipe(lanes: 1, route: nil, &block) = Branch.new.pipe(lanes:, route:, &block)
    def filter_pipe(lanes: 1, route: nil, &block) = Branch.new.filter_pipe(lanes:, route:, &block)
    def flat_pipe(lanes: 1, route: nil, &block) = Branch.new.flat_pipe(lanes:, route:, &block)

    module_function :stream, :stream1, :pipe, :filter_pipe, :flat_pipe
  end
end
