require "json"
require "./ndjson"
require "queryflow-engine"

module QueryFlow
  module Connectors
    # Decodes Debezium-format JSON CDC events into off-GC `Arrow::RecordBatch`es
    # carrying a `ChangelogOp` sidecar (`ops : Arrow::Int8Array`).
    #
    # Supports both direct Debezium event objects:
    #   `{"op":"u", "before":{...}, "after":{...}, "ts_ms": 1700000000000}`
    # and Kafka Connect / Debezium schema+payload envelopes:
    #   `{"schema":{...}, "payload":{"op":"c", "before":null, "after":{...}}}`
    #
    # Operation mapping:
    # - `"c"` (create) / `"r"` (snapshot read) -> `after` with `ChangelogOp::Insert` (`+1`)
    # - `"u"` (update) -> `before` with `ChangelogOp::UpdateBefore` (`-2`) (when present),
    #   followed by `after` with `ChangelogOp::UpdateAfter` (`+2`)
    # - `"d"` (delete) -> `before` with `ChangelogOp::Delete` (`-1`)
    #
    # ```
    # schema = Arrow::Schema.new([
    #   Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
    #   Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: false),
    # ])
    # batch = QueryFlow::Connectors::DebeziumCdcDecoder.decode_event(
    #   %({"op":"c","after":{"id":1,"name":"alice"}}),
    #   schema,
    # )
    # batch.release
    # ```
    module DebeziumCdcDecoder
      extend self

      # Decodes a single Debezium CDC JSON string into a changelog `RecordBatch`.
      def decode_event(
        event_json : String,
        schema : Arrow::Schema,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::RecordBatch
        decode_events([event_json], schema, pool)
      end

      # Decodes an enumerable of Debezium CDC JSON strings into a single
      # changelog `RecordBatch` with `ops : Arrow::Int8Array`.
      def decode_events(
        events : Enumerable(String),
        schema : Arrow::Schema,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::RecordBatch
        parsed = [] of JSON::Any
        events.each do |raw|
          stripped = raw.strip
          next if stripped.empty?
          parsed << JSON.parse(stripped)
        end
        decode_any(parsed, schema, pool)
      end

      # Decodes pre-parsed Debezium `JSON::Any` events into a changelog `RecordBatch`.
      def decode_any(
        events : Enumerable(JSON::Any),
        schema : Arrow::Schema,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::RecordBatch
        rows = [] of JSON::Any
        ops = [] of Int8

        events.each do |event|
          extract_event_rows(event, rows, ops)
        end

        cols = NdjsonCodec.build_columns(rows, schema, pool)
        ops_arr : Arrow::Int8Array? = nil
        begin
          ops_arr = Arrow::Int8Array.from_values(ops, pool: pool)
          Arrow::RecordBatch.new(schema, cols, rows.size, nil, ops_arr)
        rescue ex
          cols.each(&.release)
          ops_arr.try(&.release)
          raise ex
        end
      end

      # Extracts row payload objects and their corresponding `ChangelogOp` values
      # from a single parsed Debezium CDC `event`, unwrapping optional Kafka
      # Connect `{"schema", "payload"}` envelopes.
      private def extract_event_rows(
        event : JSON::Any,
        rows : Array(JSON::Any),
        ops : Array(Int8),
      ) : Nil
        root = event.as_h?
        return unless root

        # Unwrap optional Debezium / Kafka Connect `{"schema": ..., "payload": {...}}` envelope
        payload_hash = if (p = root["payload"]?) && !root.has_key?("op")
                         p.as_h?
                       else
                         root
                       end
        return unless payload_hash

        op_any = payload_hash["op"]?
        op = op_any ? op_any.as_s? : nil
        return unless op

        case op
        when "c", "r"
          if (after = payload_hash["after"]?) && after.as_h?
            rows << after
            ops << ChangelogOp::Insert.value
          end
        when "u"
          if (before = payload_hash["before"]?) && before.as_h?
            rows << before
            ops << ChangelogOp::UpdateBefore.value
          end
          if (after = payload_hash["after"]?) && after.as_h?
            rows << after
            ops << ChangelogOp::UpdateAfter.value
          end
        when "d"
          if (before = payload_hash["before"]?) && before.as_h?
            rows << before
            ops << ChangelogOp::Delete.value
          end
        else
          # Ignore truncate ("t"), message ("m"), or unknown non-row events
        end
      end
    end

    # Debezium CDC `TableProvider` backed by either a live `Channel(String)`
    # (unbounded streaming) or an `Array(String)` of CDC JSON events (bounded replay).
    #
    # Emits changelog `RecordBatch`es carrying `ops : Int8Array` so SQL
    # `EMIT CHANGES` queries and `QueryFlow::MaterializedView` react directly to
    # external database inserts, updates, and deletes.
    #
    # ```
    # schema = Arrow::Schema.new([
    #   Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
    #   Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: false),
    # ])
    # events = [%({"op":"c","after":{"id":1,"name":"alice"}})]
    # table = QueryFlow::Connectors::CdcStreamTable.new(schema, events)
    # session = QueryFlow::Session.new
    # session.register_table("users_cdc", table)
    # ```
    class CdcStreamTable
      include TableProvider

      # Schema of the decoded row payloads.
      getter schema : Arrow::Schema
      # Live CDC JSON event channel when operating in unbounded streaming mode, or `nil`.
      getter channel : Channel(String)?
      # Pre-recorded CDC JSON events when operating in bounded replay mode, or `nil`.
      getter events : Array(String)?
      # Maximum number of CDC events decoded per emitted `RecordBatch`.
      getter batch_size : Int32

      # Creates an unbounded streaming `CdcStreamTable` consuming raw Debezium JSON
      # strings from `@channel`.
      def initialize(
        @schema : Arrow::Schema,
        @channel : Channel(String),
        @batch_size : Int32 = 1,
      )
        raise ArgumentError.new("batch_size must be >= 1") if @batch_size < 1
        @events = nil
      end

      # Creates a bounded replay `CdcStreamTable` decoding raw Debezium JSON
      # strings from `@events`.
      def initialize(
        @schema : Arrow::Schema,
        @events : Array(String),
        @batch_size : Int32 = 1024,
      )
        raise ArgumentError.new("batch_size must be >= 1") if @batch_size < 1
        @channel = nil
      end

      # Returns `Boundedness::Unbounded` for channel-backed sources or
      # `Boundedness::Bounded` for event-array replay sources.
      def boundedness : Boundedness
        @channel ? Boundedness::Unbounded : Boundedness::Bounded
      end

      # Builds a `CdcScanExec` physical scan plan applying optional column
      # `projection` and row `fetch` limits.
      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        CdcScanExec.new(@schema, @channel, @events, @batch_size, projection, fetch)
      end
    end

    # Physical scan operator for `CdcStreamTable`.
    class CdcScanExec < ExecutionPlan
      # Full unprojected schema of the underlying CDC source.
      getter full_schema : Arrow::Schema
      # Output schema after applying `projection` (if any).
      getter schema : Arrow::Schema
      # Live CDC JSON channel when scanning in streaming mode, or `nil`.
      getter channel : Channel(String)?
      # Buffered CDC JSON events when scanning in bounded replay mode, or `nil`.
      getter events : Array(String)?
      # Maximum number of CDC events decoded per emitted batch.
      getter batch_size : Int32
      # Optional zero-based column indices projected from `full_schema`.
      getter projection : Array(Int32)?
      # Optional maximum number of changelog rows to emit before stopping.
      getter fetch : Int64?

      # Creates a `CdcScanExec` plan over either a live `@channel` or bounded `@events`.
      def initialize(
        @full_schema : Arrow::Schema,
        @channel : Channel(String)?,
        @events : Array(String)?,
        @batch_size : Int32 = 1,
        @projection : Array(Int32)? = nil,
        @fetch : Int64? = nil,
      )
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
      end

      # Returns `Boundedness::Unbounded` when reading an unlimited channel,
      # otherwise `Boundedness::Bounded`.
      def boundedness : Boundedness
        if @channel && @fetch.nil?
          Boundedness::Unbounded
        else
          Boundedness::Bounded
        end
      end

      # Returns an empty array because `CdcScanExec` is a leaf scan operator.
      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Executes partition `0` and returns a `RecordBatchStream` of decoded
      # changelog batches. Raises `ArgumentError` for non-zero partitions.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        raise ArgumentError.new("CdcScanExec only has 1 partition, got #{partition}") unless partition == 0
        if ch = @channel
          ChannelCdcStream.new(@schema, ch, @batch_size, @fetch, context.memory_pool, ScopedCancellationToken.new(context.cancellation))
        else
          ReplayCdcStream.new(@schema, @events || [] of String, @batch_size, @fetch, context.memory_pool, context.cancellation)
        end
      end

      # Writes a human-readable EXPLAIN representation of this operator to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        mode = @channel ? "channel" : "replay"
        parts = ["CdcScanExec: mode=#{mode}"]
        if proj = @projection
          parts << "projection=[#{proj.map { |i| @full_schema[i].name }.join(", ")}]"
        end
        if f = @fetch
          parts << "fetch=#{f}"
        end
        write_line(io, indent, parts.join(' '))
      end

      # Unbounded `RecordBatchStream` that drains Debezium JSON strings from a
      # live `Channel(String)` and decodes them into changelog batches.
      private class ChannelCdcStream < RecordBatchStream
        # Output Arrow schema for decoded changelog batches.
        getter schema : Arrow::Schema

        @channel : Channel(String)
        @batch_size : Int32
        @fetch : Int64?
        @pool : Arrow::MemoryPool
        @cancellation : CancellationToken
        @emitted = 0_i64
        @closed = Atomic(Bool).new(false)

        # Creates a streaming channel CDC reader with the given batch size,
        # optional row fetch limit, memory pool, and cancellation token.
        def initialize(@schema, @channel, @batch_size, @fetch, @pool, @cancellation)
        end

        # Blocks until at least one CDC event arrives, coalesces up to
        # `@batch_size` immediately available events, and returns the decoded
        # changelog `RecordBatch` or `EndOfStream`.
        def next_message : StreamMessage
          loop do
            return EndOfStream.new if @closed.get || @cancellation.cancelled?
            if (f = @fetch) && @emitted >= f
              close
              return EndOfStream.new
            end

            first = @channel.receive?
            if first.nil?
              @closed.set(true)
              return EndOfStream.new
            end

            chunk = [first]
            while chunk.size < @batch_size
              select
              when extra = @channel.receive?
                break if extra.nil?
                chunk << extra
              else
                break
              end
            end

            batch = DebeziumCdcDecoder.decode_events(chunk, @schema, @pool)
            if batch.empty?
              batch.release
              next
            end

            if f = @fetch
              remaining = (f - @emitted).to_i32
              if batch.row_count > remaining
                sliced = batch.slice(0, remaining)
                batch.release
                batch = sliced
              end
            end

            @emitted += batch.row_count
            return batch
          end
        end

        # Marks the stream closed, cancels its token, and closes the source channel.
        def close : Nil
          return if @closed.swap(true)
          @cancellation.cancel
          @channel.close
        end
      end

      # Bounded `RecordBatchStream` that replays an in-memory `Array(String)` of
      # Debezium CDC JSON events and emits `Watermark::MAX` before closing.
      private class ReplayCdcStream < RecordBatchStream
        # Output Arrow schema for decoded changelog batches.
        getter schema : Arrow::Schema

        @events : Array(String)
        @batch_size : Int32
        @fetch : Int64?
        @pool : Arrow::MemoryPool
        @cancellation : CancellationToken
        @index = 0
        @emitted = 0_i64
        @watermark_sent = false
        @closed = false

        # Creates a bounded replay CDC stream over `@events`.
        def initialize(@schema, @events, @batch_size, @fetch, @pool, @cancellation)
        end

        # Decodes the next chunk of up to `@batch_size` events, emitting
        # `Watermark::MAX` once all events are exhausted and `EndOfStream` thereafter.
        def next_message : StreamMessage
          return EndOfStream.new if @closed || @cancellation.cancelled?

          while @index < @events.size
            break if (f = @fetch) && @emitted >= f

            stop = Math.min(@index + @batch_size, @events.size)
            slice = @events[@index...stop]
            @index = stop

            batch = DebeziumCdcDecoder.decode_events(slice, @schema, @pool)
            if batch.empty?
              batch.release
              next
            end

            if f = @fetch
              remaining = (f - @emitted).to_i32
              if batch.row_count > remaining
                sliced = batch.slice(0, remaining)
                batch.release
                batch = sliced
              end
            end

            @emitted += batch.row_count
            return batch
          end

          unless @watermark_sent
            @watermark_sent = true
            return Watermark::MAX
          end

          @closed = true
          EndOfStream.new
        end

        # Marks the replay stream closed so subsequent polls return `EndOfStream`.
        def close : Nil
          @closed = true
        end
      end
    end
  end
end
