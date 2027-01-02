require "queryflow-engine"
require "./compression"
require "./csv_fast"
require "./ndjson"

module QueryFlow
  module Connectors
    # File format scanned by `ListingTable`.
    #
    # ```
    # QueryFlow::Connectors::ListingFormat::Auto.resolve("part-0.ndjson.gz") # => ListingFormat::Ndjson
    # QueryFlow::Connectors::ListingFormat::Auto.resolve("part-0.csv.zst")   # => ListingFormat::Csv
    # ```
    enum ListingFormat : UInt8
      # Auto-detect format from file extension (stripping optional `.gz`/`.zst` compression suffixes).
      Auto = 0
      # Comma/delimiter-separated values format.
      Csv = 1
      # Newline-delimited JSON, JSONL, or JSON-array format.
      Ndjson = 2

      # Resolves `ListingFormat::Auto` into `ListingFormat::Ndjson` or `ListingFormat::Csv`
      # based on `path`'s extension (ignoring trailing `.gz`, `.gzip`, `.zst`, `.zstd`).
      def resolve(path : String) : ListingFormat
        return self unless auto?
        lower = path.downcase
        # Strip optional compression suffix before checking format extension
        if lower.ends_with?(".gz")
          lower = lower[0...-3]
        elsif lower.ends_with?(".gzip")
          lower = lower[0...-5]
        elsif lower.ends_with?(".zst")
          lower = lower[0...-4]
        elsif lower.ends_with?(".zstd")
          lower = lower[0...-5]
        end

        if lower.ends_with?(".ndjson") || lower.ends_with?(".jsonl") || lower.ends_with?(".json")
          Ndjson
        else
          Csv
        end
      end
    end

    # Discovered object entry inside a `ListingTable`, carrying extracted Hive partition values.
    struct PartitionedFile
      # Object path relative to the `IOStore::ObjectStore`.
      getter path : String
      # Extracted Hive `key => value` partition column pairs for this file.
      getter partition_values : Hash(String, String)

      # Creates a `PartitionedFile` entry for `@path` with optional `@partition_values`.
      def initialize(@path : String, @partition_values : Hash(String, String) = {} of String => String)
      end
    end

    # Glob & Hive partition helper utilities for `ListingTable`.
    #
    # ```
    # prefix, regex = QueryFlow::Connectors::ListingDiscovery.split_prefix_and_glob("logs/region=*/*.ndjson")
    # parts = QueryFlow::Connectors::ListingDiscovery.extract_hive_partitions("logs/region=us/part-0.ndjson", prefix)
    # # => [{"region", "us"}]
    # ```
    module ListingDiscovery
      extend self

      # Splits a path/glob pattern into `{list_prefix, glob_regex?}`.
      # Examples:
      # - `"data/events/"` -> `{"data/events/", nil}`
      # - `"data/events/**/*.csv.gz"` -> `{"data/events/", Regex}`
      # - `"logs/region=*/part-*.ndjson"` -> `{"logs/", Regex}`
      def split_prefix_and_glob(pattern : String) : {String, Regex?}
        wildcard_idx = pattern.index(/[*?\[]/)
        unless wildcard_idx
          return {pattern, nil}
        end

        # List prefix is everything up to the last `/` before the first wildcard
        prefix_part = pattern[0...wildcard_idx]
        slash = prefix_part.rindex('/')
        list_prefix = slash ? prefix_part[0..slash] : ""
        {list_prefix, glob_to_regex(pattern)}
      end

      # Compiles a path glob pattern supporting `*`, `**`, and `?` wildcards into an anchored `Regex`.
      def glob_to_regex(glob : String) : Regex
        sb = String::Builder.new
        sb << "\\A"
        i = 0
        len = glob.size
        while i < len
          ch = glob[i]
          case ch
          when '*'
            if i + 1 < len && glob[i + 1] == '*'
              if i + 2 < len && glob[i + 2] == '/'
                sb << "(?:.*/)?"
                i += 3
              else
                sb << ".*"
                i += 2
              end
            else
              sb << "[^/]*"
              i += 1
            end
          when '?'
            sb << "[^/]"
            i += 1
          when '.', '+', '(', ')', '|', '^', '$', '{', '}', '\\'
            sb << '\\' << ch
            i += 1
          else
            sb << ch
            i += 1
          end
        end
        sb << "\\z"
        Regex.new(sb.to_s)
      end

      # Extracts Hive `key=value/` partition pairs from directory segments of `path`
      # (skipping the trailing filename itself).
      def extract_hive_partitions(path : String, base_prefix : String = "") : Array({String, String})
        rel = if !base_prefix.empty? && path.starts_with?(base_prefix)
                path[base_prefix.size..]
              else
                path
              end
        segments = rel.split('/')
        return [] of {String, String} if segments.size <= 1

        # All directory segments except the filename
        out = [] of {String, String}
        (0...(segments.size - 1)).each do |i|
          seg = segments[i]
          eq = seg.index('=')
          next unless eq && eq > 0 && eq < seg.size - 1
          k = seg[0...eq]
          v = seg[(eq + 1)..]
          out << {k, v}
        end
        out
      end

      # Discovers matching files from `store` sorted deterministically by path.
      def discover(
        store : IOStore::ObjectStore,
        pattern : String,
        hive_partitioning : Bool = true,
      ) : {Array(PartitionedFile), Array(String)}
        list_prefix, glob_re = split_prefix_and_glob(pattern)
        raw_paths = store.list(list_prefix)

        matched = [] of PartitionedFile
        part_col_order = [] of String
        part_col_seen = Set(String).new

        raw_paths.sort.each do |p|
          next if p.ends_with?('/')
          if re = glob_re
            next unless re.matches?(p)
          end

          pvals = {} of String => String
          if hive_partitioning
            extract_hive_partitions(p, list_prefix).each do |k, v|
              pvals[k] = v
              unless part_col_seen.includes?(k)
                part_col_seen << k
                part_col_order << k
              end
            end
          end
          matched << PartitionedFile.new(p, pvals)
        end

        {matched, part_col_order}
      end
    end

    # Multi-file `TableProvider` (equivalent to DataFusion's `ListingTable`) supporting:
    # - Directory / prefix / glob (`*`, `**`, `?`) file discovery over any `IOStore::ObjectStore`
    # - Hive `key=value/` partition column discovery, constant-column materialization, and partition pruning
    # - Transparent Gzip/Zstd decompression
    # - CSV (`IOFormat::CsvOptions`) and NDJSON (`multiline`, `on_error`, `max_errors`) formats
    # - Multi-partition parallel scanning via `with_target_partitions`
    #
    # ```
    # store = QueryFlow::IOStore::InMemoryObjectStore.new
    # store.put("logs/region=us/part-0.ndjson", %({"status":200}\n).to_slice)
    # store.put("logs/region=eu/part-0.ndjson", %({"status":500}\n).to_slice)
    #
    # session = QueryFlow::Session.new
    # session.register_object_store("mem", store)
    # session.register_listing("logs", "mem://logs/", hive_partitioning: true)
    # batches = session.collect(session.sql("SELECT status, region FROM logs WHERE region = 'us'"))
    # batches.each(&.release)
    # ```
    class ListingTable
      include TableProvider

      # Backing object store from which files are discovered and read.
      getter store : IOStore::ObjectStore
      # Directory prefix or glob pattern used to discover files.
      getter pattern : String
      # Configured file format (`Auto`, `Csv`, or `Ndjson`).
      getter format : ListingFormat
      # Deterministically sorted list of discovered `PartitionedFile` entries.
      getter files : Array(PartitionedFile)
      # Schema of data columns read from each underlying file (excluding partition columns).
      getter file_schema : Arrow::Schema
      # Partition columns `{name, data_type}` appended to `file_schema`.
      getter partition_columns : Array({String, Arrow::DataType})
      # Combined table schema (`file_schema` followed by `partition_columns`).
      getter schema : Arrow::Schema
      # CSV parsing options used when scanning CSV files.
      getter csv_options : IOFormat::CsvOptions
      # Target number of rows per emitted `Arrow::RecordBatch`.
      getter batch_size : Int32
      # Compression codec override (`Auto`, `None`, `Gzip`, or `Zstd`).
      getter compression : FileCompression
      # Whether NDJSON files may contain pretty-printed multiline JSON objects.
      getter? multiline : Bool
      # Error policy for malformed NDJSON records (`:fail` or `:skip`).
      getter on_error : Symbol
      # Optional maximum malformed NDJSON records tolerated when `on_error` is `:skip`.
      getter max_errors : Int64?

      # Discovers files matching `@pattern` in `@store`, extracts Hive partition columns
      # (unless `hive_partitioning: false`), and infers or validates the table schema.
      def initialize(
        @store : IOStore::ObjectStore,
        @pattern : String,
        @format : ListingFormat = ListingFormat::Auto,
        schema : Arrow::Schema? = nil,
        partition_columns : Array({String, Arrow::DataType})? = nil,
        hive_partitioning : Bool = true,
        @csv_options : IOFormat::CsvOptions = IOFormat::CsvOptions.new,
        @batch_size : Int32 = 8_192,
        @compression : FileCompression = FileCompression::Auto,
        @multiline : Bool = false,
        @on_error : Symbol = :fail,
        @max_errors : Int64? = nil,
      )
        discovered, discovered_part_names = ListingDiscovery.discover(@store, @pattern, hive_partitioning: hive_partitioning)
        @files = discovered

        @partition_columns = if pc = partition_columns
                               pc.dup
                             else
                               discovered_part_names.map { |name| {name, Arrow::DataType.utf8_view} }
                             end

        @file_schema = if s = schema
                         # If caller provided a schema that already includes partition columns, strip them for file_schema
                         part_names = @partition_columns.map(&.[0]).to_set
                         data_fields = s.fields.reject { |f| part_names.includes?(f.name) }
                         Arrow::Schema.new(data_fields)
                       elsif first = @files.first?
                         eff_fmt = @format.resolve(first.path)
                         case eff_fmt
                         when .ndjson?
                           NdjsonCodec.infer_schema(@store, first.path, compression: @compression, multiline: @multiline)
                         else
                           eff_csv_opts = effective_csv_options
                           IOFormat::CsvLineParser.infer_schema(@store, first.path, eff_csv_opts)
                         end
                       else
                         Arrow::Schema.new([] of Arrow::Field)
                       end

        all_fields = @file_schema.fields.dup
        @partition_columns.each do |pname, pdt|
          all_fields << Arrow::Field.new(pname, pdt, nullable: true)
        end
        @schema = Arrow::Schema.new(all_fields)
      end

      # Returns `Boundedness::Bounded` because a listing table scans a finite set of files.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Marks pure Hive partition predicates as `FilterPushdown::Inexact` (used for
      # file-level pruning while preserving residual filtering) and all other
      # predicates as `FilterPushdown::Unsupported`.
      def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
        part_set = @partition_columns.map(&.[0]).to_set
        filters.map do |f|
          if pure_partition_filter?(f, part_set)
            FilterPushdown::Inexact
          else
            FilterPushdown::Unsupported
          end
        end
      end

      # Prunes `files` against partition predicates in `filters` and returns a
      # `ListingScanExec` physical plan applying `projection` and `fetch`.
      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        active_files = prune_files(@files, filters)
        ListingScanExec.new(
          @store,
          active_files,
          @files.size,
          @format,
          @file_schema,
          @partition_columns,
          @schema,
          effective_csv_options,
          @batch_size,
          @compression,
          @multiline,
          @on_error,
          @max_errors,
          projection,
          fetch,
        )
      end

      # Resolves the effective `IOFormat::CsvOptions`, propagating the table-level
      # `@compression` override when the CSV options specify `FileCompression::Auto`.
      private def effective_csv_options : IOFormat::CsvOptions
        if @csv_options.compression.auto? && !@compression.auto?
          IOFormat::CsvOptions.new(
            has_header: @csv_options.has_header?,
            delimiter: @csv_options.delimiter,
            batch_size: @csv_options.batch_size,
            infer_rows: @csv_options.infer_rows,
            quote_char: @csv_options.quote_char,
            escape_char: @csv_options.escape_char,
            comment_char: @csv_options.comment_char,
            null_values: @csv_options.null_values,
            skip_rows: @csv_options.skip_rows,
            malformed_mode: @csv_options.malformed_mode,
            compression: @compression,
          )
        else
          @csv_options
        end
      end

      # Returns `true` if `expr` references only Hive partition columns in
      # `part_set` via supported comparisons, `IN` lists, or boolean `AND`/`OR`.
      private def pure_partition_filter?(expr : LogicalExpr, part_set : Set(String)) : Bool
        return false if part_set.empty?
        case expr
        when BinaryExpr
          if expr.op.and? || expr.op.or?
            return pure_partition_filter?(expr.left, part_set) && pure_partition_filter?(expr.right, part_set)
          end
          return false unless expr.op.comparison?
          if expr.left.is_a?(ColumnExpr) && expr.right.is_a?(LiteralExpr)
            part_set.includes?(expr.left.as(ColumnExpr).name)
          elsif expr.left.is_a?(LiteralExpr) && expr.right.is_a?(ColumnExpr)
            part_set.includes?(expr.right.as(ColumnExpr).name)
          else
            false
          end
        when InListExpr
          expr.expr.is_a?(ColumnExpr) &&
            part_set.includes?(expr.expr.as(ColumnExpr).name) &&
            expr.list.all?(&.is_a?(LiteralExpr))
        else
          false
        end
      end

      # Filters `files` down to only those whose extracted Hive partition values
      # satisfy all partition predicates in `filters`.
      private def prune_files(files : Array(PartitionedFile), filters : Array(LogicalExpr)) : Array(PartitionedFile)
        return files if filters.empty? || @partition_columns.empty?
        part_types = {} of String => Arrow::DataType
        @partition_columns.each { |n, dt| part_types[n] = dt }

        files.select do |pf|
          filters.all? { |f| eval_partition_filter?(pf, f, part_types) }
        end
      end

      # Evaluates a single logical filter expression against `pf`'s Hive partition
      # values, returning `true` conservatively when a predicate cannot be pruned.
      private def eval_partition_filter?(
        pf : PartitionedFile,
        expr : LogicalExpr,
        part_types : Hash(String, Arrow::DataType),
      ) : Bool
        case expr
        when BinaryExpr
          if expr.op.and?
            return eval_partition_filter?(pf, expr.left, part_types) && eval_partition_filter?(pf, expr.right, part_types)
          elsif expr.op.or?
            return eval_partition_filter?(pf, expr.left, part_types) || eval_partition_filter?(pf, expr.right, part_types)
          end
          return true unless expr.op.comparison?

          col_name : String? = nil
          lit : ScalarValue? = nil
          op = expr.op
          if expr.left.is_a?(ColumnExpr) && expr.right.is_a?(LiteralExpr)
            col_name = expr.left.as(ColumnExpr).name
            lit = expr.right.as(LiteralExpr).value
          elsif expr.left.is_a?(LiteralExpr) && expr.right.is_a?(ColumnExpr)
            col_name = expr.right.as(ColumnExpr).name
            lit = expr.left.as(LiteralExpr).value
            op = flip_cmp(op)
          else
            return true
          end

          dt = part_types[col_name]? || return true
          raw_val = pf.partition_values[col_name]?
          return false if raw_val.nil? || lit.null?
          cmp = compare_partition_val(raw_val, dt, lit)
          return true if cmp.nil?

          case op
          when .eq?  then cmp == 0
          when .neq? then cmp != 0
          when .lt?  then cmp < 0
          when .lte? then cmp <= 0
          when .gt?  then cmp > 0
          when .gte? then cmp >= 0
          else            true
          end
        when InListExpr
          col = expr.expr.as?(ColumnExpr) || return true
          dt = part_types[col.name]? || return true
          raw_val = pf.partition_values[col.name]?
          return false if raw_val.nil?
          matched = expr.list.any? do |item|
            lit_e = item.as?(LiteralExpr)
            next false unless lit_e
            lv = lit_e.value
            next false if lv.null?
            compare_partition_val(raw_val, dt, lv) == 0
          end
          expr.negated? ? !matched : matched
        else
          true
        end
      end

      # Reverses a comparison operator when swapping literal and column operands.
      private def flip_cmp(op : BinaryOp) : BinaryOp
        case op
        when .lt?  then BinaryOp::Gt
        when .lte? then BinaryOp::Gte
        when .gt?  then BinaryOp::Lt
        when .gte? then BinaryOp::Lte
        else            op
        end
      end

      # Compares a raw Hive partition string value `raw` parsed as `dt` against
      # literal `lit`, returning `-1`, `0`, `1`, or `nil` if incomparable.
      private def compare_partition_val(raw : String, dt : Arrow::DataType, lit : ScalarValue) : Int32?
        case dt.kind
        when .int8?, .int16?, .int32?, .int64?
          pv = raw.to_i64? || return nil
          lv = lit.cast_to(Arrow::DataType.int64).value.as(Int64)
          pv <=> lv
        when .date32?
          pv = FastParse.parse_date32_str(raw)
          lv = if s = lit.value.as?(String)
                 FastParse.parse_date32_str(s)
               else
                 lit.cast_to(Arrow::DataType.int64).value.as(Int64).to_i32
               end
          pv <=> lv
        when .float32?, .float64?
          pv = raw.to_f64? || return nil
          lv = lit.cast_to(Arrow::DataType.float64).value.as(Float64)
          pv <=> lv
        when .boolean?
          low = raw.downcase
          pv = low == "true" ? 1 : (low == "false" ? 0 : return nil)
          lv = lit.value.as?(Bool)
          return nil if lv.nil?
          pv <=> (lv ? 1 : 0)
        else
          lv = lit.value.as?(String) || return nil
          raw <=> lv
        end
      rescue CastError
        nil
      end
    end

    # Multi-partition parallel physical scan operator for `ListingTable`.
    class ListingScanExec < ExecutionPlan
      # Backing object store used to open file streams.
      getter store : IOStore::ObjectStore
      # Active files remaining after partition pruning.
      getter files : Array(PartitionedFile)
      # Total number of files discovered prior to partition pruning.
      getter total_files : Int32
      # Configured file format (`Auto`, `Csv`, or `Ndjson`).
      getter format : ListingFormat
      # Data-only schema of each underlying file.
      getter file_schema : Arrow::Schema
      # Hive partition columns `{name, data_type}` materialized per file.
      getter partition_columns : Array({String, Arrow::DataType})
      # Full unprojected schema (`file_schema` + `partition_columns`).
      getter full_schema : Arrow::Schema
      # Output schema after applying `projection` (if any).
      getter schema : Arrow::Schema
      # Optional zero-based column indices projected from `full_schema`.
      getter projection : Array(Int32)?
      # Optional maximum number of rows to scan across files.
      getter fetch : Int64?
      # Number of parallel execution partitions used to shard `files`.
      getter partitions : Int32

      @csv_options : IOFormat::CsvOptions
      @batch_size : Int32
      @compression : FileCompression
      @multiline : Bool
      @on_error : Symbol
      @max_errors : Int64?

      # Creates a `ListingScanExec` plan over pruned `@files` with optional projection,
      # row `fetch` limit, and parallel `@partitions` count.
      def initialize(
        @store : IOStore::ObjectStore,
        @files : Array(PartitionedFile),
        @total_files : Int32,
        @format : ListingFormat,
        @file_schema : Arrow::Schema,
        @partition_columns : Array({String, Arrow::DataType}),
        @full_schema : Arrow::Schema,
        @csv_options : IOFormat::CsvOptions,
        @batch_size : Int32,
        @compression : FileCompression,
        @multiline : Bool,
        @on_error : Symbol,
        @max_errors : Int64?,
        @projection : Array(Int32)? = nil,
        @fetch : Int64? = nil,
        @partitions : Int32 = 1,
      )
        raise ArgumentError.new("ListingScanExec partitions must be >= 1") if @partitions < 1
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
      end

      # Returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns `Partitioning::Unknown` with `partitions` output partitions.
      def output_partitioning : Partitioning
        Partitioning::Unknown.new(@partitions)
      end

      # Scales this scan to up to `target_partitions` parallel file shards when
      # scanning multiple files without a global row `fetch` limit.
      def with_target_partitions(target_partitions : Int32) : ExecutionPlan
        if @partitions == 1 && @fetch.nil? && @files.size > 1 && target_partitions > 1
          eff = Math.min(target_partitions, @files.size)
          ListingScanExec.new(
            @store,
            @files,
            @total_files,
            @format,
            @file_schema,
            @partition_columns,
            @full_schema,
            @csv_options,
            @batch_size,
            @compression,
            @multiline,
            @on_error,
            @max_errors,
            @projection,
            @fetch,
            partitions: eff,
          )
        else
          self
        end
      end

      # Returns an empty array because `ListingScanExec` is a leaf scan operator.
      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Executes the file shard assigned to `partition` and returns a `ListingBatchStream`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        if partition < 0 || partition >= @partitions
          raise ArgumentError.new("ListingScanExec partition #{partition} out of range 0...#{@partitions}")
        end

        shard_files = if @partitions == 1
                        @files
                      else
                        total = @files.size
                        base = total // @partitions
                        rem = total % @partitions
                        start = partition * base + Math.min(partition, rem)
                        len = base + (partition < rem ? 1 : 0)
                        len > 0 ? @files[start, len] : [] of PartitionedFile
                      end

        ListingBatchStream.new(
          @store,
          shard_files,
          @format,
          @file_schema,
          @partition_columns,
          @full_schema,
          @schema,
          @csv_options,
          @batch_size,
          @compression,
          @multiline,
          @on_error,
          @max_errors,
          @projection,
          @fetch,
          context.memory_pool,
          context.cancellation,
        )
      end

      # Writes a human-readable EXPLAIN summary (pruned/total files, partitions,
      # projection, and fetch limit) to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["ListingScanExec: files=#{@files.size}/#{@total_files}"]
        parts << "partitions=#{@partitions}" if @partitions > 1
        if proj = @projection
          parts << "projection=[#{proj.map { |i| @full_schema[i].name }.join(", ")}]"
        end
        if f = @fetch
          parts << "fetch=#{f}"
        end
        write_line(io, indent, parts.join(' '))
      end
    end

    # Pull-based multi-file stream iterating over `PartitionedFile`s, scanning each file
    # via `FastCsvBatchStream` or `FastNdjsonBatchStream`, and appending Hive partition
    # columns as zero-copy `ConstantArray`s.
    class ListingBatchStream < RecordBatchStream
      # Output Arrow schema of emitted batches (projected data + partition columns).
      getter schema : Arrow::Schema

      @store : IOStore::ObjectStore
      @files : Array(PartitionedFile)
      @format : ListingFormat
      @file_schema : Arrow::Schema
      @partition_columns : Array({String, Arrow::DataType})
      @full_schema : Arrow::Schema
      @csv_options : IOFormat::CsvOptions
      @batch_size : Int32
      @compression : FileCompression
      @multiline : Bool
      @on_error : Symbol
      @max_errors : Int64?
      @fetch : Int64?
      @pool : Arrow::MemoryPool
      @cancel : CancellationToken

      # Projection split: indices into `@file_schema` + output mapping
      @out_indices : Array(Int32)
      @file_proj_indices : Array(Int32)
      @file_proj_schema : Arrow::Schema
      @file_idx : Int32 = 0
      @cur_stream : RecordBatchStream? = nil
      @cur_file : PartitionedFile? = nil
      @emitted : Int64 = 0_i64
      @wm_sent : Bool = false
      @closed : Bool = false

      # Initializes a pull-based stream over `@files`, splitting `projection` into
      # underlying file columns and synthesized Hive partition `ConstantArray` columns.
      def initialize(
        @store,
        @files,
        @format,
        @file_schema,
        @partition_columns,
        @full_schema,
        @schema,
        @csv_options,
        @batch_size,
        @compression,
        @multiline,
        @on_error,
        @max_errors,
        projection : Array(Int32)?,
        @fetch,
        @pool,
        @cancel,
      )
        @out_indices = projection || (0...@full_schema.size).to_a
        n_file_cols = @file_schema.size
        @file_proj_indices = [] of Int32
        @out_indices.each do |idx|
          @file_proj_indices << idx if idx < n_file_cols
        end
        # Even if only partition columns are projected, scan at least 1 file column (or 0 if file_schema empty) to count rows
        if @file_proj_indices.empty? && n_file_cols > 0
          @file_proj_indices << 0
        end
        @file_proj_schema = @file_schema.project(@file_proj_indices)
      end

      # Pulls the next `Arrow::RecordBatch` across the shard's files, attaching
      # Hive partition columns as `ConstantArray`s and emitting `Watermark::MAX`
      # followed by `EndOfStream` when finished.
      def next_message : StreamMessage
        return EndOfStream.new if @closed
        if @cancel.cancelled?
          close
          return EndOfStream.new
        end
        if (f = @fetch) && @emitted >= f
          return finish_stream
        end

        loop do
          if stream = @cur_stream
            msg = stream.next_message
            case msg
            when Arrow::RecordBatch
              out_batch = attach_partition_columns(msg, @cur_file.not_nil!)
              @emitted += out_batch.row_count.to_i64
              return out_batch
            when StreamError
              close
              return msg
            when Watermark
              next
            when EndOfStream
              stream.close
              @cur_stream = nil
              @cur_file = nil
            end
          end

          if @file_idx >= @files.size || ((f = @fetch) && @emitted >= f)
            return finish_stream
          end

          pf = @files[@file_idx]
          @file_idx += 1
          @cur_file = pf
          rem_fetch = @fetch.try { |f| Math.max(0_i64, f - @emitted) }
          @cur_stream = open_file_stream(pf, rem_fetch)
        end
      end

      # Closes the stream and any currently open per-file reader.
      def close : Nil
        return if @closed
        @closed = true
        if s = @cur_stream
          @cur_stream = nil
          s.close
        end
      end

      # Closes the active file stream and emits `Watermark::MAX` once before
      # transitioning to `EndOfStream`.
      private def finish_stream : StreamMessage
        if s = @cur_stream
          @cur_stream = nil
          s.close
        end
        unless @wm_sent
          @wm_sent = true
          return Watermark::MAX
        end
        @closed = true
        EndOfStream.new
      end

      # Opens the appropriate format-specific batch stream (`FastNdjsonBatchStream`
      # or `FastCsvBatchStream`) for `pf` with remaining row budget `rem_fetch`.
      private def open_file_stream(pf : PartitionedFile, rem_fetch : Int64?) : RecordBatchStream
        eff_fmt = @format.resolve(pf.path)
        case eff_fmt
        when .ndjson?
          FastNdjsonBatchStream.new(
            @store,
            pf.path,
            @file_proj_schema,
            @batch_size,
            rem_fetch,
            @pool,
            @cancel,
            compression: @compression,
            multiline: @multiline,
            on_error: @on_error,
            max_errors: @max_errors,
          )
        else
          IOFormat::FastCsvBatchStream.new(
            @store,
            pf.path,
            @file_schema,
            @file_proj_schema,
            @csv_options,
            @file_proj_indices,
            rem_fetch,
            @pool,
            @cancel,
          )
        end
      end

      # Combines projected data columns from `file_batch` with synthesized
      # `ConstantArray` Hive partition columns for `pf`, releasing `file_batch`.
      private def attach_partition_columns(file_batch : Arrow::RecordBatch, pf : PartitionedFile) : Arrow::RecordBatch
        rc = file_batch.row_count
        n_file_cols = @file_schema.size
        # Map file_col_idx -> position inside `file_batch`
        file_col_pos = {} of Int32 => Int32
        @file_proj_indices.each_with_index { |fci, pos| file_col_pos[fci] = pos }

        cols = Array(Arrow::ColumnArray).new(@out_indices.size)
        begin
          @out_indices.each do |full_idx|
            if full_idx < n_file_cols
              cols << file_batch[file_col_pos[full_idx]].retain
            else
              p_idx = full_idx - n_file_cols
              pname, pdt = @partition_columns[p_idx]
              cols << build_partition_const_col(pf.partition_values[pname]?, pdt, rc)
            end
          end
          Arrow::RecordBatch.new(@schema, cols, rc, nil)
        rescue ex
          cols.each(&.release)
          raise ex
        ensure
          file_batch.release
        end
      end

      # Materializes a length-`len` `Arrow::ConstantArray` for a Hive partition
      # column value `raw` typed as `dt`.
      private def build_partition_const_col(raw : String?, dt : Arrow::DataType, len : Int32) : Arrow::ColumnArray
        unit_arr : Arrow::ColumnArray = case dt.kind
        when .int8?
          Arrow::Int8Array.from_nullable([raw.try(&.to_i8)], pool: @pool)
        when .int16?
          Arrow::Int16Array.from_nullable([raw.try(&.to_i16)], pool: @pool)
        when .int32?
          Arrow::Int32Array.from_nullable([raw.try(&.to_i32)], pool: @pool)
        when .date32?
          v = raw ? FastParse.parse_date32_str(raw) : nil
          Arrow::Int32Array.from_nullable([v], pool: @pool, data_type: dt)
        when .int64?
          Arrow::Int64Array.from_nullable([raw.try(&.to_i64)], pool: @pool)
        when .timestamp?
          v = raw ? FastParse.parse_timestamp_str(raw, dt) : nil
          Arrow::Int64Array.from_nullable([v], pool: @pool, data_type: dt)
        when .uint8?
          Arrow::UInt8Array.from_nullable([raw.try(&.to_u8)], pool: @pool)
        when .uint16?
          Arrow::UInt16Array.from_nullable([raw.try(&.to_u16)], pool: @pool)
        when .uint32?
          Arrow::UInt32Array.from_nullable([raw.try(&.to_u32)], pool: @pool)
        when .uint64?
          Arrow::UInt64Array.from_nullable([raw.try(&.to_u64)], pool: @pool)
        when .float32?
          Arrow::Float32Array.from_nullable([raw.try(&.to_f32)], pool: @pool)
        when .float64?
          Arrow::Float64Array.from_nullable([raw.try(&.to_f64)], pool: @pool)
        when .boolean?
          v = raw ? (raw.downcase == "true") : nil
          Arrow::BooleanArray.from_nullable([v], pool: @pool)
        else
          Arrow::Utf8ViewArray.from_nullable([raw], pool: @pool)
        end
        Arrow::ConstantArray.new(unit_arr, len)
      end
    end
  end
end
