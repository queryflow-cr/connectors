require "json"
require "queryflow-engine"
require "./csv_fast"
require "./ndjson_fast"

module QueryFlow
  module Connectors
    # Streaming NDJSON (Newline-Delimited JSON) codec for converting between
    # JSON text lines and off-GC `Arrow::RecordBatch`es.
    #
    # ```
    # lines = [%({"id":1,"score":9.5}), %({"id":2,"score":8.0})]
    # schema = QueryFlow::Connectors::NdjsonCodec.infer_schema(lines)
    # batch = QueryFlow::Connectors::NdjsonCodec.parse_lines(lines, schema)
    # batch.release
    # ```
    module NdjsonCodec
      extend self

      # Parses an enumerable of NDJSON lines into a single `RecordBatch` matching
      # `schema`. Blank lines are skipped; missing or `null` JSON fields become
      # columnar NULLs. Supports `on_error: :fail | :skip` and `max_errors`.
      def parse_lines(
        lines : Enumerable(String),
        schema : Arrow::Schema,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        on_error : Symbol = :fail,
        max_errors : Int64? = nil,
      ) : Arrow::RecordBatch
        init_cap = lines.is_a?(Indexable) ? Math.max(lines.size, 16) : 64
        parser = FastNdjsonBatchBuilder.new(schema, init_cap, pool)
        err_count = 0_i64
        begin
          lines.each do |raw_line|
            slice = raw_line.to_slice
            if on_error == :skip
              begin
                parser.parse_line(slice.to_unsafe, slice.size)
              rescue ex
                err_count += 1_i64
                if (lim = max_errors) && err_count > lim
                  raise ex
                end
              end
            else
              parser.parse_line(slice.to_unsafe, slice.size)
            end
          end
          parser.finish
        rescue ex
          parser.release
          raise ex
        end
      end

      # Converts pre-parsed `JSON::Any` objects (hashes) into a `RecordBatch`.
      def parse_objects(
        objects : Array(JSON::Any),
        schema : Arrow::Schema,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        ops : Arrow::Int8Array? = nil,
      ) : Arrow::RecordBatch
        cols = build_columns(objects, schema, pool)
        begin
          Arrow::RecordBatch.new(schema, cols, objects.size, nil, ops)
        rescue ex
          cols.each(&.release)
          ops.try(&.release)
          raise ex
        end
      end

      # Builds one off-GC `ColumnArray` per field in `schema` from `objects`.
      def build_columns(
        objects : Array(JSON::Any),
        schema : Arrow::Schema,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Array(Arrow::ColumnArray)
        row_count = objects.size
        cols = Array(Arrow::ColumnArray).new(schema.size)
        begin
          schema.fields.each do |field|
            cols << build_column(objects, field.name, field.data_type, row_count, pool)
          end
          cols
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end

      # Column writer kind hoisted once per batch for zero-overhead NDJSON serialization.
      private enum WriteColKind : UInt8
        # Signed 8-bit integer column.
        Int8
        # Signed 16-bit integer column.
        Int16
        # Signed 32-bit integer column.
        Int32
        # 32-bit days-since-epoch date column formatted as ISO-8601.
        Date32
        # Signed 64-bit integer column.
        Int64
        # 64-bit epoch timestamp column formatted as ISO-8601.
        Timestamp
        # Unsigned 8-bit integer column.
        Uint8
        # Unsigned 16-bit integer column.
        Uint16
        # Unsigned 32-bit integer column.
        Uint32
        # Unsigned 64-bit integer column.
        Uint64
        # 32-bit floating-point column.
        Float32
        # 64-bit floating-point column.
        Float64
        # Boolean column.
        Boolean
        # UTF-8 string view column.
        Utf8View
        # Nested `StructArray` column.
        Struct
        # Nested `ListArray` column.
        List
        # Unsupported column type fallback.
        Fallback
      end

      # Pre-computed per-column serialization metadata hoisted once per `RecordBatch`.
      private struct WriteColSpec
        # Unwrapped underlying `Arrow::ColumnArray`.
        getter col : Arrow::ColumnArray
        # Logical Arrow data type of the column.
        getter dt : Arrow::DataType
        # Hoisted `WriteColKind` dispatch tag.
        getter kind : WriteColKind
        # Pre-encoded JSON key prefix (`{"name":` or `,"name":`).
        getter prefix : Bytes
        # Whether the source column was wrapped in an `Arrow::ConstantArray`.
        getter? is_const : Bool
        # Whether the column has a non-nil validity bitmap.
        getter? has_nulls : Bool

        # Creates a hoisted `WriteColSpec` for a single column in a batch.
        def initialize(
          @col : Arrow::ColumnArray,
          @dt : Arrow::DataType,
          @kind : WriteColKind,
          @prefix : Bytes,
          @is_const : Bool,
          @has_nulls : Bool,
        )
        end
      end

      # Builds hoisted `WriteColSpec` descriptors for every column in `batch`.
      private def build_write_specs(batch : Arrow::RecordBatch) : Array(WriteColSpec)
        fields = batch.schema.fields
        cols = batch.columns
        Array(WriteColSpec).new(cols.size) do |idx|
          # Pre-encode `{"name":` for col 0 or `,"name":` for subsequent cols
          prefix_io = IO::Memory.new(fields[idx].name.bytesize + 6)
          prefix_io.write_byte((idx == 0 ? '{' : ',').ord.to_u8)
          write_json_string_bytes(prefix_io, fields[idx].name.to_slice)
          prefix_io.write_byte(':'.ord.to_u8)

          dt = fields[idx].data_type
          raw_col = cols[idx]
          is_const = false
          eff_col = raw_col
          while eff_col.is_a?(Arrow::ConstantArray)
            is_const = true
            eff_col = eff_col.value
          end
          has_nulls = !eff_col.validity.nil?
          kind = case eff_col
                 when Arrow::Int8Array     then WriteColKind::Int8
                 when Arrow::Int16Array    then WriteColKind::Int16
                 when Arrow::Int32Array    then dt.kind.date32? ? WriteColKind::Date32 : WriteColKind::Int32
                 when Arrow::Int64Array    then dt.kind.timestamp? ? WriteColKind::Timestamp : WriteColKind::Int64
                 when Arrow::UInt8Array    then WriteColKind::Uint8
                 when Arrow::UInt16Array   then WriteColKind::Uint16
                 when Arrow::UInt32Array   then WriteColKind::Uint32
                 when Arrow::UInt64Array   then WriteColKind::Uint64
                 when Arrow::Float32Array  then WriteColKind::Float32
                 when Arrow::Float64Array  then WriteColKind::Float64
                 when Arrow::BooleanArray  then WriteColKind::Boolean
                 when Arrow::Utf8ViewArray then WriteColKind::Utf8View
                 when Arrow::StructArray   then WriteColKind::Struct
                 when Arrow::ListArray     then WriteColKind::List
                 else                           WriteColKind::Fallback
                 end
          WriteColSpec.new(eff_col, dt, kind, prefix_io.to_slice, is_const, has_nulls)
        end
      end

      # Writes a signed 64-bit integer as base-10 ASCII directly into `buf`
      # without heap allocations.
      @[AlwaysInline]
      private def write_i64_ascii(buf : IO::Memory, val : Int64) : Nil
        tmp = uninitialized UInt8[24]
        pos = 24
        neg = val < 0
        u = neg ? (0_u64 &- val.to_u64!) : val.to_u64!
        if u == 0_u64
          pos -= 1
          tmp[pos] = '0'.ord.to_u8
        else
          while u > 0_u64
            pos -= 1
            tmp[pos] = ('0'.ord.to_u8 + (u % 10_u64).to_u8)
            u //= 10_u64
          end
        end
        if neg
          pos -= 1
          tmp[pos] = '-'.ord.to_u8
        end
        buf.write(tmp.to_slice[pos, 24 - pos])
      end

      # Writes an unsigned 64-bit integer as base-10 ASCII directly into `buf`
      # without heap allocations.
      @[AlwaysInline]
      private def write_u64_ascii(buf : IO::Memory, val : UInt64) : Nil
        tmp = uninitialized UInt8[24]
        pos = 24
        u = val
        if u == 0_u64
          pos -= 1
          tmp[pos] = '0'.ord.to_u8
        else
          while u > 0_u64
            pos -= 1
            tmp[pos] = ('0'.ord.to_u8 + (u % 10_u64).to_u8)
            u //= 10_u64
          end
        end
        buf.write(tmp.to_slice[pos, 24 - pos])
      end

      # Writes `bytes` as a properly escaped, double-quoted JSON string into `buf`.
      @[AlwaysInline]
      private def write_json_string_bytes(buf : IO::Memory, bytes : Bytes) : Nil
        buf.write_byte('"'.ord.to_u8)
        ptr = bytes.to_unsafe
        len = bytes.size
        start = 0
        i = 0
        while i < len
          b = ptr[i]
          if b < 0x20_u8 || b == '"'.ord.to_u8 || b == '\\'.ord.to_u8
            buf.write(Slice.new(ptr + start, i - start)) if i > start
            case b
            when '"'.ord.to_u8  then buf << %(\\")
            when '\\'.ord.to_u8 then buf << %(\\\\)
            when '\b'.ord.to_u8 then buf << %(\\b)
            when '\f'.ord.to_u8 then buf << %(\\f)
            when '\n'.ord.to_u8 then buf << %(\\n)
            when '\r'.ord.to_u8 then buf << %(\\r)
            when '\t'.ord.to_u8 then buf << %(\\t)
            else
              buf << "\\u00"
              hi = b >> 4
              lo = b & 0x0F_u8
              buf.write_byte((hi < 10 ? ('0'.ord.to_u8 + hi) : ('a'.ord.to_u8 + hi - 10)))
              buf.write_byte((lo < 10 ? ('0'.ord.to_u8 + lo) : ('a'.ord.to_u8 + lo - 10)))
            end
            start = i + 1
          end
          i += 1
        end
        buf.write(Slice.new(ptr + start, len - start)) if start < len
        buf.write_byte('"'.ord.to_u8)
      end

      # :nodoc:
      NULL_JSON_BYTES = "null".to_slice
      # :nodoc:
      TRUE_JSON_BYTES = "true".to_slice
      # :nodoc:
      FALSE_JSON_BYTES = "false".to_slice
      # :nodoc:
      END_OBJ_NL_BYTES = "}\n".to_slice
      # :nodoc:
      EMPTY_OBJ_NL = "{}\n".to_slice

      # Serializes a single physical row `phys_row` into `buf` as a newline-terminated
      # JSON object using hoisted `specs`.
      @[AlwaysInline]
      private def write_fast_row(buf : IO::Memory, specs : Array(WriteColSpec), phys_row : Int32) : Nil
        if specs.empty?
          buf.write(EMPTY_OBJ_NL)
          return
        end
        specs.each do |spec|
          buf.write(spec.prefix)
          row = spec.is_const? ? 0 : phys_row
          col = spec.col
          if spec.has_nulls? && col.null?(row)
            buf.write(NULL_JSON_BYTES)
            next
          end
          case spec.kind
          when .int64?
            write_i64_ascii(buf, col.unsafe_as(Arrow::Int64Array).values_ptr[row])
          when .timestamp?
            buf.write_byte('"'.ord.to_u8)
            FastParse.format_timestamp(col.unsafe_as(Arrow::Int64Array).values_ptr[row], spec.dt, buf)
            buf.write_byte('"'.ord.to_u8)
          when .int32?
            write_i64_ascii(buf, col.unsafe_as(Arrow::Int32Array).values_ptr[row].to_i64)
          when .date32?
            buf.write_byte('"'.ord.to_u8)
            FastParse.format_date32(col.unsafe_as(Arrow::Int32Array).values_ptr[row], buf)
            buf.write_byte('"'.ord.to_u8)
          when .int16?
            write_i64_ascii(buf, col.unsafe_as(Arrow::Int16Array).values_ptr[row].to_i64)
          when .int8?
            write_i64_ascii(buf, col.unsafe_as(Arrow::Int8Array).values_ptr[row].to_i64)
          when .uint64?
            write_u64_ascii(buf, col.unsafe_as(Arrow::UInt64Array).values_ptr[row])
          when .uint32?
            write_u64_ascii(buf, col.unsafe_as(Arrow::UInt32Array).values_ptr[row].to_u64)
          when .uint16?
            write_u64_ascii(buf, col.unsafe_as(Arrow::UInt16Array).values_ptr[row].to_u64)
          when .uint8?
            write_u64_ascii(buf, col.unsafe_as(Arrow::UInt8Array).values_ptr[row].to_u64)
          when .float64?
            v = col.unsafe_as(Arrow::Float64Array).values_ptr[row]
            if v.finite?
              buf << v
            else
              buf.write(NULL_JSON_BYTES)
            end
          when .float32?
            v = col.unsafe_as(Arrow::Float32Array).values_ptr[row]
            if v.finite?
              buf << v
            else
              buf.write(NULL_JSON_BYTES)
            end
          when .boolean?
            buf.write(col.unsafe_as(Arrow::BooleanArray).raw_value(row) ? TRUE_JSON_BYTES : FALSE_JSON_BYTES)
          when .utf8_view?
            write_json_string_bytes(buf, col.unsafe_as(Arrow::Utf8ViewArray).raw_bytes(row))
          when .struct?
            write_col_value_json(buf, col, spec.dt, row)
          when .list?
            write_col_value_json(buf, col, spec.dt, row)
          else
            raise UnsupportedError.new("NdjsonCodec cannot serialize column type #{col.class}")
          end
        end
        buf.write(END_OBJ_NL_BYTES)
      end

      # Recursively writes any columnar value (including nested StructArray, ListArray,
      # ConstantArray, Timestamp, Date32) into `buf` as JSON.
      private def write_col_value_json(buf : IO::Memory, raw_col : Arrow::ColumnArray, dt : Arrow::DataType, phys_row : Int32) : Nil
        col = raw_col
        row = phys_row
        while col.is_a?(Arrow::ConstantArray)
          col = col.value
          row = 0
        end
        if col.null?(row)
          buf.write(NULL_JSON_BYTES)
          return
        end

        case col
        when Arrow::Int8Array  then write_i64_ascii(buf, col.raw_value(row).to_i64)
        when Arrow::Int16Array then write_i64_ascii(buf, col.raw_value(row).to_i64)
        when Arrow::Int32Array
          if dt.kind.date32?
            buf.write_byte('"'.ord.to_u8)
            FastParse.format_date32(col.raw_value(row), buf)
            buf.write_byte('"'.ord.to_u8)
          else
            write_i64_ascii(buf, col.raw_value(row).to_i64)
          end
        when Arrow::Int64Array
          if dt.kind.timestamp?
            buf.write_byte('"'.ord.to_u8)
            FastParse.format_timestamp(col.raw_value(row), dt, buf)
            buf.write_byte('"'.ord.to_u8)
          else
            write_i64_ascii(buf, col.raw_value(row))
          end
        when Arrow::UInt8Array  then write_u64_ascii(buf, col.raw_value(row).to_u64)
        when Arrow::UInt16Array then write_u64_ascii(buf, col.raw_value(row).to_u64)
        when Arrow::UInt32Array then write_u64_ascii(buf, col.raw_value(row).to_u64)
        when Arrow::UInt64Array then write_u64_ascii(buf, col.raw_value(row))
        when Arrow::Float32Array
          v = col.raw_value(row)
          v.finite? ? (buf << v) : buf.write(NULL_JSON_BYTES)
        when Arrow::Float64Array
          v = col.raw_value(row)
          v.finite? ? (buf << v) : buf.write(NULL_JSON_BYTES)
        when Arrow::BooleanArray
          buf.write(col.raw_value(row) ? TRUE_JSON_BYTES : FALSE_JSON_BYTES)
        when Arrow::Utf8ViewArray
          write_json_string_bytes(buf, col.raw_bytes(row))
        when Arrow::StructArray
          buf.write_byte('{'.ord.to_u8)
          cnames = col.field_names
          ctypes = dt.child_types
          col.children.each_with_index do |child, ci|
            buf.write_byte(','.ord.to_u8) if ci > 0
            write_json_string_bytes(buf, cnames[ci].to_slice)
            buf.write_byte(':'.ord.to_u8)
            cdt = ctypes ? ctypes[ci] : child.data_type
            write_col_value_json(buf, child, cdt, row)
          end
          buf.write_byte('}'.ord.to_u8)
        when Arrow::ListArray
          buf.write_byte('['.ord.to_u8)
          offs = col.offsets_ptr
          start_off = offs[row]
          end_off = offs[row + 1]
          elem_dt = dt.child_types.try(&.first?) || col.values.data_type
          vals = col.values
          (start_off...end_off).each_with_index do |elem_idx, k|
            buf.write_byte(','.ord.to_u8) if k > 0
            write_col_value_json(buf, vals, elem_dt, elem_idx)
          end
          buf.write_byte(']'.ord.to_u8)
        else
          raise UnsupportedError.new("NdjsonCodec cannot serialize column type #{col.class}")
        end
      end

      # Writes every logical row of `batch` (respecting `SelectionVector`) to
      # `io` as a newline-delimited JSON object using hoisted column encoders and
      # chunked 64 KiB buffering (zero per-row `JSON::Builder` or `String` allocs).
      def write_batch(io : IO, batch : Arrow::RecordBatch) : Nil
        specs = build_write_specs(batch)
        buf = IO::Memory.new(65_536)
        if sel = batch.selection
          sel_ptr = sel.indices_ptr
          sel.length.times do |k|
            write_fast_row(buf, specs, sel_ptr[k].to_i32)
            if buf.pos >= 56_000
              io.write(buf.to_slice)
              buf.clear
            end
          end
        else
          batch.physical_row_count.times do |r|
            write_fast_row(buf, specs, r)
            if buf.pos >= 56_000
              io.write(buf.to_slice)
              buf.clear
            end
          end
        end
        io.write(buf.to_slice) if buf.pos > 0
      end

      # Writes a single row at physical index `r` as a JSON object (without trailing newline).
      # Unwraps `ConstantArray`, formats `Timestamp`/`Date32` as ISO-8601, and recursively
      # encodes nested `StructArray` and `ListArray` columns.
      def write_row(io : IO, batch : Arrow::RecordBatch, r : Int32) : Nil
        buf = IO::Memory.new(256)
        buf.write_byte('{'.ord.to_u8)
        batch.schema.fields.each_with_index do |field, c_idx|
          buf.write_byte(','.ord.to_u8) if c_idx > 0
          write_json_string_bytes(buf, field.name.to_slice)
          buf.write_byte(':'.ord.to_u8)
          write_col_value_json(buf, batch[c_idx], field.data_type, r)
        end
        buf.write_byte('}'.ord.to_u8)
        io.write(buf.to_slice)
      end

      # Serializes a single row at physical index `r` to a JSON object string.
      def row_to_json(batch : Arrow::RecordBatch, r : Int32) : String
        String.build { |io| write_row(io, batch, r) }
      end

      # Infers a `Arrow::Schema` from sample NDJSON lines.
      # Preserves key discovery order, widens Int64+Float64 -> Float64, falls
      # back to Utf8View for mixed or all-null columns, and marks fields nullable.
      def infer_schema(sample_lines : Array(String)) : Arrow::Schema
        field_order = [] of String
        field_types = {} of String => Arrow::DataType?

        sample_lines.each do |raw_line|
          stripped = raw_line.strip
          next if stripped.empty?
          parsed = JSON.parse(stripped)
          hash = parsed.as_h?
          next unless hash

          hash.each do |key, val|
            unless field_types.has_key?(key)
              field_order << key
              field_types[key] = nil
            end

            raw = val.raw
            next if raw.nil?

            inferred = infer_json_type(raw)
            existing = field_types[key]
            field_types[key] = merge_inferred_types(existing, inferred)
          end
        end

        fields = field_order.map do |name|
          dt = field_types[name] || Arrow::DataType.utf8_view
          Arrow::Field.new(name, dt, nullable: true)
        end
        Arrow::Schema.new(fields)
      end

      # Infers schema by reading up to `sample_rows` JSON objects from an `ObjectStore`.
      # Supports transparent Gzip/Zstd decompression, top-level JSON arrays (`[...]`),
      # and pretty-printed multiline JSON (`multiline: true`).
      def infer_schema(
        store : IOStore::ObjectStore,
        path : String,
        sample_rows : Int32 = 100,
        compression : FileCompression = FileCompression::Auto,
        multiline : Bool = false,
      ) : Arrow::Schema
        samples = [] of String
        CompressionIO.with_reader(store, path, compression) do |io|
          # Peek first non-whitespace byte to auto-detect top-level JSON array `[`
          first_byte : UInt8? = nil
          while b = io.read_byte
            next if FastParse.ascii_space?(b)
            first_byte = b
            break
          end
          return Arrow::Schema.new([] of Arrow::Field) unless first_byte

          is_array = first_byte == '['.ord.to_u8
          if multiline || is_array
            # Read balanced JSON objects incrementally
            buf = IO::Memory.new
            cur_byte : UInt8? = is_array ? io.read_byte : first_byte
            while samples.size < sample_rows && cur_byte
              b = cur_byte
              if FastParse.ascii_space?(b) || (is_array && b == ','.ord.to_u8)
                cur_byte = io.read_byte
                next
              end
              break if is_array && b == ']'.ord.to_u8
              break unless b == '{'.ord.to_u8

              buf.clear
              buf.write_byte(b)
              depth = 1
              in_str = false
              esc = false
              while depth > 0 && (nb = io.read_byte)
                buf.write_byte(nb)
                if in_str
                  if esc
                    esc = false
                  elsif nb == '\\'.ord.to_u8
                    esc = true
                  elsif nb == '"'.ord.to_u8
                    in_str = false
                  end
                else
                  case nb
                  when '"'.ord.to_u8 then in_str = true
                  when '{'.ord.to_u8 then depth += 1
                  when '}'.ord.to_u8 then depth -= 1
                  end
                end
              end
              samples << buf.to_s if depth == 0
              cur_byte = io.read_byte
            end
          else
            # Fast line-delimited mode: prepend first_byte to first line
            rest = io.gets || ""
            first_line = String.build(1 + rest.bytesize) do |sb|
              sb.write_byte(first_byte)
              sb << rest
            end.strip
            samples << first_line unless first_line.empty?
            while samples.size < sample_rows
              line = io.gets
              break unless line
              stripped = line.strip
              next if stripped.empty?
              samples << stripped
            end
          end
        end
        infer_schema(samples)
      end

      # Infers an `Arrow::DataType` from a single parsed `JSON::Any::Type` value,
      # recursively handling arrays (`List`) and objects (`Struct`).
      private def infer_json_type(raw : JSON::Any::Type) : Arrow::DataType
        case raw
        when Bool    then Arrow::DataType.boolean
        when Int64   then Arrow::DataType.int64
        when Float64 then Arrow::DataType.float64
        when String  then Arrow::DataType.utf8_view
        when Array(JSON::Any)
          elem_dt : Arrow::DataType? = nil
          raw.each do |el|
            er = el.raw
            next if er.nil?
            elem_dt = merge_inferred_types(elem_dt, infer_json_type(er))
          end
          Arrow::DataType.list(elem_dt || Arrow::DataType.utf8_view)
        when Hash(String, JSON::Any)
          if raw.empty?
            Arrow::DataType.utf8_view
          else
            pairs = Array({String, Arrow::DataType}).new(raw.size)
            raw.each do |k, v|
              vr = v.raw
              pairs << {k, vr.nil? ? Arrow::DataType.utf8_view : infer_json_type(vr)}
            end
            Arrow::DataType.struct_type(pairs)
          end
        else
          Arrow::DataType.utf8_view
        end
      end

      # Merges two inferred `Arrow::DataType`s, widening `Int64` + `Float64` to
      # `Float64`, recursively merging `List`/`Struct` types, and falling back to
      # `Utf8View` on incompatible types.
      private def merge_inferred_types(
        existing : Arrow::DataType?,
        incoming : Arrow::DataType,
      ) : Arrow::DataType
        return incoming if existing.nil?
        return existing if existing == incoming

        # Widen Int64 + Float64 -> Float64
        if (existing.kind.int64? && incoming.kind.float64?) ||
           (existing.kind.float64? && incoming.kind.int64?)
          return Arrow::DataType.float64
        end

        # Merge List element types
        if existing.kind.list? && incoming.kind.list?
          e1 = existing.child_types.try(&.first?) || Arrow::DataType.utf8_view
          e2 = incoming.child_types.try(&.first?) || Arrow::DataType.utf8_view
          return Arrow::DataType.list(merge_inferred_types(e1, e2))
        end

        # Merge Struct field sets
        if existing.kind.struct? && incoming.kind.struct?
          order = [] of String
          types = {} of String => Arrow::DataType
          if (n1 = existing.child_names) && (t1 = existing.child_types)
            n1.each_with_index do |fn, i|
              order << fn
              types[fn] = t1[i]
            end
          end
          if (n2 = incoming.child_names) && (t2 = incoming.child_types)
            n2.each_with_index do |fn, i|
              if cur = types[fn]?
                types[fn] = merge_inferred_types(cur, t2[i])
              else
                order << fn
                types[fn] = t2[i]
              end
            end
          end
          pairs = order.map { |fn| {fn, types[fn]} }
          return Arrow::DataType.struct_type(pairs)
        end

        # Fall back to Utf8View for any heterogeneous types
        Arrow::DataType.utf8_view
      end

      # Extracts the raw `JSON::Any::Type` for `key` from JSON object `obj`, or `nil`
      # if absent or not a hash.
      private def extract_field(obj : JSON::Any, key : String) : JSON::Any::Type
        hash = obj.as_h?
        return nil unless hash
        val = hash[key]?
        val ? val.raw : nil
      end

      # Recursively builds any off-GC `ColumnArray` (including nested `StructArray` and
      # `ListArray`) from an array of optional `JSON::Any?` values.
      def build_column_from_values(
        values : Array(JSON::Any?),
        dt : Arrow::DataType,
        pool : Arrow::MemoryPool,
      ) : Arrow::ColumnArray
        row_count = values.size
        case dt.kind
        when .int8?
          build_prim_from_values(Int8, values, dt, row_count, pool) { |v| coerce_i64(v).to_i8 }
        when .int16?
          build_prim_from_values(Int16, values, dt, row_count, pool) { |v| coerce_i64(v).to_i16 }
        when .int32?
          build_prim_from_values(Int32, values, dt, row_count, pool) { |v| coerce_i64(v).to_i32 }
        when .date32?
          build_prim_from_values(Int32, values, dt, row_count, pool) { |v| coerce_date32(v) }
        when .int64?
          build_prim_from_values(Int64, values, dt, row_count, pool) { |v| coerce_i64(v) }
        when .duration?
          build_prim_from_values(Int64, values, dt, row_count, pool) { |v| coerce_duration(v, dt) }
        when .timestamp?
          build_prim_from_values(Int64, values, dt, row_count, pool) { |v| coerce_timestamp(v, dt) }
        when .uint8?
          build_prim_from_values(UInt8, values, dt, row_count, pool) { |v| coerce_u64(v).to_u8 }
        when .uint16?
          build_prim_from_values(UInt16, values, dt, row_count, pool) { |v| coerce_u64(v).to_u16 }
        when .uint32?
          build_prim_from_values(UInt32, values, dt, row_count, pool) { |v| coerce_u64(v).to_u32 }
        when .uint64?
          build_prim_from_values(UInt64, values, dt, row_count, pool) { |v| coerce_u64(v) }
        when .float32?
          build_prim_from_values(Float32, values, dt, row_count, pool) { |v| coerce_f64(v).to_f32 }
        when .float64?
          build_prim_from_values(Float64, values, dt, row_count, pool) { |v| coerce_f64(v) }
        when .boolean?
          b = FastBooleanArrayBuilder.new(row_count, pool)
          begin
            values.each do |val|
              raw = val.try(&.raw)
              raw.nil? ? b.append_null : b.append(coerce_bool(raw))
            end
            b.finish
          rescue ex
            b.release
            raise ex
          end
        when .utf8_view?
          b = Arrow::Utf8ViewArrayBuilder.new(row_count, pool: pool)
          begin
            values.each do |val|
              raw = val.try(&.raw)
              if raw.nil?
                b.append_null
              elsif raw.is_a?(String)
                b.append(raw)
              else
                b.append(JSON::Any.new(raw).to_json)
              end
            end
            b.finish
          rescue ex
            b.release
            raise ex
          end
        when .list?
          elem_dt = dt.child_types.try(&.first?) || Arrow::DataType.utf8_view
          flat_elems = [] of JSON::Any?
          lb = Arrow::ListArrayBuilder.new(row_count, pool: pool)
          begin
            values.each do |val|
              raw = val.try(&.raw)
              if raw.nil?
                lb.append_null
              elsif raw.is_a?(Array(JSON::Any))
                raw.each { |el| flat_elems << (el.raw.nil? ? nil : el) }
                lb.append_list(raw.size)
              else
                raise CastError.new("Expected JSON array for List column, got #{raw.class}")
              end
            end
            elem_arr = build_column_from_values(flat_elems, elem_dt, pool)
            lb.finish(elem_arr, dt)
          rescue ex
            lb.release
            raise ex
          end
        when .struct?
          cnames = dt.child_names || [] of String
          ctypes = dt.child_types || [] of Arrow::DataType
          any_null = false
          valid_bits = Array(Bool).new(row_count, true)
          child_vals = Array(Array(JSON::Any?)).new(cnames.size) { Array(JSON::Any?).new(row_count) }

          values.each_with_index do |val, row_i|
            raw = val.try(&.raw)
            if raw.nil?
              valid_bits[row_i] = false
              any_null = true
              cnames.size.times { |ci| child_vals[ci] << nil }
            elsif raw.is_a?(Hash(String, JSON::Any))
              cnames.each_with_index do |cname, ci|
                fv = raw[cname]?
                child_vals[ci] << (fv && !fv.raw.nil? ? fv : nil)
              end
            else
              raise CastError.new("Expected JSON object for Struct column, got #{raw.class}")
            end
          end

          children = Array(Arrow::ColumnArray).new(cnames.size)
          validity : Arrow::ValidityBitmap? = nil
          begin
            cnames.size.times do |ci|
              children << build_column_from_values(child_vals[ci], ctypes[ci], pool)
            end
            validity = any_null ? Arrow::ValidityBitmap.from_bools(valid_bits, pool: pool) : nil
            Arrow::StructArray.new(cnames.dup, children, row_count, validity, dt)
          rescue ex
            children.each(&.release)
            validity.try(&.release)
            raise ex
          end
        else
          raise UnsupportedError.new("NdjsonCodec does not support column type #{dt}")
        end
      end

      # Builds a primitive `Arrow::PrimitiveArray(T)` from `values`, yielding each
      # non-nil raw JSON value to the conversion block.
      private def build_prim_from_values(
        type : T.class,
        values : Array(JSON::Any?),
        dt : Arrow::DataType,
        row_count : Int32,
        pool : Arrow::MemoryPool,
        & : JSON::Any::Type -> T
      ) : Arrow::PrimitiveArray(T) forall T
        b = Arrow::PrimitiveArrayBuilder(T).new(row_count, pool: pool, data_type: dt)
        begin
          values.each do |val|
            raw = val.try(&.raw)
            if raw.nil?
              b.append_null
            else
              b.append(yield raw)
            end
          end
          b.finish
        rescue ex
          b.release
          raise ex
        end
      end

      # Builds an off-GC `Arrow::ColumnArray` for field `key` of type `dt` from `objects`.
      private def build_column(
        objects : Array(JSON::Any),
        key : String,
        dt : Arrow::DataType,
        row_count : Int32,
        pool : Arrow::MemoryPool,
      ) : Arrow::ColumnArray
        if dt.kind.list? || dt.kind.struct?
          vals = Array(JSON::Any?).new(row_count) do |i|
            h = objects[i].as_h?
            fv = h ? h[key]? : nil
            (fv && !fv.raw.nil?) ? fv : nil
          end
          return build_column_from_values(vals, dt, pool)
        end

        case dt.kind
        when .int8?
          build_int_column(Int8, objects, key, dt, row_count, pool) { |v| coerce_i64(v).to_i8 }
        when .int16?
          build_int_column(Int16, objects, key, dt, row_count, pool) { |v| coerce_i64(v).to_i16 }
        when .int32?
          build_int_column(Int32, objects, key, dt, row_count, pool) { |v| coerce_i64(v).to_i32 }
        when .date32?
          build_int_column(Int32, objects, key, dt, row_count, pool) { |v| coerce_date32(v) }
        when .int64?
          build_int_column(Int64, objects, key, dt, row_count, pool) { |v| coerce_i64(v) }
        when .duration?
          build_int_column(Int64, objects, key, dt, row_count, pool) { |v| coerce_duration(v, dt) }
        when .timestamp?
          build_int_column(Int64, objects, key, dt, row_count, pool) { |v| coerce_timestamp(v, dt) }
        when .uint8?
          build_int_column(UInt8, objects, key, dt, row_count, pool) { |v| coerce_u64(v).to_u8 }
        when .uint16?
          build_int_column(UInt16, objects, key, dt, row_count, pool) { |v| coerce_u64(v).to_u16 }
        when .uint32?
          build_int_column(UInt32, objects, key, dt, row_count, pool) { |v| coerce_u64(v).to_u32 }
        when .uint64?
          build_int_column(UInt64, objects, key, dt, row_count, pool) { |v| coerce_u64(v) }
        when .float32?
          build_float_column(Float32, objects, key, dt, row_count, pool) { |v| coerce_f64(v).to_f32 }
        when .float64?
          build_float_column(Float64, objects, key, dt, row_count, pool) { |v| coerce_f64(v) }
        when .boolean?
          vals = Array(Bool?).new(row_count) do |i|
            raw = extract_field(objects[i], key)
            raw.nil? ? nil : coerce_bool(raw)
          end
          Arrow::BooleanArray.from_nullable(vals, pool: pool)
        when .utf8_view?
          b = Arrow::Utf8ViewArrayBuilder.new(row_count, pool: pool)
          begin
            objects.each do |obj|
              raw = extract_field(obj, key)
              if raw.nil?
                b.append_null
              elsif raw.is_a?(String)
                b.append(raw)
              else
                b.append(JSON::Any.new(raw).to_json)
              end
            end
            b.finish
          rescue ex
            b.release
            raise ex
          end
        else
          raise UnsupportedError.new("NdjsonCodec does not support column type #{dt}")
        end
      end

      # Builds a primitive integer/temporal `Arrow::PrimitiveArray(T)` for field `key`
      # from `objects`, yielding each non-nil value to the coercion block.
      private def build_int_column(
        type : T.class,
        objects : Array(JSON::Any),
        key : String,
        dt : Arrow::DataType,
        row_count : Int32,
        pool : Arrow::MemoryPool,
        & : JSON::Any::Type -> T
      ) : Arrow::PrimitiveArray(T) forall T
        b = Arrow::PrimitiveArrayBuilder(T).new(row_count, pool: pool, data_type: dt)
        begin
          objects.each do |obj|
            raw = extract_field(obj, key)
            if raw.nil?
              b.append_null
            else
              b.append(yield raw)
            end
          end
          b.finish
        rescue ex
          b.release
          raise ex
        end
      end

      # Builds a primitive floating-point `Arrow::PrimitiveArray(T)` for field `key`
      # from `objects`, yielding each non-nil value to the coercion block.
      private def build_float_column(
        type : T.class,
        objects : Array(JSON::Any),
        key : String,
        dt : Arrow::DataType,
        row_count : Int32,
        pool : Arrow::MemoryPool,
        & : JSON::Any::Type -> T
      ) : Arrow::PrimitiveArray(T) forall T
        b = Arrow::PrimitiveArrayBuilder(T).new(row_count, pool: pool, data_type: dt)
        begin
          objects.each do |obj|
            raw = extract_field(obj, key)
            if raw.nil?
              b.append_null
            else
              b.append(yield raw)
            end
          end
          b.finish
        rescue ex
          b.release
          raise ex
        end
      end

      # Coerces a parsed JSON scalar value into a signed `Int64`, raising `CastError` on failure.
      private def coerce_i64(raw : JSON::Any::Type) : Int64
        case raw
        when Int64   then raw
        when Float64 then raw.to_i64
        when String
          raw.to_i64? || raise CastError.new("Cannot cast JSON string #{raw.inspect} to Int64")
        when Bool then raw ? 1_i64 : 0_i64
        else           raise CastError.new("Cannot cast JSON #{raw.class} (#{raw.inspect}) to Int64")
        end
      end

      # Coerces a non-negative parsed JSON scalar value into a `UInt64`, raising `CastError` on failure.
      private def coerce_u64(raw : JSON::Any::Type) : UInt64
        case raw
        when Int64
          raise CastError.new("Negative value #{raw} cannot cast to unsigned integer") if raw < 0
          raw.to_u64
        when Float64
          raise CastError.new("Negative value #{raw} cannot cast to unsigned integer") if raw < 0
          raw.to_u64
        when String
          raw.to_u64? || raise CastError.new("Cannot cast JSON string #{raw.inspect} to UInt64")
        when Bool then raw ? 1_u64 : 0_u64
        else           raise CastError.new("Cannot cast JSON #{raw.class} (#{raw.inspect}) to UInt64")
        end
      end

      # Coerces a parsed JSON scalar value into a `Float64`, raising `CastError` on failure.
      private def coerce_f64(raw : JSON::Any::Type) : Float64
        case raw
        when Float64 then raw
        when Int64   then raw.to_f64
        when String
          raw.to_f64? || raise CastError.new("Cannot cast JSON string #{raw.inspect} to Float64")
        when Bool then raw ? 1.0 : 0.0
        else           raise CastError.new("Cannot cast JSON #{raw.class} (#{raw.inspect}) to Float64")
        end
      end

      # Coerces a parsed JSON boolean, integer, or string into a `Bool`, raising `CastError` on failure.
      private def coerce_bool(raw : JSON::Any::Type) : Bool
        case raw
        when Bool  then raw
        when Int64 then raw != 0
        when String
          low = raw.strip.downcase
          return true if low == "true" || low == "1"
          return false if low == "false" || low == "0"
          raise CastError.new("Cannot cast JSON string #{raw.inspect} to Bool")
        else
          raise CastError.new("Cannot cast JSON #{raw.class} (#{raw.inspect}) to Bool")
        end
      end

      # Coerces a parsed JSON integer or ISO-8601 date string into a `Date32` `Int32`.
      private def coerce_date32(raw : JSON::Any::Type) : Int32
        case raw
        when Int64   then raw.to_i32
        when Float64 then raw.to_i32
        when String  then FastParse.parse_date32_str(raw)
        else              raise CastError.new("Cannot cast JSON #{raw.class} (#{raw.inspect}) to Date32")
        end
      end

      # Coerces a parsed JSON integer or duration string into a `Duration` `Int64` for `dt`.
      private def coerce_duration(raw : JSON::Any::Type, dt : Arrow::DataType) : Int64
        case raw
        when Int64   then raw
        when Float64 then raw.to_i64
        when String
          sl = raw.to_slice
          FastParse.parse_duration(sl.to_unsafe, sl.size, dt)
        else
          raise CastError.new("Cannot cast JSON #{raw.class} (#{raw.inspect}) to Duration")
        end
      end

      # Coerces a parsed JSON integer or ISO-8601 timestamp string into an epoch `Int64` for `dt`.
      private def coerce_timestamp(raw : JSON::Any::Type, dt : Arrow::DataType) : Int64
        case raw
        when Int64   then raw
        when Float64 then raw.to_i64
        when String  then FastParse.parse_timestamp_str(raw, dt)
        else              raise CastError.new("Cannot cast JSON #{raw.class} (#{raw.inspect}) to Timestamp")
        end
      end
    end

    # Streaming NDJSON / JSON-array / multiline JSON `TableProvider` reading from any
    # `IOStore::ObjectStore` with transparent Gzip/Zstd decompression, projection pushdown,
    # limit pushdown, malformed-row skip/error-limit mode, and optional file tailing mode.
    #
    # ```
    # store = QueryFlow::IOStore::InMemoryObjectStore.new
    # store.put("events.ndjson", %({"id":1,"ok":true}\n{"id":2,"ok":false}\n).to_slice)
    # table = QueryFlow::Connectors::NdjsonTable.new(store, "events.ndjson")
    # session = QueryFlow::Session.new
    # session.register_table("events", table)
    # batches = session.collect(session.sql("SELECT id FROM events WHERE ok = true"))
    # batches.each(&.release)
    # ```
    class NdjsonTable
      include TableProvider

      # Backing object store holding the NDJSON/JSON file.
      getter store : IOStore::ObjectStore
      # Object path inside `store`.
      getter path : String
      # Table schema (explicitly provided or inferred from sample records).
      getter schema : Arrow::Schema
      # Target number of rows per emitted `Arrow::RecordBatch`.
      getter batch_size : Int32
      # Whether the table continuously tails appended lines (`Boundedness::Unbounded`).
      getter? tail : Bool
      # Polling interval between object size checks in tail mode.
      getter poll_interval : Time::Span
      # Compression codec (`Auto`, `None`, `Gzip`, or `Zstd`).
      getter compression : FileCompression
      # Whether pretty-printed multiline JSON objects are supported.
      getter? multiline : Bool
      # Error handling mode for malformed lines (`:fail` or `:skip`).
      getter on_error : Symbol
      # Optional maximum malformed records allowed when `on_error` is `:skip`.
      getter max_errors : Int64?

      # Creates an `NdjsonTable` for `@path` in `@store`. When `schema` is `nil`,
      # infers the schema from up to `infer_rows` sample records.
      def initialize(
        @store : IOStore::ObjectStore,
        @path : String,
        schema : Arrow::Schema? = nil,
        @batch_size : Int32 = 8_192,
        infer_rows : Int32 = 100,
        @tail : Bool = false,
        @poll_interval : Time::Span = 20.milliseconds,
        @compression : FileCompression = FileCompression::Auto,
        @multiline : Bool = false,
        @on_error : Symbol = :fail,
        @max_errors : Int64? = nil,
      )
        raise ArgumentError.new("batch_size must be >= 1") if @batch_size < 1
        @schema = schema || NdjsonCodec.infer_schema(@store, @path, infer_rows, compression: @compression, multiline: @multiline)
      end

      # Returns `Boundedness::Unbounded` when `tail?` is `true`, else `Boundedness::Bounded`.
      def boundedness : Boundedness
        @tail ? Boundedness::Unbounded : Boundedness::Bounded
      end

      # Builds an `NdjsonScanExec` physical scan plan applying optional `projection`
      # and `fetch` row limits.
      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        NdjsonScanExec.new(
          @store,
          @path,
          @schema,
          @batch_size,
          @tail,
          @poll_interval,
          projection,
          fetch,
          compression: @compression,
          multiline: @multiline,
          on_error: @on_error,
          max_errors: @max_errors,
        )
      end
    end

    # Physical scan operator for `NdjsonTable`.
    class NdjsonScanExec < ExecutionPlan
      # Backing object store holding the NDJSON/JSON file.
      getter store : IOStore::ObjectStore
      # Object path inside `store`.
      getter path : String
      # Full unprojected schema of the NDJSON table.
      getter full_schema : Arrow::Schema
      # Output schema after applying `projection` (if any).
      getter schema : Arrow::Schema
      # Target number of rows per emitted `Arrow::RecordBatch`.
      getter batch_size : Int32
      # Whether file tailing mode is enabled.
      getter? tail : Bool
      # Polling interval used when `tail?` is `true`.
      getter poll_interval : Time::Span
      # Optional zero-based column indices projected from `full_schema`.
      getter projection : Array(Int32)?
      # Optional maximum number of rows to emit.
      getter fetch : Int64?
      # Compression codec (`Auto`, `None`, `Gzip`, or `Zstd`).
      getter compression : FileCompression
      # Whether pretty-printed multiline JSON objects are enabled.
      getter? multiline : Bool
      # Malformed-row error policy (`:fail` or `:skip`).
      getter on_error : Symbol
      # Optional maximum malformed records allowed when `on_error` is `:skip`.
      getter max_errors : Int64?

      # Creates an `NdjsonScanExec` physical plan for `@path` in `@store`.
      def initialize(
        @store : IOStore::ObjectStore,
        @path : String,
        @full_schema : Arrow::Schema,
        @batch_size : Int32 = 8_192,
        @tail : Bool = false,
        @poll_interval : Time::Span = 20.milliseconds,
        @projection : Array(Int32)? = nil,
        @fetch : Int64? = nil,
        @compression : FileCompression = FileCompression::Auto,
        @multiline : Bool = false,
        @on_error : Symbol = :fail,
        @max_errors : Int64? = nil,
      )
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
      end

      # Returns `Boundedness::Unbounded` when tailing without a `fetch` limit,
      # otherwise `Boundedness::Bounded`.
      def boundedness : Boundedness
        (@tail && @fetch.nil?) ? Boundedness::Unbounded : Boundedness::Bounded
      end

      # Returns an empty array because `NdjsonScanExec` is a leaf scan operator.
      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Executes partition `0`, returning either a live tailing stream or a
      # zero-allocation `FastNdjsonBatchStream`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        raise ArgumentError.new("NdjsonScanExec only has 1 partition, got #{partition}") unless partition == 0

        if @tail
          pool = context.memory_pool
          store = @store
          path = @path
          batch_size = @batch_size
          out_schema = @schema
          fetch = @fetch
          poll_interval = @poll_interval

          ChannelBatchStream.spawn(out_schema, context) do |sender|
            execute_tail(sender, store, path, out_schema, batch_size, fetch, poll_interval, pool)
          end
        else
          FastNdjsonBatchStream.new(
            @store,
            @path,
            @schema,
            @batch_size,
            @fetch,
            context.memory_pool,
            context.cancellation,
            compression: @compression,
            multiline: @multiline,
            on_error: @on_error,
            max_errors: @max_errors,
          )
        end
      end

      # Writes a human-readable EXPLAIN description of this scan operator to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["NdjsonScanExec: #{@path.inspect}"]
        parts << "tail=true" if @tail
        if proj = @projection
          parts << "projection=[#{proj.map { |i| @full_schema[i].name }.join(", ")}]"
        end
        if f = @fetch
          parts << "fetch=#{f}"
        end
        write_line(io, indent, parts.join(' '))
      end

      # Reads a bounded NDJSON file line by line and sends parsed batches to `sender`.
      private def execute_bounded(
        sender : StreamSender,
        store : IOStore::ObjectStore,
        path : String,
        out_schema : Arrow::Schema,
        batch_size : Int32,
        fetch : Int64?,
        pool : Arrow::MemoryPool,
      ) : Nil
        emitted = 0_i64
        store.open_read(path) do |io|
          loop do
            break if sender.cancelled?
            break if fetch && emitted >= fetch

            max_rows = batch_size
            if fetch
              rem = (fetch - emitted).to_i32
              max_rows = Math.min(max_rows, rem)
            end

            lines = Array(String).new(Math.min(max_rows, 256))
            while lines.size < max_rows
              line = io.gets
              break unless line
              stripped = line.strip
              next if stripped.empty?
              lines << stripped
            end
            break if lines.empty?

            batch = NdjsonCodec.parse_lines(lines, out_schema, pool)
            emitted += batch.row_count
            break unless sender.send(batch)
          end
        end
        sender.send(Watermark::MAX) unless sender.cancelled?
      end

      # Continuously polls `store` for newly appended bytes at `path`, parsing
      # complete lines into batches and forwarding them to `sender`.
      private def execute_tail(
        sender : StreamSender,
        store : IOStore::ObjectStore,
        path : String,
        out_schema : Arrow::Schema,
        batch_size : Int32,
        fetch : Int64?,
        poll_interval : Time::Span,
        pool : Arrow::MemoryPool,
      ) : Nil
        emitted = 0_i64
        offset = 0_i64
        pending = ""

        loop do
          break if sender.cancelled?
          break if fetch && emitted >= fetch

          size = store.exists?(path) ? store.head_size(path) : 0_i64
          if size > offset
            chunk = store.get_range(path, offset, size - offset)
            offset += chunk.size.to_i64
            pending += String.new(chunk)

            lines = [] of String
            max_rows = batch_size
            if fetch
              rem = (fetch - emitted).to_i32
              max_rows = Math.min(max_rows, rem)
            end

            while (nl = pending.index('\n'))
              raw_line = pending[0...nl]
              pending = pending[(nl + 1)..]
              stripped = raw_line.strip
              next if stripped.empty?
              lines << stripped

              if lines.size >= max_rows
                batch = NdjsonCodec.parse_lines(lines, out_schema, pool)
                emitted += batch.row_count
                return unless sender.send(batch)
                lines.clear
                break if fetch && emitted >= fetch
                if fetch
                  rem = (fetch - emitted).to_i32
                  max_rows = Math.min(batch_size, rem)
                end
              end
            end

            unless lines.empty?
              batch = NdjsonCodec.parse_lines(lines, out_schema, pool)
              emitted += batch.row_count
              return unless sender.send(batch)
            end
          else
            sleep poll_interval
          end
        end
      end
    end

    # Consumes any `RecordBatchStream` and writes NDJSON lines to an `IO` or
    # `IOStore::ObjectStore` path (with optional transparent Gzip/Zstd compression),
    # releasing every batch deterministically.
    #
    # ```
    # out = IO::Memory.new
    # sink = QueryFlow::Connectors::NdjsonSink.new(out)
    # # rows_written = sink.write_stream(stream)
    # ```
    class NdjsonSink
      @io : IO?
      @store : IOStore::ObjectStore?
      @path : String?
      @compression : FileCompression

      # Creates an `NdjsonSink` writing to an open `@io` with optional `@compression`.
      def initialize(@io : IO, @compression : FileCompression = FileCompression::None)
      end

      # Creates an `NdjsonSink` writing to `@path` in `@store`, auto-detecting
      # compression from `@path` by default.
      def initialize(@store : IOStore::ObjectStore, @path : String, @compression : FileCompression = FileCompression::Auto)
      end

      # Drains `stream` into the configured target, releasing each `RecordBatch`
      # after serialization, and returns the total number of rows written.
      def write_stream(stream : RecordBatchStream) : Int64
        if io = @io
          NdjsonSink.write_stream(stream, io, compression: @compression)
        elsif (store = @store) && (path = @path)
          NdjsonSink.write_stream(stream, store, path, compression: @compression)
        else
          raise Error.new("NdjsonSink has no output target configured")
        end
      end

      # Drains `stream` and writes NDJSON lines directly to `io`, applying
      # compression resolved from `compression` and optional `path`. Returns total rows written.
      def self.write_stream(
        stream : RecordBatchStream,
        io : IO,
        compression : FileCompression = FileCompression::None,
        path : String = "",
      ) : Int64
        written = 0_i64
        CompressionIO.with_writer(io, path, compression) do |out_io|
          stream.each_batch do |batch|
            begin
              NdjsonCodec.write_batch(out_io, batch)
              written += batch.row_count
            ensure
              batch.release
            end
          end
        end
        written
      end

      # Drains `stream` and writes NDJSON output to `path` in `store`, applying
      # transparent compression resolved from `compression` and `path`. Returns total rows written.
      def self.write_stream(
        stream : RecordBatchStream,
        store : IOStore::ObjectStore,
        path : String,
        compression : FileCompression = FileCompression::Auto,
      ) : Int64
        written = 0_i64
        store.open_write(path) do |io|
          written = write_stream(stream, io, compression: compression, path: path)
        end
        written
      end
    end
  end
end
