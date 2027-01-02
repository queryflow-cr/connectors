require "queryflow-engine"
require "./compression"

module QueryFlow
  module Connectors
    # Shared zero-allocation ASCII numeric/boolean/temporal parsing & formatting helpers
    # used by both the fast byte-slice CSV scanner and the streaming NDJSON scanner.
    #
    # ```
    # days = QueryFlow::Connectors::FastParse.parse_date32_str("2025-01-15")
    # QueryFlow::Connectors::FastParse.format_date32(days) # => "2025-01-15"
    # ```
    module FastParse
      extend self

      # Exact IEEE-754 double powers of 10 (10^0 through 10^22 are all exact in Float64).
      POW10 = StaticArray[
        1.0e0, 1.0e1, 1.0e2, 1.0e3, 1.0e4, 1.0e5, 1.0e6, 1.0e7,
        1.0e8, 1.0e9, 1.0e10, 1.0e11, 1.0e12, 1.0e13, 1.0e14, 1.0e15,
        1.0e16, 1.0e17, 1.0e18, 1.0e19, 1.0e20, 1.0e21, 1.0e22,
      ]

      # Fast zero-allocation Int64 parser from raw ASCII bytes.
      # Falls back to `String#to_i64` for overflow/edge cases so error types remain identical.
      @[AlwaysInline]
      def parse_i64(ptr : Pointer(UInt8), len : Int32) : Int64
        if len > 0 && len <= 18
          i = 0
          neg = false
          b0 = ptr[0]
          if b0 == '-'.ord.to_u8
            neg = true
            i = 1
          elsif b0 == '+'.ord.to_u8
            i = 1
          end
          if i < len
            acc = 0_i64
            ok = true
            while i < len
              d = ptr[i].to_i32 - '0'.ord
              if d < 0 || d > 9
                ok = false
                break
              end
              acc = acc * 10_i64 + d.to_i64
              i += 1
            end
            return neg ? -acc : acc if ok
          end
        end
        String.new(ptr, len).to_i64
      end

      # Fast zero-allocation `UInt64` parser from raw ASCII bytes.
      # Falls back to `String#to_u64` for overflow/edge cases so error types remain identical.
      @[AlwaysInline]
      def parse_u64(ptr : Pointer(UInt8), len : Int32) : UInt64
        if len > 0 && len <= 19
          i = 0
          if ptr[0] == '+'.ord.to_u8
            i = 1
          end
          if i < len
            acc = 0_u64
            ok = true
            while i < len
              d = ptr[i].to_i32 - '0'.ord
              if d < 0 || d > 9
                ok = false
                break
              end
              acc = acc * 10_u64 + d.to_u64
              i += 1
            end
            return acc if ok
          end
        end
        String.new(ptr, len).to_u64
      end

      # Fast zero-allocation IEEE-754 Float64 parser for common decimal literals
      # (`[-+]?\d+(?:\.\d+)?` with <= 15 significant digits).
      @[AlwaysInline]
      def parse_f64(ptr : Pointer(UInt8), len : Int32) : Float64
        if len > 0 && len <= 18
          i = 0
          neg = false
          b0 = ptr[0]
          if b0 == '-'.ord.to_u8
            neg = true
            i = 1
          elsif b0 == '+'.ord.to_u8
            i = 1
          end
          if i < len
            mantissa = 0_u64
            digits = 0
            frac_digits = 0
            seen_dot = false
            ok = true
            while i < len
              b = ptr[i]
              if b >= '0'.ord.to_u8 && b <= '9'.ord.to_u8
                mantissa = mantissa * 10_u64 + (b - '0'.ord.to_u8).to_u64
                digits += 1
                frac_digits += 1 if seen_dot
                if digits > 15
                  ok = false
                  break
                end
              elsif b == '.'.ord.to_u8 && !seen_dot
                seen_dot = true
              else
                ok = false
                break
              end
              i += 1
            end
            if ok && digits > 0
              val = frac_digits == 0 ? mantissa.to_f64 : (mantissa.to_f64 / POW10[frac_digits])
              return neg ? -val : val
            end
          end
        end
        String.new(ptr, len).to_f64
      end

      # Fast ASCII case-insensitive boolean check (`"true"` / `"false"`).
      # Returns `true`, `false`, or `nil` if unrecognized.
      @[AlwaysInline]
      def parse_bool_strict?(ptr : Pointer(UInt8), len : Int32) : Bool?
        if len == 4
          if (ptr[0] | 0x20_u8) == 't'.ord.to_u8 &&
             (ptr[1] | 0x20_u8) == 'r'.ord.to_u8 &&
             (ptr[2] | 0x20_u8) == 'u'.ord.to_u8 &&
             (ptr[3] | 0x20_u8) == 'e'.ord.to_u8
            return true
          end
        elsif len == 5
          if (ptr[0] | 0x20_u8) == 'f'.ord.to_u8 &&
             (ptr[1] | 0x20_u8) == 'a'.ord.to_u8 &&
             (ptr[2] | 0x20_u8) == 'l'.ord.to_u8 &&
             (ptr[3] | 0x20_u8) == 's'.ord.to_u8 &&
             (ptr[4] | 0x20_u8) == 'e'.ord.to_u8
            return false
          end
        end
        nil
      end

      # Returns `true` if byte `b` is an ASCII whitespace character (`' '`, `'\t'`, `'\r'`, or `'\n'`).
      @[AlwaysInline]
      def ascii_space?(b : UInt8) : Bool
        b == ' '.ord.to_u8 || b == '\t'.ord.to_u8 || b == '\r'.ord.to_u8 || b == '\n'.ord.to_u8
      end

      # Proleptic Gregorian civil date -> days since Unix epoch (1970-01-01).
      def civil_to_days(y : Int32, m : Int32, d : Int32) : Int32
        yy = m <= 2 ? y - 1 : y
        era = (yy >= 0 ? yy : yy - 399) // 400
        yoe = yy - era * 400
        doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) // 5 + d - 1
        doe = yoe * 365 + yoe // 4 - yoe // 100 + doy
        era * 146_097 + doe - 719_468
      end

      # Days since Unix epoch (1970-01-01) -> `{year, month, day}`.
      def days_to_civil(z : Int32) : {Int32, Int32, Int32}
        zz = z + 719_468
        era = (zz >= 0 ? zz : zz - 146_096) // 146_097
        doe = zz - era * 146_097
        yoe = (doe - doe // 1460 + doe // 36_524 - doe // 146_096) // 365
        y = yoe + era * 400
        doy = doe - (365 * yoe + yoe // 4 - yoe // 100)
        mp = (5 * doy + 2) // 153
        d = doy - (153 * mp + 2) // 5 + 1
        m = mp + (mp < 10 ? 3 : -9)
        y += 1 if m <= 2
        {y, m, d}
      end

      # Parses ISO `YYYY-MM-DD` or integer day offset into `Date32` (`Int32` days since 1970-01-01).
      def parse_date32(ptr : Pointer(UInt8), len : Int32) : Int32
        if len == 10 && ptr[4] == '-'.ord.to_u8 && ptr[7] == '-'.ord.to_u8
          y = parse_fixed_digits(ptr, 4)
          m = parse_fixed_digits(ptr + 5, 2)
          d = parse_fixed_digits(ptr + 8, 2)
          if y && m && d && m >= 1 && m <= 12 && d >= 1 && d <= 31
            return civil_to_days(y, m, d)
          end
        end
        s = String.new(ptr, len)
        if raw = s.to_i32?
          return raw
        end
        raise CastError.new("Invalid Date32 value #{s.inspect} (expected YYYY-MM-DD or integer days)")
      end

      # Parses an ISO `YYYY-MM-DD` or integer-day `String` into `Date32` days since 1970-01-01.
      def parse_date32_str(s : String) : Int32
        slice = s.to_slice
        parse_date32(slice.to_unsafe, slice.size)
      end

      # Formats `Date32` days since 1970-01-01 as ISO `YYYY-MM-DD`.
      def format_date32(days : Int32, io : IO) : Nil
        y, m, d = days_to_civil(days)
        if y < 0
          io << '-'
          y = -y
        end
        io << '0' if y < 1000
        io << '0' if y < 100
        io << '0' if y < 10
        io << y << '-'
        io << '0' if m < 10
        io << m << '-'
        io << '0' if d < 10
        io << d
      end

      # Formats `Date32` days since 1970-01-01 as an ISO `YYYY-MM-DD` `String`.
      def format_date32(days : Int32) : String
        String.build(10) { |io| format_date32(days, io) }
      end

      # Parses an ISO-8601 / RFC-3339 timestamp string (or integer epoch value) into `Int64`
      # scaled to `dt.time_unit`.
      def parse_timestamp(ptr : Pointer(UInt8), len : Int32, dt : Arrow::DataType) : Int64
        s = String.new(ptr, len)
        parse_timestamp_str(s, dt)
      end

      # Parses an ISO-8601 / RFC-3339 timestamp `String` (or integer epoch string) into `Int64`
      # scaled to `dt.time_unit`.
      def parse_timestamp_str(s : String, dt : Arrow::DataType) : Int64
        if num = s.to_i64?
          return num
        end
        # Normalize space separator (`YYYY-MM-DD HH:MM:SS...`) and missing timezone (`Z`)
        norm = s
        if norm.bytesize >= 19 && norm.byte_at(10) == ' '.ord
          norm = String.build(norm.bytesize + 1) do |io|
            io.write(norm.to_slice[0, 10])
            io << 'T'
            io.write(norm.to_slice[11..])
          end
        end
        has_tz = norm.ends_with?('Z') || norm.ends_with?('z') ||
                 (norm.bytesize >= 6 && (norm[-6] == '+' || norm[-6] == '-') && norm[-3] == ':')
        norm = "#{norm}Z" unless has_tz
        t = begin
          Time.parse_rfc3339(norm)
        rescue ex : Time::Format::Error
          raise CastError.new("Invalid ISO-8601 Timestamp value #{s.inspect}: #{ex.message}")
        end
        case dt.time_unit
        when Arrow::TimeUnit::Second      then t.to_unix.to_i64
        when Arrow::TimeUnit::Millisecond then t.to_unix_ms.to_i64
        when Arrow::TimeUnit::Microsecond then (t.to_unix_ns // 1_000).to_i64
        else                                   t.to_unix_ns.to_i64
        end
      end

      # Formats a `Timestamp` value (`Int64` in `dt.time_unit`) as RFC-3339 / ISO-8601 UTC string.
      def format_timestamp(val : Int64, dt : Arrow::DataType, io : IO) : Nil
        sec, nsec = case dt.time_unit
                    when Arrow::TimeUnit::Second
                      {val, 0_i32}
                    when Arrow::TimeUnit::Millisecond
                      q = val.tdiv(1_000_i64)
                      r = val.remainder(1_000_i64)
                      if r < 0
                        q -= 1
                        r += 1_000_i64
                      end
                      {q, (r * 1_000_000_i64).to_i32}
                    when Arrow::TimeUnit::Microsecond
                      q = val.tdiv(1_000_000_i64)
                      r = val.remainder(1_000_000_i64)
                      if r < 0
                        q -= 1
                        r += 1_000_000_i64
                      end
                      {q, (r * 1_000_i64).to_i32}
                    else # Nanosecond
                      q = val.tdiv(1_000_000_000_i64)
                      r = val.remainder(1_000_000_000_i64)
                      if r < 0
                        q -= 1
                        r += 1_000_000_000_i64
                      end
                      {q, r.to_i32}
                    end
        t = Time.unix(sec)
        days = sec.tdiv(86_400_i64)
        rem_s = sec.remainder(86_400_i64)
        if rem_s < 0
          days -= 1
          rem_s += 86_400_i64
        end
        format_date32(days.to_i32, io)
        io << 'T'
        hh = (rem_s // 3600).to_i32
        mm = ((rem_s % 3600) // 60).to_i32
        ss = (rem_s % 60).to_i32
        io << '0' if hh < 10
        io << hh << ':'
        io << '0' if mm < 10
        io << mm << ':'
        io << '0' if ss < 10
        io << ss
        if nsec > 0
          io << '.'
          frac = String.build(9) do |fb|
            s9 = nsec.to_s.rjust(9, '0')
            fb << s9
          end.rstrip('0')
          io << frac
        end
        io << 'Z'
        _ = t
      end

      # Formats a `Timestamp` value (`Int64` in `dt.time_unit`) as an RFC-3339 / ISO-8601 UTC `String`.
      def format_timestamp(val : Int64, dt : Arrow::DataType) : String
        String.build(30) { |io| format_timestamp(val, dt, io) }
      end

      # Parses a `Duration` value (integer or unit-suffixed string like `100ms`, `2s`, `50us`, `500ns`)
      # scaled to `dt.time_unit`.
      def parse_duration(ptr : Pointer(UInt8), len : Int32, dt : Arrow::DataType) : Int64
        s = String.new(ptr, len)
        if num = s.to_i64?
          return num
        end
        # Support unit suffixes: ns, us/µs, ms, s
        ns_val : Int64 = if s.ends_with?("ns")
          s[0...-2].to_i64
        elsif s.ends_with?("us")
          s[0...-2].to_i64 * 1_000_i64
        elsif s.ends_with?("ms")
          s[0...-2].to_i64 * 1_000_000_i64
        elsif s.ends_with?("s")
          s[0...-1].to_i64 * 1_000_000_000_i64
        else
          raise CastError.new("Invalid Duration value #{s.inspect}")
        end
        case dt.time_unit
        when Arrow::TimeUnit::Second      then ns_val // 1_000_000_000_i64
        when Arrow::TimeUnit::Millisecond then ns_val // 1_000_000_i64
        when Arrow::TimeUnit::Microsecond then ns_val // 1_000_i64
        else                                   ns_val
        end
      end

      # Parses exactly `count` ASCII decimal digits from `ptr`, returning `nil` if
      # any byte is not `'0'..'9'`.
      @[AlwaysInline]
      private def parse_fixed_digits(ptr : Pointer(UInt8), count : Int32) : Int32?
        acc = 0
        count.times do |i|
          d = ptr[i].to_i32 - '0'.ord
          return nil if d < 0 || d > 9
          acc = acc * 10 + d
        end
        acc
      end
    end

    # Direct bit-packed columnar `Arrow::BooleanArray` builder avoiding intermediate `Array(Bool?)`.
    #
    # ```
    # builder = QueryFlow::Connectors::FastBooleanArrayBuilder.new(4, Arrow::MemoryPool.default)
    # builder.append(true)
    # builder.append_null
    # builder.append(false)
    # arr = builder.finish
    # arr.release
    # ```
    class FastBooleanArrayBuilder
      @val_buf : Arrow::AlignedBuffer?
      @val_cap_bits : Int32
      @validity : Arrow::ValidityBitmapBuilder
      @pool : Arrow::MemoryPool
      @length = 0

      # Allocates a bit-packed boolean builder pre-sized for `capacity` entries from `@pool`.
      def initialize(capacity : Int32, @pool : Arrow::MemoryPool)
        init_bits = Math.max(capacity, 64)
        words = Arrow::ValidityBitmap.words_for_bits(init_bits)
        @val_buf = Arrow::AlignedBuffer.allocate(words.to_i64 * 8_i64, pool: @pool, zero: true)
        @val_cap_bits = words * 64
        @validity = Arrow::ValidityBitmapBuilder.new(capacity, pool: @pool)
      end

      # Appends a non-null boolean `val` to the bit-packed value and validity buffers.
      @[AlwaysInline]
      def append(val : Bool) : Nil
        ensure_val_capacity(@length + 1)
        if val
          @val_buf.not_nil!.data_ptr[@length >> 3] |= (1_u8 << (@length & 7))
        end
        @validity.append(true)
        @length += 1
      end

      # Appends a NULL entry to the builder.
      @[AlwaysInline]
      def append_null : Nil
        ensure_val_capacity(@length + 1)
        @validity.append(false)
        @length += 1
      end

      # Finalizes the builder and transfers buffer ownership into a new `Arrow::BooleanArray`.
      def finish : Arrow::BooleanArray
        buf = @val_buf.not_nil!
        len = @length
        @val_buf = nil
        @length = 0
        @val_cap_bits = 0
        valid_bm = @validity.finish
        Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(buf, 0, len), valid_bm, len)
      end

      # Releases all allocated off-GC buffers if `#finish` was not called.
      def release : Nil
        if buf = @val_buf
          @val_buf = nil
          buf.release
        end
        @validity.release
      end

      # Grows the bit-packed value buffer to hold at least `needed_bits` entries,
      # preserving existing bits and releasing the old buffer.
      private def ensure_val_capacity(needed_bits : Int32) : Nil
        return if needed_bits <= @val_cap_bits
        new_bits = Math.max(needed_bits, @val_cap_bits * 2)
        words = Arrow::ValidityBitmap.words_for_bits(new_bits)
        new_buf = Arrow::AlignedBuffer.allocate(words.to_i64 * 8_i64, pool: @pool, zero: true)
        if old = @val_buf
          old_bytes = Arrow::ValidityBitmap.words_for_bits(@length) * 8
          new_buf.data_ptr.copy_from(old.data_ptr, old_bytes) if old_bytes > 0
          old.release
        end
        @val_buf = new_buf
        @val_cap_bits = words * 64
      end
    end
  end

  module IOFormat
    # Malformed CSV row handling mode.
    enum CsvMalformedMode : UInt8
      # Raise an error immediately when a malformed CSV record or cast failure is encountered.
      Error = 0
      # Atomically discard malformed CSV records and increment `FastCsvBatchStream#skipped_rows`.
      Skip = 1
    end

    # Extend `CsvOptions` (defined in `queryflow-engine`) cleanly with RFC 4180,
    # null-value, comment, skip-rows, malformed-row, and transparent compression options.
    #
    # ```
    # opts = QueryFlow::IOFormat::CsvOptions.new(
    #   delimiter: '\t',
    #   comment_char: '#',
    #   null_values: ["NA", "NULL"],
    #   malformed_mode: QueryFlow::IOFormat::CsvMalformedMode::Skip,
    #   compression: QueryFlow::IOFormat::FileCompression::Auto,
    # )
    # ```
    struct CsvOptions
      # Character used to quote CSV fields (default `'"'`).
      getter quote_char : Char = '"'
      # Optional escape character inside quoted fields (`nil` uses RFC 4180 doubled quotes).
      getter escape_char : Char? = nil
      # Optional leading character marking full-line comments to ignore.
      getter comment_char : Char? = nil
      # Unquoted string tokens treated as SQL `NULL` (e.g. `["NA", "\\N"]`).
      getter null_values : Array(String) = [] of String
      # Number of leading physical lines to skip before reading header/data rows.
      getter skip_rows : Int32 = 0
      # Policy for handling malformed records (`CsvMalformedMode::Error` or `CsvMalformedMode::Skip`).
      getter malformed_mode : CsvMalformedMode = CsvMalformedMode::Error
      # File compression codec (`FileCompression::Auto`, `None`, `Gzip`, or `Zstd`).
      getter compression : FileCompression = FileCompression::Auto

      # Creates a `CsvOptions` configuration with RFC 4180 quoting, null handling,
      # comment/skip-row rules, malformed-row policy, and transparent compression.
      def initialize(
        @has_header : Bool = true,
        @delimiter : Char = ',',
        @batch_size : Int32 = 8_192,
        @infer_rows : Int32 = 100,
        @quote_char : Char = '"',
        @escape_char : Char? = nil,
        @comment_char : Char? = nil,
        @null_values : Array(String) = [] of String,
        @skip_rows : Int32 = 0,
        @malformed_mode : CsvMalformedMode = CsvMalformedMode::Error,
        @compression : FileCompression = FileCompression::Auto,
      )
      end
    end

    # Extend `CsvLineParser` so schema inference handles transparent compression
    # (`.gz`/`.zst`), `skip_rows`, `comment_char`, custom `quote_char`/`escape_char`,
    # `null_values`, and RFC 4180 multiline quoted fields!
    module CsvLineParser
      # Reads one logical RFC-4180 CSV record from `io`, respecting multiline quoted fields.
      def read_record(
        io : IO,
        quote_char : Char = '"',
        escape_char : Char? = nil,
      ) : String?
        q_byte = quote_char.ord.to_u8
        e_byte = escape_char.try(&.ord.to_u8)
        buf = IO::Memory.new
        in_quotes = false
        got_any = false
        prev_was_escape = false

        while byte = io.read_byte
          got_any = true
          if in_quotes
            if prev_was_escape
              buf.write_byte(byte)
              prev_was_escape = false
            elsif e_byte && byte == e_byte && e_byte != q_byte
              buf.write_byte(byte)
              prev_was_escape = true
            elsif byte == q_byte
              buf.write_byte(byte)
              nxt = io.read_byte
              if nxt.nil?
                in_quotes = false
                break
              elsif nxt == q_byte
                buf.write_byte(nxt)
              else
                in_quotes = false
                if nxt == '\n'.ord.to_u8
                  break
                else
                  buf.write_byte(nxt)
                end
              end
            else
              buf.write_byte(byte)
            end
          else
            if byte == '\n'.ord.to_u8
              break
            elsif byte == q_byte
              in_quotes = true
              buf.write_byte(byte)
            else
              buf.write_byte(byte)
            end
          end
        end

        return nil unless got_any
        s = buf.to_slice
        s = s[0, s.size - 1] if s.size > 0 && s[s.size - 1] == '\r'.ord.to_u8
        String.new(s)
      end

      # Parses a single logical CSV `record` string into `{value, was_quoted}` tuples,
      # honoring custom `delimiter`, `quote_char`, and optional `escape_char`.
      #
      # ```
      # cells = QueryFlow::IOFormat::CsvLineParser.parse_record(%("hello, world","",42))
      # # => [{"hello, world", true}, {"", true}, {"42", false}]
      # ```
      def parse_record(
        record : String,
        delimiter : Char = ',',
        quote_char : Char = '"',
        escape_char : Char? = nil,
      ) : Array({String, Bool})
        fields = [] of {String, Bool}
        delim = delimiter.ord.to_u8
        q_byte = quote_char.ord.to_u8
        e_byte = escape_char.try(&.ord.to_u8)
        bytes = record.to_slice
        len = bytes.size
        len -= 1 if len > 0 && bytes[len - 1] == '\r'.ord.to_u8

        pos = 0
        loop do
          if pos < len && bytes[pos] == q_byte
            pos += 1
            buf = IO::Memory.new
            closed = false
            while pos < len
              b = bytes[pos]
              if e_byte && b == e_byte && e_byte != q_byte
                if pos + 1 < len
                  buf.write_byte(bytes[pos + 1])
                  pos += 2
                else
                  raise Error.new("Unterminated escape in quoted CSV field")
                end
              elsif b == q_byte
                if pos + 1 < len && bytes[pos + 1] == q_byte
                  buf.write_byte(q_byte)
                  pos += 2
                else
                  pos += 1
                  closed = true
                  break
                end
              else
                buf.write_byte(b)
                pos += 1
              end
            end
            raise Error.new("Unterminated quoted CSV field") unless closed
            while pos < len && bytes[pos] != delim
              b = bytes[pos]
              unless b == ' '.ord.to_u8 || b == '\t'.ord.to_u8
                raise Error.new("Unexpected trailing character #{b.chr.inspect} after closing quote in CSV field")
              end
              pos += 1
            end
            fields << {buf.to_s, true}
          else
            start = pos
            while pos < len && bytes[pos] != delim
              pos += 1
            end
            fields << {String.new(bytes[start, pos - start]), false}
          end

          if pos < len && bytes[pos] == delim
            pos += 1
            if pos == len
              fields << {"", false}
              break
            end
          else
            break
          end
        end

        fields
      end

      # Infers an `Arrow::Schema` from up to `options.infer_rows` logical records of
      # `path` in `store`, supporting transparent Gzip/Zstd decompression, `skip_rows`,
      # `comment_char`, `null_values`, and RFC 4180 multiline quoted fields.
      def infer_schema(
        store : IOStore::ObjectStore,
        path : String,
        options : CsvOptions,
      ) : Arrow::Schema
        headers = [] of String
        sample_rows = [] of Array({String, Bool})
        comment_byte = options.comment_char.try(&.ord.to_u8)
        null_vals = options.null_values

        Connectors::CompressionIO.with_reader(store, path, options.compression) do |io|
          # Skip leading physical lines if configured
          options.skip_rows.times do
            break unless io.gets
          end

          first_rec : String? = nil
          while rec = read_record(io, options.quote_char, options.escape_char)
            next if rec.strip.empty?
            next if comment_byte && rec.bytesize > 0 && rec.byte_at(0) == comment_byte
            first_rec = rec
            break
          end
          return Arrow::Schema.new([] of Arrow::Field) unless first_rec

          first_cells = parse_record(first_rec, options.delimiter, options.quote_char, options.escape_char)
          if options.has_header?
            headers = first_cells.map(&.[0])
          else
            headers = Array(String).new(first_cells.size) { |idx| "col_#{idx}" }
            sample_rows << first_cells
          end

          while sample_rows.size < options.infer_rows
            rec = read_record(io, options.quote_char, options.escape_char)
            break unless rec
            next if rec.strip.empty?
            next if comment_byte && rec.bytesize > 0 && rec.byte_at(0) == comment_byte
            begin
              sample_rows << parse_record(rec, options.delimiter, options.quote_char, options.escape_char)
            rescue ex
              raise ex unless options.malformed_mode.skip?
            end
          end
        end

        fields = Array(Arrow::Field).new(headers.size) do |col_idx|
          dt = infer_column_type_v2(sample_rows, col_idx, null_vals)
          Arrow::Field.new(headers[col_idx], dt, nullable: true)
        end
        Arrow::Schema.new(fields)
      end

      # Infers an `Arrow::DataType` for column `col_idx` from sample `{value, was_quoted}`
      # rows, treating unquoted empty cells or `null_vals` as NULL and quoted `""` as `Utf8View`.
      private def infer_column_type_v2(
        rows : Array(Array({String, Bool})),
        col_idx : Int32,
        null_vals : Array(String),
      ) : Arrow::DataType
        saw_value = false
        all_bool = true
        all_int = true
        all_float = true

        rows.each do |row|
          next if col_idx >= row.size
          raw_cell, was_quoted = row[col_idx]
          if !was_quoted && (raw_cell.empty? || null_vals.includes?(raw_cell))
            next
          end
          if was_quoted && raw_cell.empty?
            # Quoted empty string is explicitly a string value
            return Arrow::DataType.utf8_view
          end
          cell = raw_cell.strip
          next if cell.empty?
          saw_value = true

          low = cell.downcase
          all_bool = false unless low == "true" || low == "false"
          all_int = false unless cell.to_i64?
          all_float = false unless cell.to_f64?
        end

        return Arrow::DataType.utf8_view unless saw_value
        return Arrow::DataType.boolean if all_bool
        return Arrow::DataType.int64 if all_int
        return Arrow::DataType.float64 if all_float
        Arrow::DataType.utf8_view
      end
    end

    # Fast zero-allocation pull-based byte-slice CSV batch stream with full RFC 4180
    # multiline quoted field support, quoted `""` vs unquoted NULL distinction,
    # configurable quote/escape/comment/null_values/skip_rows/malformed_mode,
    # transparent Gzip/Zstd decompression, and full numeric/temporal type coverage.
    #
    # ```
    # store = QueryFlow::IOStore::InMemoryObjectStore.new
    # store.put("items.csv", "id,name\n1,apple\n2,pear\n".to_slice)
    # opts = QueryFlow::IOFormat::CsvOptions.new
    # schema = QueryFlow::IOFormat::CsvLineParser.infer_schema(store, "items.csv", opts)
    # stream = QueryFlow::IOFormat::FastCsvBatchStream.new(
    #   store, "items.csv", schema, schema, opts, nil, nil,
    #   Arrow::MemoryPool.default, QueryFlow::CancellationToken.new
    # )
    # stream.close
    # ```
    class FastCsvBatchStream < RecordBatchStream
      # Output Arrow schema of emitted batches.
      getter schema : Arrow::Schema
      # Count of malformed rows skipped when `CsvOptions#malformed_mode` is `CsvMalformedMode::Skip`.
      getter skipped_rows : Int64 = 0_i64

      # Column kind tag hoisted once per stream to avoid per-cell type dispatch.
      private enum ColKind : UInt8
        # Signed 8-bit integer column.
        Int8
        # Signed 16-bit integer column.
        Int16
        # Signed 32-bit integer column.
        Int32
        # Signed 64-bit integer column.
        Int64
        # Unsigned 8-bit integer column.
        Uint8
        # Unsigned 16-bit integer column.
        Uint16
        # Unsigned 32-bit integer column.
        Uint32
        # Unsigned 64-bit integer column.
        Uint64
        # 32-bit IEEE 754 floating-point column.
        Float32
        # 64-bit IEEE 754 floating-point column.
        Float64
        # Bit-packed boolean column.
        Boolean
        # Variable-length UTF-8 string view column.
        Utf8View
        # 32-bit days-since-epoch date column.
        Date32
        # 64-bit epoch timestamp column.
        Timestamp
        # 64-bit duration interval column.
        Duration
      end

      @io : IO?
      @slice : Bytes = Bytes.empty
      @pos : Int32 = 0
      @is_memory : Bool = false
      @eof : Bool = false
      @read_buf : Bytes = Bytes.empty
      @buf_start : Int32 = 0
      @buf_end : Int32 = 0

      @col_map : Array(Int32) # src_col -> out_idx (-1 if not projected)
      @col_kinds : Array(ColKind)
      @col_types : Array(Arrow::DataType)
      @num_out_cols : Int32
      @max_src_col : Int32
      @delim : UInt8
      @quote : UInt8
      @escape : UInt8?
      @comment : UInt8?
      @null_values : Array(Bytes)
      @malformed_mode : CsvMalformedMode
      @batch_size : Int32
      @fetch : Int64?
      @pool : Arrow::MemoryPool
      @cancel : CancellationToken
      @emitted : Int64 = 0_i64
      @wm_sent : Bool = false
      @closed : Bool = false
      @unescape_buf = IO::Memory.new(256)

      # Opens `path` from `store` and initializes a streaming byte-slice CSV reader
      # producing batches matching `@schema` (projected from `full_schema` via `projection`).
      def initialize(
        store : IOStore::ObjectStore,
        path : String,
        full_schema : Arrow::Schema,
        @schema : Arrow::Schema,
        options : CsvOptions,
        projection : Array(Int32)?,
        @fetch : Int64?,
        @pool : Arrow::MemoryPool,
        @cancel : CancellationToken,
      )
        @delim = options.delimiter.ord.to_u8
        @quote = options.quote_char.ord.to_u8
        @escape = options.escape_char.try(&.ord.to_u8)
        @comment = options.comment_char.try(&.ord.to_u8)
        @null_values = options.null_values.map(&.to_slice)
        @malformed_mode = options.malformed_mode
        @batch_size = options.batch_size
        col_indices = projection || Array(Int32).new(full_schema.size) { |i| i }
        @num_out_cols = @schema.size

        max_src = -1
        col_indices.each { |c| max_src = c if c > max_src }
        @max_src_col = max_src

        @col_map = Array(Int32).new(max_src + 1, -1)
        col_indices.each_with_index { |src_col, out_idx| @col_map[src_col] = out_idx }

        @col_types = Array(Arrow::DataType).new(@num_out_cols) { |i| @schema[i].data_type }
        @col_kinds = Array(ColKind).new(@num_out_cols) do |i|
          dt = @col_types[i]
          case dt.kind
          when .int8?      then ColKind::Int8
          when .int16?     then ColKind::Int16
          when .int32?     then ColKind::Int32
          when .int64?     then ColKind::Int64
          when .uint8?     then ColKind::Uint8
          when .uint16?    then ColKind::Uint16
          when .uint32?    then ColKind::Uint32
          when .uint64?    then ColKind::Uint64
          when .float32?   then ColKind::Float32
          when .float64?   then ColKind::Float64
          when .boolean?   then ColKind::Boolean
          when .utf8_view? then ColKind::Utf8View
          when .date32?    then ColKind::Date32
          when .timestamp? then ColKind::Timestamp
          when .duration?  then ColKind::Duration
          else
            raise UnsupportedError.new("CSV reader does not support #{dt}")
          end
        end

        io = Connectors::CompressionIO.open_read_io(store, path, options.compression)
        @io = io
        if io.is_a?(IO::Memory)
          @is_memory = true
          @slice = io.to_slice
          @pos = io.pos.to_i32
          @eof = @pos >= @slice.size
        else
          @is_memory = false
          @read_buf = Bytes.new(262_144)
          @buf_start = 0
          @buf_end = 0
          refill_buffer
        end

        # Skip configured leading physical lines
        options.skip_rows.times do
          break if @eof
          skip_one_physical_line
        end

        # Skip comment/blank lines before header, then skip header record (multiline-aware!)
        if options.has_header? && !@eof
          loop do
            rec = next_record_slice
            break unless rec
            rptr, rlen = rec
            next if rlen == 0 || line_blank?(rptr, rlen)
            next if is_comment?(rptr, rlen)
            break
          end
        end
      end

      # Pulls the next parsed `Arrow::RecordBatch` of up to `@batch_size` (or
      # remaining `@fetch`) rows, emitting `Watermark::MAX` and `EndOfStream` at EOF.
      def next_message : StreamMessage
        return EndOfStream.new if @closed
        if @cancel.cancelled?
          close
          return EndOfStream.new
        end

        if (f = @fetch) && @emitted >= f
          return finish_stream
        end
        if @eof
          return finish_stream
        end

        max_rows = @batch_size
        if f = @fetch
          rem = (f - @emitted).to_i32
          max_rows = rem if rem < max_rows
        end
        return finish_stream if max_rows <= 0

        batch = read_next_batch(max_rows)
        if batch.nil?
          return finish_stream
        end

        @emitted += batch.row_count.to_i64
        batch
      end

      # Closes the stream and its underlying decompressed `IO`.
      def close : Nil
        return if @closed
        @closed = true
        if io = @io
          @io = nil
          io.close rescue nil
        end
      end

      # Emits `Watermark::MAX` once at EOF before closing and returning `EndOfStream`.
      private def finish_stream : StreamMessage
        unless @wm_sent
          @wm_sent = true
          return Watermark::MAX
        end
        close
        EndOfStream.new
      end

      # Compacts unread bytes to the start of `@read_buf`, doubles the buffer if
      # full, and reads the next chunk from `@io`.
      private def refill_buffer : Nil
        io = @io
        unless io
          @eof = true
          return
        end
        rem = @buf_end - @buf_start
        if rem > 0 && @buf_start > 0
          @read_buf.to_unsafe.move_from(@read_buf.to_unsafe + @buf_start, rem)
        end
        @buf_start = 0
        @buf_end = rem

        if @buf_end == @read_buf.size
          new_buf = Bytes.new(@read_buf.size * 2)
          new_buf.to_unsafe.copy_from(@read_buf.to_unsafe, @buf_end)
          @read_buf = new_buf
        end

        n = io.read(@read_buf[@buf_end..])
        if n == 0
          @eof = true if @buf_end == 0
        else
          @buf_end += n
        end
      end

      # Advances past a single raw newline-terminated physical line (used for `skip_rows`).
      private def skip_one_physical_line : Nil
        if @is_memory
          total = @slice.size
          return if @pos >= total
          ptr = @slice.to_unsafe
          nl = LibC.memchr((ptr + @pos).as(Void*), '\n'.ord, (total - @pos).to_u64)
          if nl.null?
            @pos = total
            @eof = true
          else
            @pos = (nl.as(Pointer(UInt8)) - ptr).to_i32 + 1
            @eof = true if @pos >= total
          end
        else
          loop do
            avail = @buf_end - @buf_start
            if avail > 0
              ptr = @read_buf.to_unsafe + @buf_start
              nl = LibC.memchr(ptr.as(Void*), '\n'.ord, avail.to_u64)
              unless nl.null?
                @buf_start += (nl.as(Pointer(UInt8)) - ptr).to_i32 + 1
                return
              end
              @buf_start = @buf_end
            end
            prev_end = @buf_end
            refill_buffer
            if @buf_end == prev_end
              @eof = true
              return
            end
          end
        end
      end

      # Scans one logical RFC-4180 CSV record from the underlying slice/buffer,
      # honoring multiline quoted fields so embedded `\n` inside quotes does NOT
      # split a record. Uses a fast `memchr` path when no quote byte appears in the line.
      private def next_record_slice : {Pointer(UInt8), Int32}?
        q = @quote
        esc = @escape
        if @is_memory
          total = @slice.size
          return nil if @pos >= total
          ptr = @slice.to_unsafe
          start = @pos

          # Fast path: find next '\n', check if quote byte occurs before it
          nl = LibC.memchr((ptr + start).as(Void*), '\n'.ord, (total - start).to_u64)
          first_end = nl.null? ? total : (nl.as(Pointer(UInt8)) - ptr).to_i32
          first_q = LibC.memchr((ptr + start).as(Void*), q.to_i32, (first_end - start).to_u64)
          if first_q.null?
            # No quotes on this line: single-line fast path!
            @pos = nl.null? ? total : (first_end + 1)
            @eof = true if @pos >= total
            rec_end = first_end
            rec_end -= 1 if rec_end > start && ptr[rec_end - 1] == '\r'.ord.to_u8
            return {ptr + start, rec_end - start}
          end

          # Quote-aware multiline scan
          i = start
          in_quotes = false
          while i < total
            b = ptr[i]
            if in_quotes
              if esc && b == esc && esc != q
                i += 2
              elsif b == q
                if i + 1 < total && ptr[i + 1] == q
                  i += 2
                else
                  in_quotes = false
                  i += 1
                end
              else
                i += 1
              end
            else
              if b == '\n'.ord.to_u8
                rec_end = i
                @pos = i + 1
                @eof = true if @pos >= total
                rec_end -= 1 if rec_end > start && ptr[rec_end - 1] == '\r'.ord.to_u8
                return {ptr + start, rec_end - start}
              elsif b == q
                in_quotes = true
                i += 1
              else
                i += 1
              end
            end
          end

          rec_end = total
          @pos = total
          @eof = true
          rec_end -= 1 if !in_quotes && rec_end > start && ptr[rec_end - 1] == '\r'.ord.to_u8
          {ptr + start, rec_end - start}
        else
          scan_off = 0
          in_quotes = false
          pending_esc = false
          pending_quote = false

          loop do
            avail = @buf_end - @buf_start
            if avail > 0
              ptr = @read_buf.to_unsafe + @buf_start

              # Fast path at start of record when no quote appears before '\n'
              if scan_off == 0 && !in_quotes
                nl = LibC.memchr(ptr.as(Void*), '\n'.ord, avail.to_u64)
                unless nl.null?
                  line_len = (nl.as(Pointer(UInt8)) - ptr).to_i32
                  if LibC.memchr(ptr.as(Void*), q.to_i32, line_len.to_u64).null?
                    @buf_start += line_len + 1
                    line_len -= 1 if line_len > 0 && ptr[line_len - 1] == '\r'.ord.to_u8
                    return {ptr, line_len}
                  end
                end
              end

              i = scan_off
              while i < avail
                b = ptr[i]
                if pending_esc
                  pending_esc = false
                  i += 1
                  next
                end
                if pending_quote
                  pending_quote = false
                  if b == q
                    # Doubled quote inside quoted field
                    i += 1
                    next
                  else
                    in_quotes = false
                    # Re-process `b` outside quotes
                  end
                end

                if in_quotes
                  if esc && b == esc && esc != q
                    if i + 1 < avail
                      i += 2
                    else
                      pending_esc = true
                      i += 1
                    end
                  elsif b == q
                    if i + 1 < avail
                      if ptr[i + 1] == q
                        i += 2
                      else
                        in_quotes = false
                        i += 1
                      end
                    else
                      pending_quote = true
                      i += 1
                    end
                  else
                    i += 1
                  end
                else
                  if b == '\n'.ord.to_u8
                    rec_len = i
                    @buf_start += rec_len + 1
                    rec_len -= 1 if rec_len > 0 && ptr[rec_len - 1] == '\r'.ord.to_u8
                    return {ptr, rec_len}
                  elsif b == q
                    in_quotes = true
                    i += 1
                  else
                    i += 1
                  end
                end
              end
              scan_off = avail
            end

            prev_avail = @buf_end - @buf_start
            refill_buffer
            if (@buf_end - @buf_start) == prev_avail
              rem = @buf_end - @buf_start
              if rem > 0
                ptr = @read_buf.to_unsafe + @buf_start
                @buf_start = @buf_end
                @eof = true
                rem -= 1 if !in_quotes && rem > 0 && ptr[rem - 1] == '\r'.ord.to_u8
                return {ptr, rem}
              end
              @eof = true
              return nil
            end
          end
        end
      end

      # Returns `true` if every byte in `[ptr, ptr + len)` is ASCII whitespace.
      @[AlwaysInline]
      private def line_blank?(ptr : Pointer(UInt8), len : Int32) : Bool
        i = 0
        while i < len
          return false unless Connectors::FastParse.ascii_space?(ptr[i])
          i += 1
        end
        true
      end

      # Returns `true` if a comment prefix character is configured and matches `ptr[0]`.
      @[AlwaysInline]
      private def is_comment?(ptr : Pointer(UInt8), len : Int32) : Bool
        c = @comment
        return false unless c && len > 0
        ptr[0] == c
      end

      # Returns `true` if `[ptr, ptr + len)` exactly equals any configured `null_values` token.
      @[AlwaysInline]
      private def matches_null_value?(ptr : Pointer(UInt8), len : Int32) : Bool
        return false if @null_values.empty?
        @null_values.each do |nv|
          if nv.size == len && (len == 0 || LibC.memcmp(nv.to_unsafe.as(Void*), ptr.as(Void*), len.to_u64) == 0)
            return true
          end
        end
        false
      end

      # Union of all concrete off-GC column builders used during batch construction.
      private alias AnyBuilder = Arrow::PrimitiveArrayBuilder(Int8) |
                                 Arrow::PrimitiveArrayBuilder(Int16) |
                                 Arrow::PrimitiveArrayBuilder(Int32) |
                                 Arrow::PrimitiveArrayBuilder(Int64) |
                                 Arrow::PrimitiveArrayBuilder(UInt8) |
                                 Arrow::PrimitiveArrayBuilder(UInt16) |
                                 Arrow::PrimitiveArrayBuilder(UInt32) |
                                 Arrow::PrimitiveArrayBuilder(UInt64) |
                                 Arrow::PrimitiveArrayBuilder(Float32) |
                                 Arrow::PrimitiveArrayBuilder(Float64) |
                                 Connectors::FastBooleanArrayBuilder |
                                 Arrow::Utf8ViewArrayBuilder

      # Staged row slot for atomic row validation in `CsvMalformedMode::Skip` mode.
      private struct StagedField
        # Whether this projected column was present in the current CSV record.
        property present : Bool = false
        # Whether the raw field was enclosed in quote characters.
        property quoted : Bool = false
        # Pointer to the field's unescaped bytes (either in-place or inside `owned`).
        property ptr : Pointer(UInt8) = Pointer(UInt8).null
        # Byte length of the field value at `ptr`.
        property len : Int32 = 0
        # Owned byte copy used when unescaping quoted fields.
        property owned : Bytes = Bytes.empty
      end

      # Reads and parses up to `max_rows` logical CSV records into a single
      # `Arrow::RecordBatch`, returning `nil` if no data rows remain.
      private def read_next_batch(max_rows : Int32) : Arrow::RecordBatch?
        init_cap = Math.min(max_rows, 8_192)
        builders = Array(AnyBuilder).new(@num_out_cols)
        begin
          @num_out_cols.times do |i|
            dt = @col_types[i]
            case @col_kinds[i]
            when .int8?
              builders << Arrow::PrimitiveArrayBuilder(Int8).new(init_cap, pool: @pool, data_type: dt)
            when .int16?
              builders << Arrow::PrimitiveArrayBuilder(Int16).new(init_cap, pool: @pool, data_type: dt)
            when .int32?, .date32?
              builders << Arrow::PrimitiveArrayBuilder(Int32).new(init_cap, pool: @pool, data_type: dt)
            when .int64?, .timestamp?, .duration?
              builders << Arrow::PrimitiveArrayBuilder(Int64).new(init_cap, pool: @pool, data_type: dt)
            when .uint8?
              builders << Arrow::PrimitiveArrayBuilder(UInt8).new(init_cap, pool: @pool, data_type: dt)
            when .uint16?
              builders << Arrow::PrimitiveArrayBuilder(UInt16).new(init_cap, pool: @pool, data_type: dt)
            when .uint32?
              builders << Arrow::PrimitiveArrayBuilder(UInt32).new(init_cap, pool: @pool, data_type: dt)
            when .uint64?
              builders << Arrow::PrimitiveArrayBuilder(UInt64).new(init_cap, pool: @pool, data_type: dt)
            when .float32?
              builders << Arrow::PrimitiveArrayBuilder(Float32).new(init_cap, pool: @pool, data_type: dt)
            when .float64?
              builders << Arrow::PrimitiveArrayBuilder(Float64).new(init_cap, pool: @pool, data_type: dt)
            when .boolean?
              builders << Connectors::FastBooleanArrayBuilder.new(init_cap, @pool)
            when .utf8_view?
              builders << Arrow::Utf8ViewArrayBuilder.new(init_cap, pool: @pool)
            end
          end

          row_count = 0
          delim = @delim
          quote = @quote
          esc = @escape
          col_map = @col_map
          max_src = @max_src_col
          num_out = @num_out_cols
          col_kinds = @col_kinds
          col_types = @col_types
          skip_mode = @malformed_mode.skip?
          seen = Array(Bool).new(num_out, false)
          staged = skip_mode ? Array(StagedField).new(num_out) { StagedField.new } : [] of StagedField

          # Scratch parsed slots used only in skip mode so a bad column never corrupts earlier builders
          row_valid = skip_mode ? Array(Bool).new(num_out, false) : [] of Bool
          row_i64 = skip_mode ? Array(Int64).new(num_out, 0_i64) : [] of Int64
          row_u64 = skip_mode ? Array(UInt64).new(num_out, 0_u64) : [] of UInt64
          row_f64 = skip_mode ? Array(Float64).new(num_out, 0.0) : [] of Float64
          row_bool = skip_mode ? Array(Bool).new(num_out, false) : [] of Bool

          while row_count < max_rows
            rec_info = next_record_slice
            break unless rec_info
            line_ptr, line_len = rec_info
            next if line_len == 0 || line_blank?(line_ptr, line_len)
            next if is_comment?(line_ptr, line_len)

            if skip_mode
              # Atomic parse & validate into scratch buffers; skip entire row on any parse/cast error
              ok = parse_row_staged(
                line_ptr, line_len, delim, quote, esc, col_map, max_src, num_out,
                col_kinds, col_types, staged, row_valid, row_i64, row_u64, row_f64, row_bool, builders
              )
              if ok
                row_count += 1
              else
                @skipped_rows += 1_i64
              end
              next
            end

            seen.fill(false)
            pos = 0
            src_col = 0

            loop do
              out_idx = src_col <= max_src ? col_map[src_col] : -1

              if pos < line_len && line_ptr[pos] == quote
                # Quoted RFC-4180 field
                pos += 1
                @unescape_buf.clear
                closed = false
                while pos < line_len
                  b = line_ptr[pos]
                  if esc && b == esc && esc != quote
                    if pos + 1 < line_len
                      @unescape_buf.write_byte(line_ptr[pos + 1]) if out_idx >= 0
                      pos += 2
                    else
                      raise Error.new("Unterminated escape in quoted CSV field")
                    end
                  elsif b == quote
                    if pos + 1 < line_len && line_ptr[pos + 1] == quote
                      @unescape_buf.write_byte(quote) if out_idx >= 0
                      pos += 2
                    else
                      pos += 1
                      closed = true
                      break
                    end
                  else
                    @unescape_buf.write_byte(b) if out_idx >= 0
                    pos += 1
                  end
                end
                raise Error.new("Unterminated quoted CSV field") unless closed

                # Verify only whitespace between closing quote and delimiter/EOL
                while pos < line_len && line_ptr[pos] != delim
                  b = line_ptr[pos]
                  unless b == ' '.ord.to_u8 || b == '\t'.ord.to_u8
                    raise Error.new("Unexpected trailing character #{b.chr.inspect} after closing quote in CSV field")
                  end
                  pos += 1
                end

                if out_idx >= 0
                  slice = @unescape_buf.to_slice
                  append_field(builders[out_idx], col_kinds[out_idx], col_types[out_idx], slice.to_unsafe, slice.size, was_quoted: true)
                  seen[out_idx] = true
                end
              else
                # Unquoted fast path: scan directly to delimiter or EOL
                start = pos
                while pos < line_len && line_ptr[pos] != delim
                  pos += 1
                end
                if out_idx >= 0
                  append_field(builders[out_idx], col_kinds[out_idx], col_types[out_idx], line_ptr + start, pos - start, was_quoted: false)
                  seen[out_idx] = true
                end
              end

              src_col += 1
              if pos < line_len && line_ptr[pos] == delim
                pos += 1
                if pos == line_len
                  if src_col <= max_src
                    o2 = col_map[src_col]
                    if o2 >= 0
                      append_null(builders[o2])
                      seen[o2] = true
                    end
                  end
                  break
                end
              else
                break
              end
            end

            num_out.times do |oi|
              append_null(builders[oi]) unless seen[oi]
            end

            row_count += 1
          end

          if row_count == 0
            builders.each(&.release)
            return nil
          end

          cols = Array(Arrow::ColumnArray).new(num_out)
          begin
            builders.each do |b|
              cols << b.finish
            end
            Arrow::RecordBatch.new(@schema, cols, row_count, nil)
          rescue ex
            cols.each(&.release)
            raise ex
          end
        rescue ex
          builders.each(&.release)
          raise ex
        end
      end

      # Atomically parses, validates, and commits a single CSV record in
      # `CsvMalformedMode::Skip` mode, returning `false` without mutating any
      # builder if any field fails to parse or cast.
      private def parse_row_staged(
        line_ptr : Pointer(UInt8),
        line_len : Int32,
        delim : UInt8,
        quote : UInt8,
        esc : UInt8?,
        col_map : Array(Int32),
        max_src : Int32,
        num_out : Int32,
        col_kinds : Array(ColKind),
        col_types : Array(Arrow::DataType),
        staged : Array(StagedField),
        row_valid : Array(Bool),
        row_i64 : Array(Int64),
        row_u64 : Array(UInt64),
        row_f64 : Array(Float64),
        row_bool : Array(Bool),
        builders : Array(AnyBuilder),
      ) : Bool
        num_out.times do |i|
          sf = StagedField.new
          staged[i] = sf
          row_valid[i] = false
        end

        pos = 0
        src_col = 0
        loop do
          out_idx = src_col <= max_src ? col_map[src_col] : -1
          if pos < line_len && line_ptr[pos] == quote
            pos += 1
            @unescape_buf.clear
            closed = false
            while pos < line_len
              b = line_ptr[pos]
              if esc && b == esc && esc != quote
                if pos + 1 < line_len
                  @unescape_buf.write_byte(line_ptr[pos + 1]) if out_idx >= 0
                  pos += 2
                else
                  return false
                end
              elsif b == quote
                if pos + 1 < line_len && line_ptr[pos + 1] == quote
                  @unescape_buf.write_byte(quote) if out_idx >= 0
                  pos += 2
                else
                  pos += 1
                  closed = true
                  break
                end
              else
                @unescape_buf.write_byte(b) if out_idx >= 0
                pos += 1
              end
            end
            return false unless closed
            while pos < line_len && line_ptr[pos] != delim
              b = line_ptr[pos]
              return false unless b == ' '.ord.to_u8 || b == '\t'.ord.to_u8
              pos += 1
            end
            if out_idx >= 0
              sl = @unescape_buf.to_slice
              owned = Bytes.new(sl.size)
              sl.copy_to(owned) unless sl.empty?
              sf = StagedField.new
              sf.present = true
              sf.quoted = true
              sf.owned = owned
              sf.ptr = owned.to_unsafe
              sf.len = owned.size
              staged[out_idx] = sf
            end
          else
            start = pos
            while pos < line_len && line_ptr[pos] != delim
              pos += 1
            end
            if out_idx >= 0
              sf = StagedField.new
              sf.present = true
              sf.quoted = false
              sf.ptr = line_ptr + start
              sf.len = pos - start
              staged[out_idx] = sf
            end
          end

          src_col += 1
          if pos < line_len && line_ptr[pos] == delim
            pos += 1
            break if pos == line_len
          else
            break
          end
        end

        # Validate & parse all projected columns before mutating any builder
        begin
          num_out.times do |oi|
            sf = staged[oi]
            next unless sf.present
            ptr = sf.ptr
            len = sf.len
            quoted = sf.quoted
            kind = col_kinds[oi]
            dt = col_types[oi]

            if kind.utf8_view?
              if !quoted && (len == 0 || matches_null_value?(ptr, len))
                row_valid[oi] = false
              else
                row_valid[oi] = true
              end
              next
            end

            s, l = trim_ascii(ptr, len)
            if l == 0 || (!quoted && matches_null_value?(s, l))
              row_valid[oi] = false
              next
            end

            case kind
            when .int8?
              v = Connectors::FastParse.parse_i64(s, l)
              v.to_i8 # range check
              row_i64[oi] = v
            when .int16?
              v = Connectors::FastParse.parse_i64(s, l)
              v.to_i16
              row_i64[oi] = v
            when .int32?
              v = Connectors::FastParse.parse_i64(s, l)
              v.to_i32
              row_i64[oi] = v
            when .int64?
              row_i64[oi] = Connectors::FastParse.parse_i64(s, l)
            when .uint8?
              v = Connectors::FastParse.parse_u64(s, l)
              v.to_u8
              row_u64[oi] = v
            when .uint16?
              v = Connectors::FastParse.parse_u64(s, l)
              v.to_u16
              row_u64[oi] = v
            when .uint32?
              v = Connectors::FastParse.parse_u64(s, l)
              v.to_u32
              row_u64[oi] = v
            when .uint64?
              row_u64[oi] = Connectors::FastParse.parse_u64(s, l)
            when .float32?, .float64?
              row_f64[oi] = Connectors::FastParse.parse_f64(s, l)
            when .boolean?
              parsed = Connectors::FastParse.parse_bool_strict?(s, l)
              return false if parsed.nil?
              row_bool[oi] = parsed
            when .date32?
              row_i64[oi] = Connectors::FastParse.parse_date32(s, l).to_i64
            when .timestamp?
              row_i64[oi] = Connectors::FastParse.parse_timestamp(s, l, dt)
            when .duration?
              row_i64[oi] = Connectors::FastParse.parse_duration(s, l, dt)
            end
            row_valid[oi] = true
          end
        rescue
          return false
        end

        # All columns validated: commit atomically into builders!
        num_out.times do |oi|
          b = builders[oi]
          unless row_valid[oi]
            append_null(b)
            next
          end
          case col_kinds[oi]
          when .int8?  then b.unsafe_as(Arrow::PrimitiveArrayBuilder(Int8)).append(row_i64[oi].to_i8)
          when .int16? then b.unsafe_as(Arrow::PrimitiveArrayBuilder(Int16)).append(row_i64[oi].to_i16)
          when .int32?, .date32?
            b.unsafe_as(Arrow::PrimitiveArrayBuilder(Int32)).append(row_i64[oi].to_i32)
          when .int64?, .timestamp?, .duration?
            b.unsafe_as(Arrow::PrimitiveArrayBuilder(Int64)).append(row_i64[oi])
          when .uint8?   then b.unsafe_as(Arrow::PrimitiveArrayBuilder(UInt8)).append(row_u64[oi].to_u8)
          when .uint16?  then b.unsafe_as(Arrow::PrimitiveArrayBuilder(UInt16)).append(row_u64[oi].to_u16)
          when .uint32?  then b.unsafe_as(Arrow::PrimitiveArrayBuilder(UInt32)).append(row_u64[oi].to_u32)
          when .uint64?  then b.unsafe_as(Arrow::PrimitiveArrayBuilder(UInt64)).append(row_u64[oi])
          when .float32? then b.unsafe_as(Arrow::PrimitiveArrayBuilder(Float32)).append(row_f64[oi].to_f32)
          when .float64? then b.unsafe_as(Arrow::PrimitiveArrayBuilder(Float64)).append(row_f64[oi])
          when .boolean? then b.unsafe_as(Connectors::FastBooleanArrayBuilder).append(row_bool[oi])
          when .utf8_view?
            sf = staged[oi]
            b.unsafe_as(Arrow::Utf8ViewArrayBuilder).append_bytes(Slice.new(sf.ptr, sf.len))
          end
        end
        true
      end

      # Appends a SQL NULL entry to any concrete column `builder`.
      @[AlwaysInline]
      private def append_null(builder : AnyBuilder) : Nil
        case builder
        when Arrow::PrimitiveArrayBuilder(Int8)    then builder.append_null
        when Arrow::PrimitiveArrayBuilder(Int16)   then builder.append_null
        when Arrow::PrimitiveArrayBuilder(Int32)   then builder.append_null
        when Arrow::PrimitiveArrayBuilder(Int64)   then builder.append_null
        when Arrow::PrimitiveArrayBuilder(UInt8)   then builder.append_null
        when Arrow::PrimitiveArrayBuilder(UInt16)  then builder.append_null
        when Arrow::PrimitiveArrayBuilder(UInt32)  then builder.append_null
        when Arrow::PrimitiveArrayBuilder(UInt64)  then builder.append_null
        when Arrow::PrimitiveArrayBuilder(Float32) then builder.append_null
        when Arrow::PrimitiveArrayBuilder(Float64) then builder.append_null
        when Connectors::FastBooleanArrayBuilder   then builder.append_null
        when Arrow::Utf8ViewArrayBuilder           then builder.append_null
        end
      end

      # Parses a raw CSV cell `[ptr, ptr + len)` according to `kind` and `dt` and
      # appends the typed value (or NULL) to `builder`.
      @[AlwaysInline]
      private def append_field(
        builder : AnyBuilder,
        kind : ColKind,
        dt : Arrow::DataType,
        ptr : Pointer(UInt8),
        len : Int32,
        was_quoted : Bool,
      ) : Nil
        case kind
        when .utf8_view?
          b = builder.unsafe_as(Arrow::Utf8ViewArrayBuilder)
          if !was_quoted && (len == 0 || matches_null_value?(ptr, len))
            b.append_null
          else
            b.append_bytes(Slice.new(ptr, len))
          end
        when .int8?
          b = builder.unsafe_as(Arrow::PrimitiveArrayBuilder(Int8))
          s, l = trim_ascii(ptr, len)
          (l == 0 || (!was_quoted && matches_null_value?(s, l))) ? b.append_null : b.append(Connectors::FastParse.parse_i64(s, l).to_i8)
        when .int16?
          b = builder.unsafe_as(Arrow::PrimitiveArrayBuilder(Int16))
          s, l = trim_ascii(ptr, len)
          (l == 0 || (!was_quoted && matches_null_value?(s, l))) ? b.append_null : b.append(Connectors::FastParse.parse_i64(s, l).to_i16)
        when .int32?
          b = builder.unsafe_as(Arrow::PrimitiveArrayBuilder(Int32))
          s, l = trim_ascii(ptr, len)
          (l == 0 || (!was_quoted && matches_null_value?(s, l))) ? b.append_null : b.append(Connectors::FastParse.parse_i64(s, l).to_i32)
        when .int64?
          b = builder.unsafe_as(Arrow::PrimitiveArrayBuilder(Int64))
          s, l = trim_ascii(ptr, len)
          (l == 0 || (!was_quoted && matches_null_value?(s, l))) ? b.append_null : b.append(Connectors::FastParse.parse_i64(s, l))
        when .uint8?
          b = builder.unsafe_as(Arrow::PrimitiveArrayBuilder(UInt8))
          s, l = trim_ascii(ptr, len)
          (l == 0 || (!was_quoted && matches_null_value?(s, l))) ? b.append_null : b.append(Connectors::FastParse.parse_u64(s, l).to_u8)
        when .uint16?
          b = builder.unsafe_as(Arrow::PrimitiveArrayBuilder(UInt16))
          s, l = trim_ascii(ptr, len)
          (l == 0 || (!was_quoted && matches_null_value?(s, l))) ? b.append_null : b.append(Connectors::FastParse.parse_u64(s, l).to_u16)
        when .uint32?
          b = builder.unsafe_as(Arrow::PrimitiveArrayBuilder(UInt32))
          s, l = trim_ascii(ptr, len)
          (l == 0 || (!was_quoted && matches_null_value?(s, l))) ? b.append_null : b.append(Connectors::FastParse.parse_u64(s, l).to_u32)
        when .uint64?
          b = builder.unsafe_as(Arrow::PrimitiveArrayBuilder(UInt64))
          s, l = trim_ascii(ptr, len)
          (l == 0 || (!was_quoted && matches_null_value?(s, l))) ? b.append_null : b.append(Connectors::FastParse.parse_u64(s, l))
        when .float32?
          b = builder.unsafe_as(Arrow::PrimitiveArrayBuilder(Float32))
          s, l = trim_ascii(ptr, len)
          (l == 0 || (!was_quoted && matches_null_value?(s, l))) ? b.append_null : b.append(Connectors::FastParse.parse_f64(s, l).to_f32)
        when .float64?
          b = builder.unsafe_as(Arrow::PrimitiveArrayBuilder(Float64))
          s, l = trim_ascii(ptr, len)
          (l == 0 || (!was_quoted && matches_null_value?(s, l))) ? b.append_null : b.append(Connectors::FastParse.parse_f64(s, l))
        when .boolean?
          b = builder.unsafe_as(Connectors::FastBooleanArrayBuilder)
          s, l = trim_ascii(ptr, len)
          if l == 0 || (!was_quoted && matches_null_value?(s, l))
            b.append_null
          else
            parsed = Connectors::FastParse.parse_bool_strict?(s, l)
            if parsed.nil?
              raise CastError.new("Invalid boolean CSV value #{String.new(s, l).downcase.inspect}")
            end
            b.append(parsed)
          end
        when .date32?
          b = builder.unsafe_as(Arrow::PrimitiveArrayBuilder(Int32))
          s, l = trim_ascii(ptr, len)
          (l == 0 || (!was_quoted && matches_null_value?(s, l))) ? b.append_null : b.append(Connectors::FastParse.parse_date32(s, l))
        when .timestamp?
          b = builder.unsafe_as(Arrow::PrimitiveArrayBuilder(Int64))
          s, l = trim_ascii(ptr, len)
          (l == 0 || (!was_quoted && matches_null_value?(s, l))) ? b.append_null : b.append(Connectors::FastParse.parse_timestamp(s, l, dt))
        when .duration?
          b = builder.unsafe_as(Arrow::PrimitiveArrayBuilder(Int64))
          s, l = trim_ascii(ptr, len)
          (l == 0 || (!was_quoted && matches_null_value?(s, l))) ? b.append_null : b.append(Connectors::FastParse.parse_duration(s, l, dt))
        end
      end

      # Strips leading and trailing ASCII whitespace from `[ptr, ptr + len)`,
      # returning the trimmed `{sub_ptr, sub_len}` without allocation.
      @[AlwaysInline]
      private def trim_ascii(ptr : Pointer(UInt8), len : Int32) : {Pointer(UInt8), Int32}
        s = 0
        e = len
        while s < e && Connectors::FastParse.ascii_space?(ptr[s])
          s += 1
        end
        while e > s && Connectors::FastParse.ascii_space?(ptr[e - 1])
          e -= 1
        end
        {ptr + s, e - s}
      end
    end

    # Reopen `CsvScanExec` to use the zero-allocation streaming byte-slice CSV reader
    # whenever `queryflow-connectors` is loaded.
    class CsvScanExec
      # Executes the CSV scan using `FastCsvBatchStream` for zero-allocation streaming,
      # RFC 4180 multiline quoted fields, and transparent Gzip/Zstd decompression.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        FastCsvBatchStream.new(
          @store,
          @path,
          @full_schema,
          @schema,
          @options,
          @projection,
          @fetch,
          context.memory_pool,
          context.cancellation,
        )
      end
    end

    # Extend `CsvWriter` with transparent Gzip/Zstd compression, full numeric/temporal
    # type formatting, `ConstantArray` unwrap, and quoted empty string preservation.
    #
    # ```
    # opts = QueryFlow::IOFormat::CsvOptions.new(compression: QueryFlow::IOFormat::FileCompression::Gzip)
    # # QueryFlow::IOFormat::CsvWriter.write_file(stream, store, "out.csv.gz", opts)
    # ```
    module CsvWriter
      # Consumes `stream` and writes CSV output to `io`, applying transparent
      # compression resolved from `options.compression` and `path`. Returns total rows written.
      def write_stream(
        stream : RecordBatchStream,
        io : IO,
        options : CsvOptions = CsvOptions.new,
        path : String = "",
      ) : Int64
        Connectors::CompressionIO.with_writer(io, path, options.compression) do |out_io|
          write_stream_uncompressed(stream, out_io, options)
        end
      end

      # Consumes `stream` and writes CSV output directly to `path` in `store`,
      # auto-detecting Gzip/Zstd compression from `path` when `options.compression` is `Auto`.
      # Returns total rows written.
      def write_file(
        stream : RecordBatchStream,
        store : IOStore::ObjectStore,
        path : String,
        options : CsvOptions = CsvOptions.new,
      ) : Int64
        written = 0_i64
        store.open_write(path) do |io|
          written = write_stream(stream, io, options, path: path)
        end
        written
      end

      # Writes CSV header (if enabled) and all batches from `stream` to an
      # uncompressed `io`, releasing each batch and returning total rows written.
      private def write_stream_uncompressed(
        stream : RecordBatchStream,
        io : IO,
        options : CsvOptions,
      ) : Int64
        delim = options.delimiter
        quote = options.quote_char
        if options.has_header?
          stream.schema.fields.each_with_index do |f, i|
            io << delim if i > 0
            write_cell_v2(io, f.name, delim, quote)
          end
          io << '\n'
        end

        written_rows = 0_i64
        stream.each_batch do |batch|
          begin
            if sel = batch.selection
              sel_ptr = sel.indices_ptr
              sel.length.times do |k|
                write_row_v2(io, batch, sel_ptr[k].to_i32, delim, quote)
                written_rows += 1
              end
            else
              batch.physical_row_count.times do |r|
                write_row_v2(io, batch, r, delim, quote)
                written_rows += 1
              end
            end
          ensure
            batch.release
          end
        end
        written_rows
      end

      # Formats physical row `r` of `batch` as a single CSV line into `io`,
      # unwrapping `ConstantArray`s and quoting empty strings as `""`.
      private def write_row_v2(io : IO, batch : Arrow::RecordBatch, r : Int32, delim : Char, quote : Char) : Nil
        fields = batch.schema.fields
        batch.columns.each_with_index do |raw_col, c_idx|
          io << delim if c_idx > 0
          col = raw_col
          eff_r = r
          while col.is_a?(Arrow::ConstantArray)
            col = col.value
            eff_r = 0
          end
          next if col.null?(eff_r)
          dt = fields[c_idx].data_type
          case col
          when Arrow::Int8Array  then io << col.raw_value(eff_r)
          when Arrow::Int16Array then io << col.raw_value(eff_r)
          when Arrow::Int32Array
            if dt.kind.date32?
              Connectors::FastParse.format_date32(col.raw_value(eff_r), io)
            else
              io << col.raw_value(eff_r)
            end
          when Arrow::Int64Array
            if dt.kind.timestamp?
              Connectors::FastParse.format_timestamp(col.raw_value(eff_r), dt, io)
            else
              io << col.raw_value(eff_r)
            end
          when Arrow::UInt8Array   then io << col.raw_value(eff_r)
          when Arrow::UInt16Array  then io << col.raw_value(eff_r)
          when Arrow::UInt32Array  then io << col.raw_value(eff_r)
          when Arrow::UInt64Array  then io << col.raw_value(eff_r)
          when Arrow::Float64Array then io << col.raw_value(eff_r)
          when Arrow::Float32Array then io << col.raw_value(eff_r)
          when Arrow::BooleanArray then io << col.raw_value(eff_r)
          when Arrow::Utf8ViewArray
            text = String.new(col.raw_bytes(eff_r))
            if text.empty?
              # Emit quoted empty string `""` to distinguish non-null "" from NULL
              io << quote << quote
            else
              write_cell_v2(io, text, delim, quote)
            end
          else
            raise UnsupportedError.new("CsvWriter does not support #{col.class}")
          end
        end
        io << '\n'
      end

      # Writes `text` to `io`, enclosing in `quote` and doubling embedded quotes
      # whenever `text` contains `delim`, `quote`, `\n`, or `\r`.
      private def write_cell_v2(io : IO, text : String, delim : Char, quote : Char) : Nil
        if text.includes?(delim) || text.includes?(quote) || text.includes?('\n') || text.includes?('\r')
          io << quote
          text.each_char do |ch|
            io << quote if ch == quote
            io << ch
          end
          io << quote
        else
          io << text
        end
      end
    end
  end
end
