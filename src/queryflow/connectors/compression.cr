require "compress/gzip"
require "queryflow-engine"

module QueryFlow
  # File format parsers, writers, and compression codecs extended by `queryflow-connectors`.
  module IOFormat
    # Transparent file compression codec for CSV, NDJSON, and `ListingTable` readers/writers.
    #
    # ```
    # QueryFlow::IOFormat::FileCompression::Auto.resolve("events.ndjson.gz")  # => FileCompression::Gzip
    # QueryFlow::IOFormat::FileCompression::Auto.resolve("events.ndjson.zst") # => FileCompression::Zstd
    # QueryFlow::IOFormat::FileCompression::Auto.resolve("events.ndjson")     # => FileCompression::None
    # ```
    enum FileCompression : UInt8
      # Auto-detect from file extension (`.gz`/`.gzip` -> Gzip, `.zst`/`.zstd` -> Zstd, else None).
      Auto = 0
      # Uncompressed plain byte stream.
      None = 1
      # Gzip compressed stream (`.gz` / `.gzip`).
      Gzip = 2
      # Zstandard compressed stream (`.zst` / `.zstd`).
      Zstd = 3

      # Resolves `FileCompression::Auto` into a concrete codec based on the file extension of `path`.
      # Non-`Auto` variants are returned unchanged.
      def resolve(path : String) : FileCompression
        return self unless auto?
        lower = path.downcase
        if lower.ends_with?(".gz") || lower.ends_with?(".gzip")
          Gzip
        elsif lower.ends_with?(".zst") || lower.ends_with?(".zstd")
          Zstd
        else
          None
        end
      end
    end
  end

  module Connectors
    # Convenience alias for `QueryFlow::IOFormat::FileCompression`.
    alias FileCompression = IOFormat::FileCompression

    # :nodoc:
    @[Link("zstd", pkg_config: "libzstd")]
    lib LibConnectorZstd
      # Opaque pointer to a native `ZSTD_DStream` decompression context.
      alias DStream = Void*
      # Opaque pointer to a native `ZSTD_CStream` compression context.
      alias CStream = Void*

      # Native `ZSTD_inBuffer` descriptor passed to streaming Zstd calls.
      struct InBuffer
        src : Void*
        size : LibC::SizeT
        pos : LibC::SizeT
      end

      # Native `ZSTD_outBuffer` descriptor passed to streaming Zstd calls.
      struct OutBuffer
        dst : Void*
        size : LibC::SizeT
        pos : LibC::SizeT
      end

      fun create_dstream = ZSTD_createDStream : DStream
      fun init_dstream = ZSTD_initDStream(zds : DStream) : LibC::SizeT
      fun free_dstream = ZSTD_freeDStream(zds : DStream) : LibC::SizeT
      fun dstream_in_size = ZSTD_DStreamInSize : LibC::SizeT

      fun create_cstream = ZSTD_createCStream : CStream
      fun init_cstream = ZSTD_initCStream(zcs : CStream, compression_level : LibC::Int) : LibC::SizeT
      fun free_cstream = ZSTD_freeCStream(zcs : CStream) : LibC::SizeT
      fun compress_stream = ZSTD_compressStream(zcs : CStream, output : Void*, input : Void*) : LibC::SizeT
      fun end_stream = ZSTD_endStream(zcs : CStream, output : Void*) : LibC::SizeT
      fun cstream_out_size = ZSTD_CStreamOutSize : LibC::SizeT

      fun is_error = ZSTD_isError(code : LibC::SizeT) : LibC::UInt
      fun get_error_name = ZSTD_getErrorName(code : LibC::SizeT) : LibC::Char*
    end

    # Streaming Zstd decompressor `IO` wrapping any readable `IO`.
    #
    # ```
    # compressed = IO::Memory.new
    # writer = QueryFlow::Connectors::ZstdWriterIO.new(compressed)
    # writer << "hello zstd"
    # writer.close
    #
    # compressed.rewind
    # reader = QueryFlow::Connectors::ZstdReaderIO.new(compressed)
    # reader.gets_to_end # => "hello zstd"
    # reader.close
    # ```
    class ZstdReaderIO < IO
      @io : IO
      @sync_close : Bool
      @dstream : LibConnectorZstd::DStream
      @in_buf : Bytes
      @in_pos : Int32 = 0
      @in_len : Int32 = 0
      @eof : Bool = false
      @closed : Bool = false

      # Creates a new streaming Zstd reader decoding from `@io`.
      # When `@sync_close` is `true`, closing this reader also closes `@io`.
      def initialize(@io : IO, @sync_close : Bool = true)
        @dstream = LibConnectorZstd.create_dstream
        raise Error.new("Failed to create ZSTD_DStream") if @dstream.null?
        rc = LibConnectorZstd.init_dstream(@dstream)
        if LibConnectorZstd.is_error(rc) != 0
          LibConnectorZstd.free_dstream(@dstream)
          raise Error.new("ZSTD_initDStream failed: #{String.new(LibConnectorZstd.get_error_name(rc))}")
        end
        in_sz = Math.max(LibConnectorZstd.dstream_in_size.to_i32, 16_384)
        @in_buf = Bytes.new(in_sz)
      end

      # Decompresses bytes from the underlying stream into `slice`, returning
      # the number of decompressed bytes written (`0` at EOF).
      def read(slice : Bytes) : Int32
        check_open
        return 0 if slice.empty? || @eof

        out_buf = ::LibZstd::OutBuffer.new(
          dst: slice.to_unsafe.as(Void*),
          size: LibC::SizeT.new(slice.size),
          pos: LibC::SizeT.new(0),
        )

        loop do
          if @in_pos >= @in_len
            n = @io.read(@in_buf)
            if n == 0
              @eof = true
              break
            end
            @in_pos = 0
            @in_len = n
          end

          in_buf = ::LibZstd::InBuffer.new(
            src: @in_buf.to_unsafe.as(Void*),
            size: LibC::SizeT.new(@in_len),
            pos: LibC::SizeT.new(@in_pos),
          )

          rc = ::LibZstd.decompress_stream(@dstream, pointerof(out_buf), pointerof(in_buf))
          if LibConnectorZstd.is_error(rc) != 0
            raise Error.new("Zstd stream decompression failed: #{String.new(LibConnectorZstd.get_error_name(rc))}")
          end
          @in_pos = in_buf.pos.to_i32

          break if out_buf.pos > 0
          # If frame finished (`rc == 0`) and input exhausted, check if another concatenated frame follows
          if rc == 0 && @in_pos >= @in_len
            n = @io.read(@in_buf)
            if n == 0
              @eof = true
              break
            end
            @in_pos = 0
            @in_len = n
          end
        end

        out_buf.pos.to_i32
      end

      # Always raises `IO::Error` because `ZstdReaderIO` is read-only.
      def write(slice : Bytes) : Nil
        raise IO::Error.new("ZstdReaderIO is read-only")
      end

      # Returns `true` if this reader has been closed.
      def closed? : Bool
        @closed
      end

      # Frees the native `ZSTD_DStream` and closes the underlying `@io` if
      # `@sync_close` is enabled.
      def close : Nil
        return if @closed
        @closed = true
        LibConnectorZstd.free_dstream(@dstream)
        @io.close if @sync_close
      end

      # Frees the underlying native `ZSTD_DStream` if not already closed.
      def finalize
        return if @closed
        @closed = true
        LibConnectorZstd.free_dstream(@dstream)
      end
    end

    # Streaming Zstd compressor `IO` wrapping any writable `IO`.
    #
    # ```
    # out = IO::Memory.new
    # writer = QueryFlow::Connectors::ZstdWriterIO.new(out, level: 3)
    # writer.print("row1\nrow2\n")
    # writer.close
    # ```
    class ZstdWriterIO < IO
      @io : IO
      @sync_close : Bool
      @cstream : LibConnectorZstd::CStream
      @out_buf : Bytes
      @closed : Bool = false

      # Creates a new streaming Zstd writer encoding into `@io` at compression `level`.
      # When `@sync_close` is `true`, closing this writer also closes `@io`.
      def initialize(@io : IO, level : Int32 = 3, @sync_close : Bool = false)
        @cstream = LibConnectorZstd.create_cstream
        raise Error.new("Failed to create ZSTD_CStream") if @cstream.null?
        rc = LibConnectorZstd.init_cstream(@cstream, level)
        if LibConnectorZstd.is_error(rc) != 0
          LibConnectorZstd.free_cstream(@cstream)
          raise Error.new("ZSTD_initCStream failed: #{String.new(LibConnectorZstd.get_error_name(rc))}")
        end
        out_sz = Math.max(LibConnectorZstd.cstream_out_size.to_i32, 16_384)
        @out_buf = Bytes.new(out_sz)
      end

      # Always raises `IO::Error` because `ZstdWriterIO` is write-only.
      def read(slice : Bytes) : Int32
        raise IO::Error.new("ZstdWriterIO is write-only")
      end

      # Compresses `slice` through the Zstd stream and writes any produced frame
      # bytes to the underlying `@io`.
      def write(slice : Bytes) : Nil
        check_open
        return if slice.empty?

        in_buf = LibConnectorZstd::InBuffer.new(
          src: slice.to_unsafe.as(Void*),
          size: LibC::SizeT.new(slice.size),
          pos: LibC::SizeT.new(0),
        )

        while in_buf.pos < in_buf.size
          out_buf = LibConnectorZstd::OutBuffer.new(
            dst: @out_buf.to_unsafe.as(Void*),
            size: LibC::SizeT.new(@out_buf.size),
            pos: LibC::SizeT.new(0),
          )
          rc = LibConnectorZstd.compress_stream(@cstream, pointerof(out_buf).as(Void*), pointerof(in_buf).as(Void*))
          if LibConnectorZstd.is_error(rc) != 0
            raise Error.new("Zstd stream compression failed: #{String.new(LibConnectorZstd.get_error_name(rc))}")
          end
          @io.write(@out_buf[0, out_buf.pos.to_i32]) if out_buf.pos > 0
        end
      end

      # Returns `true` if this writer has been closed.
      def closed? : Bool
        @closed
      end

      # Finishes the active Zstd frame, flushes remaining compressed bytes to
      # `@io`, frees the native `ZSTD_CStream`, and optionally closes `@io`.
      def close : Nil
        return if @closed
        @closed = true
        begin
          loop do
            out_buf = LibConnectorZstd::OutBuffer.new(
              dst: @out_buf.to_unsafe.as(Void*),
              size: LibC::SizeT.new(@out_buf.size),
              pos: LibC::SizeT.new(0),
            )
            rem = LibConnectorZstd.end_stream(@cstream, pointerof(out_buf).as(Void*))
            if LibConnectorZstd.is_error(rem) != 0
              raise Error.new("Zstd endStream failed: #{String.new(LibConnectorZstd.get_error_name(rem))}")
            end
            @io.write(@out_buf[0, out_buf.pos.to_i32]) if out_buf.pos > 0
            break if rem == 0
          end
        ensure
          LibConnectorZstd.free_cstream(@cstream)
          @io.close if @sync_close
        end
      end

      # Frees the underlying native `ZSTD_CStream` if not already closed.
      def finalize
        return if @closed
        @closed = true
        LibConnectorZstd.free_cstream(@cstream)
      end
    end

    # Transparent Gzip / Zstd reader & writer helpers.
    #
    # ```
    # buf = IO::Memory.new
    # QueryFlow::Connectors::CompressionIO.with_writer(buf, "data.ndjson.gz") do |io|
    #   io << %({"ok":true}\n)
    # end
    # buf.rewind
    # reader = QueryFlow::Connectors::CompressionIO.wrap_reader(buf, "data.ndjson.gz")
    # reader.gets_to_end # => "{\"ok\":true}\n"
    # reader.close
    # ```
    module CompressionIO
      extend self

      # Opens `path` from `store` and wraps the returned `IO` with the resolved
      # decompression stream (closing the underlying stream on error or `#close`).
      def open_read_io(
        store : IOStore::ObjectStore,
        path : String,
        compression : FileCompression = FileCompression::Auto,
      ) : IO
        raw_io = store.open_read_io(path)
        begin
          wrap_reader(raw_io, path, compression, sync_close: true)
        rescue ex
          raw_io.close rescue nil
          raise ex
        end
      end

      # Wraps an existing readable `io` with a Gzip or Zstd decompressor according
      # to `compression` and `path`. Returns `io` directly when uncompressed.
      def wrap_reader(
        io : IO,
        path : String = "",
        compression : FileCompression = FileCompression::Auto,
        sync_close : Bool = false,
      ) : IO
        eff = compression.resolve(path)
        case eff
        when .none?
          io
        when .gzip?
          Compress::Gzip::Reader.new(io, sync_close: sync_close)
        when .zstd?
          ZstdReaderIO.new(io, sync_close: sync_close)
        else
          io
        end
      end

      # Opens `path` from `store` with transparent decompression, yields the
      # readable `IO` to the block, and ensures it is closed afterward.
      def with_reader(
        store : IOStore::ObjectStore,
        path : String,
        compression : FileCompression = FileCompression::Auto,
        &block : IO -> T
      ) : T forall T
        io = open_read_io(store, path, compression)
        begin
          yield io
        ensure
          io.close rescue nil
        end
      end

      # Wraps a writable `io` with the resolved compression codec, yields the
      # compressed writer `IO` to the block, and flushes/finishes the compression
      # frame without closing the underlying `io`.
      def with_writer(
        io : IO,
        path : String = "",
        compression : FileCompression = FileCompression::Auto,
        &block : IO -> T
      ) : T forall T
        eff = compression.resolve(path)
        case eff
        when .none?
          yield io
        when .gzip?
          Compress::Gzip::Writer.open(io, sync_close: false) { |gz| yield gz }
        when .zstd?
          zw = ZstdWriterIO.new(io, sync_close: false)
          begin
            yield zw
          ensure
            zw.close
          end
        else
          yield io
        end
      end
    end
  end
end
