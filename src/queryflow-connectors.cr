require "queryflow-engine"
require "./queryflow/connectors/compression"
require "./queryflow/connectors/csv_fast"
require "./queryflow/connectors/ndjson"
require "./queryflow/connectors/listing_table"
require "./queryflow/connectors/cdc"
require "./queryflow/connectors/stream_transports"

module QueryFlow
  # Streaming connectors, multi-file partitioned `ListingTable`, fast byte-slice
  # CSV/NDJSON parsers, Debezium CDC decoders, and HTTP SSE/WebSocket sources
  # for QueryFlow.
  #
  # ```
  # require "queryflow-connectors"
  #
  # session = QueryFlow::Session.new
  # store = QueryFlow::IOStore::InMemoryObjectStore.new
  # store.put("events.ndjson", %({"id":1,"kind":"click"}\n{"id":2,"kind":"view"}\n).to_slice)
  # session.register_object_store("mem", store)
  #
  # session.register_ndjson("events", "mem://events.ndjson")
  # batches = session.collect(session.sql("SELECT COUNT(*) FROM events"))
  # batches.each(&.release)
  # ```
  module Connectors
  end

  # Extends `QueryFlow::Session` with table registration helpers for NDJSON
  # and multi-file partitioned `ListingTable` sources.
  class Session
    # Registers an NDJSON / JSONL / JSON-array table at `uri` (supports schema inference,
    # transparent Gzip/Zstd decompression, multiline JSON, malformed-row handling, and
    # optional streaming file tailing).
    #
    # ```
    # session = QueryFlow::Session.new
    # store = QueryFlow::IOStore::InMemoryObjectStore.new
    # store.put("events.ndjson", %({"id":1,"kind":"click"}\n).to_slice)
    # session.register_object_store("mem", store)
    # session.register_ndjson("events", "mem://events.ndjson")
    # ```
    def register_ndjson(
      name : String,
      uri : String,
      schema : Arrow::Schema? = nil,
      batch_size : Int32 = 8_192,
      tail : Bool = false,
      compression : Connectors::FileCompression = Connectors::FileCompression::Auto,
      multiline : Bool = false,
      on_error : Symbol = :fail,
      max_errors : Int64? = nil,
    ) : Connectors::NdjsonTable
      store, path = @object_stores.resolve(uri)
      tbl = Connectors::NdjsonTable.new(
        store,
        path,
        schema: schema,
        batch_size: batch_size,
        tail: tail,
        compression: compression,
        multiline: multiline,
        on_error: on_error,
        max_errors: max_errors,
      )
      register_table(name, tbl)
      tbl
    end

    # Registers a multi-file `ListingTable` over a directory, prefix, or glob `uri`
    # with Hive `key=value/` partition extraction & pruning, transparent Gzip/Zstd
    # decompression, and multi-partition parallel scanning.
    #
    # ```
    # session = QueryFlow::Session.new
    # store = QueryFlow::IOStore::InMemoryObjectStore.new
    # store.put("logs/region=us/part-0.csv", "id,ok\n1,true\n".to_slice)
    # session.register_object_store("mem", store)
    # session.register_listing("logs", "mem://logs/", hive_partitioning: true)
    # ```
    def register_listing(
      name : String,
      uri : String,
      format : Connectors::ListingFormat = Connectors::ListingFormat::Auto,
      schema : Arrow::Schema? = nil,
      partition_columns : Array({String, Arrow::DataType})? = nil,
      hive_partitioning : Bool = true,
      csv_options : IOFormat::CsvOptions = IOFormat::CsvOptions.new,
      batch_size : Int32 = 8_192,
      compression : Connectors::FileCompression = Connectors::FileCompression::Auto,
      multiline : Bool = false,
      on_error : Symbol = :fail,
      max_errors : Int64? = nil,
    ) : Connectors::ListingTable
      store, path = @object_stores.resolve(uri)
      tbl = Connectors::ListingTable.new(
        store,
        path,
        format: format,
        schema: schema,
        partition_columns: partition_columns,
        hive_partitioning: hive_partitioning,
        csv_options: csv_options,
        batch_size: batch_size,
        compression: compression,
        multiline: multiline,
        on_error: on_error,
        max_errors: max_errors,
      )
      register_table(name, tbl)
      tbl
    end
  end
end
