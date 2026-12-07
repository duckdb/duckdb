# Make per-file open options (`extended_info`) survive logical plan serialization

## Background

Since the file-list entries of every multi-file table function may be structs that carry per-file
open options (`read_parquet([{'filename': ..., 'file_size': ..., 'etag': ...}])`), those options
travel on `OpenFileInfo::extended_info` into the readers (the external file cache, httpfs, and the
parquet reader's `encryption_key`/`footer_size` consume them). This PR verifies - and where broken,
fixes - that these options survive a logical plan serialization/deserialization round trip.

## What was broken

Multi-file scans serialize without bind-data callbacks: the plan stores the call (its parameters and
named parameters, as `Value`s), and deserialization re-binds the function. That path preserves
`extended_info` with full fidelity, since the struct file entries are part of the parameters - a new
C++ test proves it for `read_parquet`. Two things were broken around it:

1. **`read_csv` plans could not be serialized at all.** `read_csv` still registered
   serialize/deserialize callbacks that immediately throw `NotImplementedException` (disabled when
   the CSV reader moved onto the multi-file bind data). Any attempt to serialize a plan holding a
   CSV scan failed outright - and with it, any per-file options it carried.
2. **The serialization verifier silently skipped every multi-file scan**, so no test exercised these
   round trips. `LogicalGet::SupportSerialization()` requires `bind_data->SupportStatementCache()`,
   which `MultiFileBindData` sets to `false` (a cached statement must not reuse an expanded file
   list). With `SET debug_verify_serializer=true`, parquet/json scans were skipped by that gate, and
   CSV scans threw `NotImplementedException`, which the verifier deliberately swallows.

## Changes

- **`read_csv`**: drop the dead `NotImplementedException` serialize/deserialize stubs. `read_csv`
  plans now serialize the same way `read_parquet`/`read_json` plans do - the plan stores the bound
  call and deserialization re-binds it - which carries the per-file options of struct file entries.
  Plans written by very old versions (which stored a CSV bind-data payload) now fail with a clean
  `SerializationException` instead of `NotImplementedException`; they were unreadable before as well.
- **Verifier coverage**: new opt-in virtual `FunctionData::SupportSerializationByRebind()`
  (default `false`, `true` for `MultiFileBindData`) and
  `LogicalGet::SupportSerializationByRebind()`. `Planner::VerifyPlan` now distinguishes the
  pre-optimization call from the post-optimization one and, **before optimization only**, also
  round-trips scans that can be restored by re-binding their call. After optimization the gate is
  unchanged: complex filter pushdown may prune the file list and consume the pruning filters, state
  that lives only in the (unserialized) bind data, so re-binding an optimized plan could silently
  re-expand the file list. For the same reason the common-subplan optimizer's use of
  `SupportSerialization()` is left untouched.
- A scan without positional parameters (e.g. one bound through an attached catalog rather than a
  call) is excluded from the re-bind gate - there is no call to re-bind.

## Tests

- `test/api/test_multi_file_options_serialization.cpp`: serializes an unoptimized plan of a
  `read_parquet`/`read_csv` scan whose file entry carries `etag` and `file_size` through
  `BinarySerializer`/`BinaryDeserializer`, asserts the options are present on the deserialized
  scan's file list, and executes the deserialized plan. The CSV case fails on the previous code
  with `CSVReaderSerialize not implemented`.
- `test/sql/multi_file/multi_file_open_options_serialization.test`: runs parquet/CSV/JSON scans
  with per-file options under `SET debug_verify_serializer=true` (now actually round-tripping them,
  including through a prepared statement), and asserts an invalid `footer_size` option still reaches
  the parquet reader.
- With the verifier gate open, the existing `test/sql/multi_file/multi_file_open_options.test` and
  the `test/sql/copy/parquet/*` / `test/sql/copy/csv/*` suites now exercise multi-file scans under
  the `verify_serializer` configuration (`test/configs/verify_serializer.json`); both suites were
  run with it.
