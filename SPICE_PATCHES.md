<!---
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Spice patches on spiceai/arrow-rs

State of the `spiceai-59.3.2` line at `4118f7013`: upstream Arrow `59.3.2` (tag `59.3.2`, `9ea30dfac`) plus the patches
below.

**Loss** says how a missing patch shows up: `silent` means Spice still builds and behaves differently, `build`
means spiceai/spiceai no longer compiles, `none` means Spice does not depend on it. **Guard in spiceai/spiceai** is the
test in that repository that fails when the patch is missing, as defined in its ledger, [`docs/dev/fork_patches.md`](https://github.com/spiceai/spiceai/blob/trunk/docs/dev/fork_patches.md): `compiler` when the
build is the guard, `GAP` when there is none.
A test inside this fork leaves with the patch, so it is listed beside the guard and does not replace it.

## Present

| Patch | Commits | Loss | Guard in spiceai/spiceai | Test in this fork | Upstream |
| --- | --- | --- | --- | --- | --- |
| `ParquetObjectReader::new_with_meta` takes `ObjectMeta`, so the file size is known up front and no suffix range request is sent (Azure Blob Storage does not support them). `new` is deprecated and assumes size 0 until `with_file_size` is called | `ca671dd37`, `5bbcac1ea`, `0bb8862b4` | build | compiler; `test_azure_parquet_reading_with_object_meta` in `crates/runtime/tests/abfs/mod.rs` (needs Azurite) | tests in `parquet/src/arrow/async_reader/store.rs` | not proposed |
| `ObjectVersionType` (ETag/version pinning): every request of a read is pinned to one version of the file; without a version id the pin uses the listed ETag, and `set_object_version` applies one learned later | `ca671dd37`, `0bb8862b4`, `ccb268d61` (#24) | build (API), silent (behaviour) | `a_versioned_parquet_read_pins_every_request_to_one_object_version` and `a_versioned_parquet_read_pins_by_etag_when_the_listing_has_no_version_id` in `crates/data-connector-api/src/listing/connector.rs` | tests in `parquet/src/arrow/async_reader/store.rs` | not proposed |
| Pinned `get_byte_ranges`: data reads keep the version pin and nearby ranges are read in one request | `96190c47f` (#17), `0bb8862b4`, `ccb268d61` (#24) | silent | the two tests of the row above | tests in `parquet/src/arrow/async_reader/store.rs` | not proposed |
| `ParquetObjectReader` applies the column-index and offset-index policies separately; upstream replaces both when either is set | `0bb8862b4` | silent (unverified, by reading) | GAP: no ledger row | none found | not proposed |
| `Buffer::has_custom_allocation`: a consumer can tell that a buffer rests on memory it does not own | `286673508`, `944b9f93e`, `91bcfd2c7` (#25) | build (the method), silent (if the call is dropped) | `a_batch_resting_on_foreign_memory_is_copied_even_with_nothing_to_reclaim` in `crates/arrow_tools/src/record_batch.rs` | `custom_allocation_covers_every_non_standard_owner` | not proposed |
| `FlightSqlServiceClient::do_get_flight_data`: the raw `FlightData` stream, with the client's headers and token | `db730b42c` (#30) | build | compiler; `query_to_stream_corrects_a_servers_nullable_map_entries_declaration` in `crates/data_components/src/flightsql.rs` | `arrow-flight/tests/flight_sql_client.rs` | not proposed |
| Page uncompressed size bounded before allocation | `9aa31322f` (#31) | silent (memory) | `a_page_declaring_more_than_its_compressed_bytes_can_back_is_an_error` in `crates/data-connector-api/src/listing/connector.rs` | `test_decode_page_rejects_oversized_uncompressed_size` | not proposed (issue [apache/arrow-rs#10734](https://github.com/apache/arrow-rs/issues/10734) is open) |
| Thrift list reservation bounded by the bytes left in the input, and capped where the length is unknown | `045a425f7` (#32) | not silent (memory exhaustion stops the runtime) | `an_oversized_footer_list_length_is_a_parquet_error_and_not_an_allocation` in `crates/data-connector-api/src/listing/connector.rs` | `test_list_capacity_bounds_declared_size` | partly: [apache/arrow-rs#10979](https://github.com/apache/arrow-rs/pull/10979) rejects a list longer than the input but still reserves the full declared count |
| Footer schema nesting depth limited to 100 | `2124b9e85` (#33) | not silent (stack overflow stops the runtime) | `a_footer_schema_nested_past_the_depth_limit_is_a_parquet_error` in `crates/data-connector-api/src/listing/connector.rs` | `test_parquet_schema_from_array_rejects_depth_past_max` | not proposed |
| Type-string nesting depth limited to 64 | `36fc2c9a9` (#34) | not silent (stack overflow stops the runtime) | `arrow_type_string_past_the_parser_depth_limit_is_a_parse_error` in `crates/runtime-query-engine/src/sql_depth_guard.rs` | `parse_nested_type_past_max_depth` | not proposed |
| Dictionary page value count bounded by its size; dictionary grows as decoded | `ca5de5e07` (#39) | silent (memory) | `a_dictionary_page_declaring_more_values_than_its_body_holds_is_an_error` in `crates/data-connector-api/src/listing/connector.rs` | `test_decode_page_bounds_*`, `test_dict_decoder_set_dict_grows_with_decoded_values` | not proposed |
| JSON reader refuses a fractional number for an integer column instead of truncating it (temporal columns still truncate) | `4118f7013` (#40) | silent (wrong data) | `a_fractional_number_is_refused_for_an_integer_column` in `crates/dataformat-json/src/file_format.rs` | `test_integer_column_rejects_fractional_number`, `exact_integer_accepts_only_integers` | not proposed |
| Correctly rounded decimal to float casts | `51624e098`, `6734f9076` (#26) | silent (wrong data) | `decimal_to_float_cast_is_correctly_rounded` in `crates/arrow_tools/src/record_batch.rs` | `test_cast_decimal_to_float_is_correctly_rounded`, `test_cast_decimal_to_float32_avoids_double_rounding` | merged in `60.1.0` ([apache/arrow-rs#10509](https://github.com/apache/arrow-rs/pull/10509)) |
| Error, not panic, on a pushed buffer of the wrong length, or on unequal numbers of ranges and buffers | `ccb268d61` (#24) | silent (panic) | `a_short_range_body_is_a_parquet_error_and_not_a_panic` in `crates/data-connector-api/src/listing/connector.rs` | `push_range_rejects_short_buffer`, `push_ranges_rejects_mismatched_counts` | merged in `60.0.0` ([apache/arrow-rs#10564](https://github.com/apache/arrow-rs/pull/10564)) |

`ccb268d61` (#24) carries two patches: the ETag pin and the wrong-length error. `0bb8862b4` ports all the reader patches to Arrow 58.

## Nothing left to carry

These commits are on the line, but the tree no longer differs from upstream `59.3.2` in what they changed, or they change
only tests. Loss is `none` for each.

| Patch | Commits | Upstream |
| --- | --- | --- |
| rustls update for RUSTSEC-2026-0285 | `1525acac1` | same `rustls` version in the `59.3.2` lockfile |
| thrift 0.23 update | `22ff09c41` (#27) | dependency removed in `59.0.0` ([apache/arrow-rs#9962](https://github.com/apache/arrow-rs/pull/9962)) |
| Rustdoc intra-doc link fixes in `arrow-avro` | `3583bad20` | in the `59.3.2` tree |
| `--all-features` test, benchmark and doc fixes for the reader patches | `39bd08f4a` | not applicable: tests and docs of the Spice reader patches |

The run-end check for RUSTSEC-2026-0442 is upstream code in `59.3.2`
([apache/arrow-rs#11668](https://github.com/apache/arrow-rs/pull/11668)), so it has no Spice commit here. Its guard stays:
`run_end_encoded_past_last_run_is_rejected` in `crates/arrow_tools/src/schema.rs`.

## Consciously dropped

None.
