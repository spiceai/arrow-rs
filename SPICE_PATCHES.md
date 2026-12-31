<!---
  SPDX-License-Identifier: Apache-2.0
  SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
  SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Spice patches on spiceai/arrow-rs

State of the `spiceai-60` line: upstream Arrow `60.3.0` (merge `414ee6bc3`) plus the patches below.
Previous line: `spiceai-59.3.2` at `4118f7013`.

## Present

| Patch | Commits | Test that guards it |
| --- | --- | --- |
| `ParquetObjectReader`: `new_with_meta`, `ObjectVersionType` (ETag/version pinning), pinned `get_byte_ranges` | `ca671dd37`, `5bbcac1ea`, `96190c47f` (#17), `0bb8862b4`, `f94b15877` | tests in `parquet/src/arrow/async_reader/store.rs` |
| `Buffer::has_custom_allocation` | `286673508`, `944b9f93e`, `91bcfd2c7` (#25) | `custom_allocation_covers_every_non_standard_owner` |
| `FlightSqlServiceClient::do_get_flight_data` | `db730b42c` (#30) | `arrow-flight/tests/flight_sql_client.rs` |
| Page uncompressed size bounded before allocation | `9aa31322f` (#31) | `test_decode_page_rejects_oversized_uncompressed_size` |
| Thrift list reservation capped at 1024; Spice error text for an impossible count | `045a425f7` (#32) | `test_list_capacity_bounds_declared_size` |
| Footer schema nesting depth limited to 100 | `2124b9e85` (#33) | `test_parquet_schema_from_array_rejects_depth_past_max` |
| Type-string nesting depth limited to 64 | `36fc2c9a9` (#34) | `parse_nested_type_past_max_depth` |
| Dictionary count bounded by page size, or at most one entry for zero-width fixed binary. The dictionary grows as values are decoded. | `ca5de5e07` (#39), zero-width support for [apache/arrow-rs#12683](https://github.com/apache/arrow-rs/pull/12683) | `test_decode_page_bounds_*`, `test_dict_decoder_set_dict_grows_with_decoded_values`, `test_decode_page_bounds_zero_width_dictionary_to_one_value`, `test_fixed_size_binary_zero_length` |
| JSON reader refuses a fractional number for an integer column instead of truncating it (temporal columns still truncate) | `d978333f3`, forward-port of `4118f7013` on `spiceai-59.3.2` (#40) | `test_integer_column_rejects_fractional_number`, `exact_integer_accepts_only_integers` |
| CSV reader sizes its buffers by its input, not by the batch size times the number of columns | `RecordDecoder::decode` in `arrow-csv/src/reader/records.rs` | `test_buffers_grow_with_the_input_not_the_batch_size` |

Upstream 60.3.0 rejects a Thrift list longer than the remaining input
([apache/arrow-rs#10979](https://github.com/apache/arrow-rs/pull/10979)) but still reserves the
full declared count, and does not cap inputs of unknown length, so #32 stays.

## Upstreamed

| Patch | Commits | Upstream |
| --- | --- | --- |
| Correctly rounded decimal to float casts (Spice tests kept in `arrow-cast/src/cast/decimal.rs`) | `51624e098`, `6734f9076` (#26) | `cb3bec236` (apache/arrow-rs#10509) |
| Error, not panic, on a pushed buffer of the wrong length | `ccb268d61` (#24) | `53620e088` (apache/arrow-rs#10564) |
| rustls update for RUSTSEC-2026-0285 | `1525acac1` | `8cfb01c9b` (apache/arrow-rs#11091); lockfile has 0.23.46 |
| thrift 0.23 update | `22ff09c41` (#27) | dependency removed, `1ffd202ae` (apache/arrow-rs#9962) |
| `--all-features` build fixes outside the reader patches | `39bd08f4a` | in the 60.2.0 tree |
| Rustdoc intra-doc link fixes in `arrow-avro` | `3583bad20` | in the 60.2.0 tree |

## Consciously dropped

None.
