// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::cell::OnceCell;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{ArrowDictionaryKeyType, ByteViewType};
use arrow_array::{
    Array, ArrayRef, DictionaryArray, GenericByteViewArray, GenericListViewArray, OffsetSizeTrait,
    UnionArray, downcast_dictionary_array, downcast_run_array,
};
use arrow_buffer::{Buffer, NullBuffer, OffsetBuffer};
use arrow_data::MAX_INLINE_VIEW_LEN;
use arrow_schema::{ArrowError, DataType, UnionFields, UnionMode};

use crate::minify::{SMALL_VIEW_BUFFER, minify};

fn retains_view_data_buffers(array: &dyn Array) -> bool {
    match array.data_type() {
        DataType::Utf8View => !array.as_string_view().data_buffers().is_empty(),
        DataType::BinaryView => !array.as_binary_view().data_buffers().is_empty(),
        DataType::List(_) => retains_view_data_buffers(array.as_list::<i32>().values().as_ref()),
        DataType::LargeList(_) => {
            retains_view_data_buffers(array.as_list::<i64>().values().as_ref())
        }
        DataType::ListView(_) => {
            retains_view_data_buffers(array.as_list_view::<i32>().values().as_ref())
        }
        DataType::LargeListView(_) => {
            retains_view_data_buffers(array.as_list_view::<i64>().values().as_ref())
        }
        DataType::FixedSizeList(_, _) => {
            retains_view_data_buffers(array.as_fixed_size_list().values().as_ref())
        }
        DataType::Map(_, _) => retains_view_data_buffers(array.as_map().entries()),
        DataType::Struct(_) => array
            .as_struct()
            .columns()
            .iter()
            .any(|c| retains_view_data_buffers(c.as_ref())),
        DataType::Union(fields, _) => {
            let union = array.as_union();
            fields
                .iter()
                .any(|(type_id, _)| retains_view_data_buffers(union.child(type_id).as_ref()))
        }
        DataType::Dictionary(_, _) => downcast_dictionary_array! {
            array => retains_view_data_buffers(array.values().as_ref()),
            _ => false,
        },
        DataType::RunEndEncoded(_, _) => downcast_run_array! {
            array => retains_view_data_buffers(array.values().as_ref()),
            _ => false,
        },
        _ => false,
    }
}

/// Compacts `array` with [`minify`] if its nested byte views retain excess or
/// fragmented data buffers; otherwise returns `array` unchanged.
///
/// Top-level `Utf8View` and `BinaryView` arrays are excluded because
/// `InProgressByteViewArray` already compacts them.
pub(super) fn compact_nested_byte_views(array: &ArrayRef) -> Result<ArrayRef, ArrowError> {
    if !matches!(array.data_type(), DataType::Utf8View | DataType::BinaryView)
        && needs_byte_view_compaction(array.as_ref())
    {
        minify(array.as_ref())
    } else {
        Ok(Arc::clone(array))
    }
}

fn needs_byte_view_compaction(array: &dyn Array) -> bool {
    match array.data_type() {
        DataType::Utf8View => byte_view_needs_compaction(array.as_string_view()),
        DataType::BinaryView => byte_view_needs_compaction(array.as_binary_view()),
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            list_needs_compaction(list.offsets(), list.values().as_ref(), list.nulls())
        }
        DataType::LargeList(_) => {
            let list = array.as_list::<i64>();
            list_needs_compaction(list.offsets(), list.values().as_ref(), list.nulls())
        }
        DataType::Map(_, _) => {
            let map = array.as_map();
            list_needs_compaction(map.offsets(), map.entries(), map.nulls())
        }
        DataType::FixedSizeList(_, _) => {
            needs_byte_view_compaction(array.as_fixed_size_list().values().as_ref())
        }
        DataType::Struct(_) => array
            .as_struct()
            .columns()
            .iter()
            .any(|c| needs_byte_view_compaction(c.as_ref())),
        DataType::ListView(_) => list_view_needs_compaction(array.as_list_view::<i32>()),
        DataType::LargeListView(_) => list_view_needs_compaction(array.as_list_view::<i64>()),
        DataType::Union(fields, UnionMode::Sparse) => {
            let union = array.as_union();
            fields
                .iter()
                .any(|(type_id, _)| needs_byte_view_compaction(union.child(type_id).as_ref()))
        }
        DataType::Union(fields, UnionMode::Dense) => {
            dense_union_needs_compaction(array.as_union(), fields)
        }
        DataType::Dictionary(_, _) => downcast_dictionary_array! {
            array => dictionary_needs_compaction(array),
            _ => false,
        },
        DataType::RunEndEncoded(_, _) => downcast_run_array! {
            array => {
                retains_view_data_buffers(array.values().as_ref())
                    && needs_byte_view_compaction(array.values_slice().as_ref())
            }
            _ => false,
        },
        _ => false,
    }
}

fn mostly_unreferenced(referenced: usize, len: usize) -> bool {
    referenced.saturating_mul(2) < len
}

/// Returns `(start, end)` index ranges of non-null slots in `0..len`.
fn valid_ranges(
    len: usize,
    nulls: Option<&NullBuffer>,
) -> impl Iterator<Item = (usize, usize)> + '_ {
    let nulls = nulls.filter(|n| n.null_count() > 0);
    nulls
        .is_none()
        .then_some((0, len))
        .into_iter()
        .chain(nulls.into_iter().flat_map(|n| n.valid_slices()))
}

/// Sums out-of-line byte lengths of non-null views.
fn valid_view_bytes_used<T: ByteViewType + ?Sized>(array: &GenericByteViewArray<T>) -> usize {
    fn sum_slice(views: &[u128]) -> usize {
        // `(1 << 20) * u32::MAX < u64::MAX`, so the inner loop cannot overflow
        // and stays auto-vectorizable without per-element saturating arithmetic.
        views.chunks(1 << 20).fold(0usize, |acc, chunk| {
            let mut sum = 0u64;
            for &v in chunk {
                let len = v as u32;
                sum += u64::from(len > MAX_INLINE_VIEW_LEN) * len as u64;
            }
            acc.saturating_add(usize::try_from(sum).unwrap_or(usize::MAX))
        })
    }

    let views = array.views();
    valid_ranges(views.len(), array.nulls()).fold(0usize, |acc, (start, end)| {
        acc.saturating_add(sum_slice(&views[start..end]))
    })
}

fn byte_view_needs_compaction<T: ByteViewType + ?Sized>(array: &GenericByteViewArray<T>) -> bool {
    let buffers = array.data_buffers();
    if buffers.is_empty() {
        return false;
    }
    let small_buffers = buffers
        .iter()
        .filter(|b| b.len() < SMALL_VIEW_BUFFER)
        .count();
    if small_buffers >= 2 {
        return true;
    }
    let used = valid_view_bytes_used(array);
    if used == 0 {
        return true;
    }
    let size = |b: &Buffer| b.capacity().max(b.len());
    // Fast path: check raw sum without deduplicating shared allocations.
    let total = buffers
        .iter()
        .fold(0usize, |acc, b| acc.saturating_add(size(b)));
    if !mostly_unreferenced(used, total) {
        return false;
    }
    if buffers.len() == 1 {
        return true;
    }
    // `concat` can list the same buffer once per input (e.g. slices of one batch);
    // deduplicate by pointer so shared buffers are not overcounted as wasted space.
    let mut allocations: Vec<_> = buffers.iter().map(|b| (b.data_ptr(), size(b))).collect();
    allocations.sort_unstable_by_key(|&(ptr, _)| ptr);
    allocations.dedup_by(|(p2, s2), (p1, s1)| {
        if p1 == p2 {
            *s1 = (*s1).max(*s2);
            true
        } else {
            false
        }
    });
    let distinct = allocations
        .iter()
        .fold(0usize, |acc, &(_, s)| acc.saturating_add(s));
    mostly_unreferenced(used, distinct)
}

fn child_needs_compaction(child: &dyn Array, referenced: impl FnOnce() -> usize) -> bool {
    retains_view_data_buffers(child)
        && (mostly_unreferenced(referenced(), child.len()) || needs_byte_view_compaction(child))
}

fn list_needs_compaction<O: OffsetSizeTrait>(
    offsets: &OffsetBuffer<O>,
    values: &dyn Array,
    nulls: Option<&NullBuffer>,
) -> bool {
    if !retains_view_data_buffers(values) {
        return false;
    }
    let start = offsets[0].as_usize();
    let end = offsets[offsets.len() - 1].as_usize();
    let sliced;
    let values = if start == 0 && end == values.len() {
        values
    } else {
        sliced = values.slice(start, end - start);
        sliced.as_ref()
    };
    let referenced = valid_ranges(offsets.len() - 1, nulls)
        .map(|(s, e)| (offsets[e] - offsets[s]).as_usize())
        .sum();
    mostly_unreferenced(referenced, values.len()) || needs_byte_view_compaction(values)
}

fn list_view_needs_compaction<O: OffsetSizeTrait>(array: &GenericListViewArray<O>) -> bool {
    child_needs_compaction(array.values().as_ref(), || {
        let (offsets, sizes) = (array.offsets(), array.sizes());
        let (mut total_size, mut min_offset, mut max_end) = (0usize, usize::MAX, 0usize);
        for (start, end) in valid_ranges(array.len(), array.nulls()) {
            for (offset, size) in offsets[start..end].iter().zip(&sizes[start..end]) {
                let (offset, size) = (offset.as_usize(), size.as_usize());
                if size > 0 {
                    total_size = total_size.saturating_add(size);
                    min_offset = min_offset.min(offset);
                    max_end = max_end.max(offset + size);
                }
            }
        }
        total_size.min(max_end.saturating_sub(min_offset))
    })
}

fn dense_union_needs_compaction(array: &UnionArray, fields: &UnionFields) -> bool {
    let dense_rows = OnceCell::new();
    fields.iter().any(|(type_id, _)| {
        let child = array.child(type_id);
        child_needs_compaction(child.as_ref(), || {
            let (count, min, max) =
                dense_rows.get_or_init(|| dense_union_type_rows(array))[type_id as usize];
            if count == 0 {
                0
            } else {
                count.min((max - min) as usize + 1)
            }
        })
    })
}

/// Returns the row count and the minimum and maximum child offset of each type id.
fn dense_union_type_rows(array: &UnionArray) -> [(usize, i32, i32); 128] {
    let offsets = array.offsets().expect("dense union has offsets");
    let mut rows = [(0usize, i32::MAX, i32::MIN); 128];
    for (&type_id, &offset) in array.type_ids().iter().zip(offsets.iter()) {
        let (count, min, max) = &mut rows[type_id as usize];
        *count += 1;
        *min = (*min).min(offset);
        *max = (*max).max(offset);
    }
    rows
}

fn dictionary_needs_compaction<K: ArrowDictionaryKeyType>(array: &DictionaryArray<K>) -> bool {
    let values = array.values();
    child_needs_compaction(values.as_ref(), || {
        let valid_keys = array.len() - array.null_count();
        if mostly_unreferenced(valid_keys, values.len()) {
            valid_keys
        } else {
            array.occupancy().count_set_bits()
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::concat::concat;
    use crate::nullif::nullif;
    use crate::take::take;
    use arrow_array::builder::StringViewBuilder;
    use arrow_array::types::Int32Type;
    use arrow_array::{
        BooleanArray, FixedSizeListArray, Int32Array, LargeListArray, LargeListViewArray,
        ListArray, ListViewArray, MapArray, RunArray, StringViewArray, StructArray, UInt32Array,
    };
    use arrow_buffer::ScalarBuffer;
    use arrow_data::ArrayData;
    use arrow_schema::{Field, Fields};

    fn fixed_len_string_views(num_rows: usize) -> StringViewArray {
        let mut builder = StringViewBuilder::with_capacity(num_rows)
            .with_fixed_block_size((num_rows * 100) as u32);
        for i in 0..num_rows {
            builder.append_value(format!("{i:0100}"));
        }
        builder.finish()
    }

    fn inline_string_views(num_rows: usize) -> StringViewArray {
        StringViewArray::from_iter_values((0..num_rows).map(|i| format!("s{i:04}")))
    }

    fn view_field(nullable: bool) -> Arc<Field> {
        Arc::new(Field::new_list_field(DataType::Utf8View, nullable))
    }

    fn make_list(values: ArrayRef, nulls: Option<NullBuffer>) -> ArrayRef {
        let len = values.len();
        let nullable = nulls.is_some();
        Arc::new(ListArray::new(
            view_field(nullable),
            OffsetBuffer::from_lengths(std::iter::repeat_n(1, len)),
            values,
            nulls,
        ))
    }

    fn make_list_view(values: ArrayRef) -> ArrayRef {
        let len = values.len();
        Arc::new(ListViewArray::new(
            view_field(false),
            ScalarBuffer::from_iter(0..len as i32),
            ScalarBuffer::from(vec![1i32; len]),
            values,
            None,
        ))
    }

    fn int_view_union_fields() -> UnionFields {
        UnionFields::try_new(
            [0, 1],
            [
                Field::new("int", DataType::Int32, false),
                Field::new("view", DataType::Utf8View, false),
            ],
        )
        .unwrap()
    }

    fn make_dense_union(views: &StringViewArray) -> ArrayRef {
        let num_rows = views.len();
        Arc::new(
            UnionArray::try_new(
                int_view_union_fields(),
                ScalarBuffer::from_iter((0..num_rows).map(|i| i8::from(i % 2 == 0))),
                Some(ScalarBuffer::from_iter(
                    (0..num_rows).map(|i| (i / 2) as i32),
                )),
                vec![
                    Arc::new(Int32Array::from_iter_values(0..(num_rows / 2) as i32)),
                    Arc::new(views.slice(0, num_rows / 2)),
                ],
            )
            .unwrap(),
        )
    }

    fn view_buffer_bytes(array: &dyn Array) -> usize {
        fn visit(data: &ArrayData) -> usize {
            let own: usize = match data.data_type() {
                DataType::Utf8View | DataType::BinaryView => {
                    data.buffers()[1..].iter().map(|b| b.capacity()).sum()
                }
                _ => 0,
            };
            own + data.child_data().iter().map(visit).sum::<usize>()
        }
        visit(&array.to_data())
    }

    fn compact_and_check(array: &ArrayRef) -> ArrayRef {
        let out = compact_nested_byte_views(array).unwrap();
        out.to_data().validate_full().unwrap();
        assert_eq!(out.as_ref(), array.as_ref());
        out
    }

    #[test]
    fn test_skips_top_level_and_non_view_arrays() {
        let sparse_str: ArrayRef = Arc::new(fixed_len_string_views(1000).slice(0, 10));
        let sparse_bin: ArrayRef =
            Arc::new(fixed_len_string_views(1000).to_binary_view().slice(0, 10));
        let sliced_int_list: ArrayRef = Arc::new(
            ListArray::new(
                Arc::new(Field::new_list_field(DataType::Int32, false)),
                OffsetBuffer::from_lengths(std::iter::repeat_n(1, 1000)),
                Arc::new(Int32Array::from_iter_values(0..1000)),
                None,
            )
            .slice(0, 10),
        );
        let sliced_int_ree: ArrayRef = Arc::new(
            RunArray::<Int32Type>::try_new(
                &Int32Array::from_iter_values(1..=1000),
                &Int32Array::from_iter_values(0..1000),
            )
            .unwrap()
            .slice(0, 10),
        );

        for arr in [sparse_str, sparse_bin, sliced_int_list, sliced_int_ree] {
            assert!(Arc::ptr_eq(&compact_and_check(&arr), &arr));
        }
    }

    #[test]
    fn test_byte_view_compaction_threshold() {
        let list = make_list(Arc::new(fixed_len_string_views(1000)), None);

        // >= 50% referenced keeps the exact original Arc.
        for kept in [600u32, 500u32] {
            let taken = take(list.as_ref(), &UInt32Array::from_iter_values(0..kept), None).unwrap();
            let out = compact_and_check(&taken);
            assert!(Arc::ptr_eq(&out, &taken), "expected no-op at {kept} rows");
        }

        // < 50% referenced compacts.
        let taken = take(
            list.as_ref(),
            &UInt32Array::from_iter_values(0..499u32),
            None,
        )
        .unwrap();
        let out = compact_and_check(&taken);
        assert!(!Arc::ptr_eq(&out, &taken));
        assert!(view_buffer_bytes(out.as_ref()) < 55_000);
    }

    #[test]
    fn test_inline_only_views_drop_leftover_buffers() {
        let mut builder = StringViewBuilder::new();
        for i in 0..900 {
            builder.append_value(format!("{i:0100}"));
        }
        for i in 0..100 {
            builder.append_value(format!("short{i:03}"));
        }
        let mixed = make_list(Arc::new(builder.finish()), None);
        let inline_only = take(
            mixed.as_ref(),
            &UInt32Array::from_iter_values(900..1000u32),
            None,
        )
        .unwrap();

        let out = compact_and_check(&inline_only);
        assert!(
            out.as_list::<i32>()
                .values()
                .as_string_view()
                .data_buffers()
                .is_empty()
        );
    }

    #[test]
    fn test_null_views_excluded_from_used_bytes() {
        let views = fixed_len_string_views(1000);
        let mask = BooleanArray::from_iter((0..1000).map(|i| Some(i % 10 != 0)));
        let nullable_views = nullif(&views, &mask).unwrap();
        let struct_with_nulls: ArrayRef = Arc::new(StructArray::new(
            Fields::from(vec![Field::new("v", DataType::Utf8View, true)]),
            vec![nullable_views],
            None,
        ));

        let out = compact_and_check(&struct_with_nulls);
        assert!(view_buffer_bytes(out.as_ref()) < 15_000);
    }

    #[test]
    fn test_merges_multiple_small_buffers() {
        let one_small = make_list(Arc::new(fixed_len_string_views(1)), None);
        assert!(Arc::ptr_eq(&compact_and_check(&one_small), &one_small));

        let parts: Vec<ArrayRef> = (0..50)
            .map(|_| make_list(Arc::new(fixed_len_string_views(1)), None))
            .collect();
        let refs: Vec<&dyn Array> = parts.iter().map(|a| a.as_ref()).collect();
        let many_small = concat(&refs).unwrap();

        let out = compact_and_check(&many_small);
        let out_views = out.as_list::<i32>().values().as_string_view();
        assert_eq!(out_views.data_buffers().len(), 1);
        assert!(view_buffer_bytes(out.as_ref()) < 10_000);
    }

    #[test]
    fn test_shared_buffer_deduplication() {
        let list = make_list(Arc::new(fixed_len_string_views(1000)), None);

        // Dense slices repeat one shared buffer in `data_buffers`, but every byte is used.
        let dense_slices: Vec<ArrayRef> = (0..10).map(|i| list.slice(i * 100, 100)).collect();
        let dense_refs: Vec<&dyn Array> = dense_slices.iter().map(|a| a.as_ref()).collect();
        let dense_concat = concat(&dense_refs).unwrap();
        assert!(Arc::ptr_eq(
            &compact_and_check(&dense_concat),
            &dense_concat
        ));

        // Sparse slices (< 50% of the shared buffer) still compact.
        let slice_a = list.slice(0, 100);
        let slice_b = list.slice(500, 100);
        let sparse_concat = concat(&[slice_a.as_ref(), slice_b.as_ref()]).unwrap();
        let out = compact_and_check(&sparse_concat);
        assert!(view_buffer_bytes(out.as_ref()) < 25_000);
    }

    #[test]
    fn test_list_sliced_and_null_rows() {
        let views: ArrayRef = Arc::new(fixed_len_string_views(1000));
        let list = make_list(Arc::clone(&views), None);

        let dense_slice = list.slice(100, 600);
        assert!(Arc::ptr_eq(&compact_and_check(&dense_slice), &dense_slice));

        let sparse_slice = list.slice(100, 100);
        assert!(view_buffer_bytes(compact_and_check(&sparse_slice).as_ref()) < 15_000);

        let null_heavy_list = make_list(
            views,
            Some(NullBuffer::from_iter((0..1000).map(|i| i % 20 == 0))),
        );
        assert!(view_buffer_bytes(compact_and_check(&null_heavy_list).as_ref()) < 10_000);
    }

    #[test]
    fn test_sparse_containers_compact() {
        let num_rows = 1000;
        let str_views = fixed_len_string_views(num_rows);
        let bin_views = str_views.clone().to_binary_view();
        let sparse_idx = UInt32Array::from_iter_values((0..num_rows as u32).step_by(10));

        let map_entries = StructArray::new(
            Fields::from(vec![
                Field::new("keys", DataType::Int32, false),
                Field::new("values", DataType::Utf8View, false),
            ]),
            vec![
                Arc::new(Int32Array::from_iter_values(0..num_rows as i32)),
                Arc::new(str_views.clone()),
            ],
            None,
        );
        let inner_struct = StructArray::new(
            Fields::from(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("v", DataType::Utf8View, false),
            ]),
            vec![
                Arc::new(Int32Array::from_iter_values(0..num_rows as i32)),
                Arc::new(str_views.clone()),
            ],
            None,
        );

        let containers: Vec<(&str, ArrayRef)> = vec![
            (
                "list_bin",
                Arc::new(ListArray::new(
                    Arc::new(Field::new_list_field(DataType::BinaryView, false)),
                    OffsetBuffer::from_lengths(std::iter::repeat_n(1, num_rows)),
                    Arc::new(bin_views),
                    None,
                )),
            ),
            (
                "large_list",
                Arc::new(LargeListArray::new(
                    view_field(false),
                    OffsetBuffer::new((0..=num_rows as i64).collect()),
                    Arc::new(str_views.clone()),
                    None,
                )),
            ),
            (
                "fsl",
                Arc::new(FixedSizeListArray::new(
                    view_field(false),
                    1,
                    Arc::new(str_views.clone()),
                    None,
                )),
            ),
            (
                "map",
                Arc::new(MapArray::new(
                    Arc::new(Field::new(
                        "entries",
                        map_entries.data_type().clone(),
                        false,
                    )),
                    OffsetBuffer::from_lengths(std::iter::repeat_n(1, num_rows)),
                    map_entries,
                    None,
                    false,
                )),
            ),
            ("struct", Arc::new(inner_struct.clone())),
            (
                "list_struct",
                Arc::new(ListArray::new(
                    Arc::new(Field::new_list_field(
                        inner_struct.data_type().clone(),
                        false,
                    )),
                    OffsetBuffer::from_lengths(std::iter::repeat_n(1, num_rows)),
                    Arc::new(inner_struct),
                    None,
                )),
            ),
            ("list_view", make_list_view(Arc::new(str_views.clone()))),
            (
                "large_list_view",
                Arc::new(LargeListViewArray::new(
                    view_field(false),
                    ScalarBuffer::from_iter(0..num_rows as i64),
                    ScalarBuffer::from(vec![1i64; num_rows]),
                    Arc::new(str_views.clone()),
                    None,
                )),
            ),
            (
                "sparse_union",
                Arc::new(
                    UnionArray::try_new(
                        int_view_union_fields(),
                        ScalarBuffer::from(vec![1i8; num_rows]),
                        None,
                        vec![
                            Arc::new(Int32Array::from_iter_values(0..num_rows as i32)),
                            Arc::new(str_views.clone()),
                        ],
                    )
                    .unwrap(),
                ),
            ),
            (
                "dict",
                Arc::new(DictionaryArray::<Int32Type>::new(
                    Int32Array::from_iter_values(0..num_rows as i32),
                    Arc::new(str_views.clone()),
                )),
            ),
            (
                "ree",
                Arc::new(
                    RunArray::<Int32Type>::try_new(
                        &Int32Array::from_iter_values(1..=num_rows as i32),
                        &str_views,
                    )
                    .unwrap(),
                ),
            ),
        ];

        for (name, arr) in &containers {
            let taken = take(arr.as_ref(), &sparse_idx, None).unwrap();
            let out = compact_and_check(&taken);
            assert!(
                view_buffer_bytes(out.as_ref()) < 15_000,
                "expected {name} to compact"
            );
        }
    }

    #[test]
    fn test_dictionary_compaction() {
        let num_rows = 1000;
        let views: ArrayRef = Arc::new(fixed_len_string_views(num_rows));
        let dict: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::from_iter_values(0..num_rows as i32),
            Arc::clone(&views),
        ));

        let dense = take(
            dict.as_ref(),
            &UInt32Array::from_iter_values(0..600u32),
            None,
        )
        .unwrap();
        assert!(Arc::ptr_eq(&compact_and_check(&dense), &dense));

        let repeated_keys: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::from_iter_values((0..2000).map(|i| i % 100)),
            Arc::clone(&views),
        ));
        assert!(view_buffer_bytes(compact_and_check(&repeated_keys).as_ref()) < 15_000);

        let nullable_sparse: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::from_iter((0..2000).map(|i| (i % 2 == 0).then_some((i / 2) % 100))),
            Arc::clone(&views),
        ));
        assert!(view_buffer_bytes(compact_and_check(&nullable_sparse).as_ref()) < 15_000);

        let nullable_dense: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::from_iter((0..1000).map(|i| (i < 600).then_some(i))),
            Arc::clone(&views),
        ));
        assert!(Arc::ptr_eq(
            &compact_and_check(&nullable_dense),
            &nullable_dense
        ));

        let empty_values: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::new_null(10),
            views.slice(0, 0),
        ));
        assert_eq!(
            view_buffer_bytes(compact_and_check(&empty_values).as_ref()),
            0
        );
    }

    #[test]
    fn test_list_view_compaction() {
        let num_rows = 1000;
        let views: ArrayRef = Arc::new(fixed_len_string_views(num_rows));
        let list_view = make_list_view(Arc::clone(&views));

        let dense = take(
            list_view.as_ref(),
            &UInt32Array::from_iter_values(0..600u32),
            None,
        )
        .unwrap();
        assert!(Arc::ptr_eq(&compact_and_check(&dense), &dense));

        // Many rows referencing a narrow span of `values` still compact.
        let repeated_span: ArrayRef = Arc::new(ListViewArray::new(
            view_field(false),
            ScalarBuffer::from_iter((0..num_rows).map(|i| (i % 100) as i32)),
            ScalarBuffer::from(vec![1i32; num_rows]),
            Arc::clone(&views),
            None,
        ));
        assert!(view_buffer_bytes(compact_and_check(&repeated_span).as_ref()) < 15_000);

        let null_mask = BooleanArray::from_iter((0..num_rows).map(|i| Some(i % 10 != 0)));
        let nullable = nullif(list_view.as_ref(), &null_mask).unwrap();
        assert!(view_buffer_bytes(compact_and_check(&nullable).as_ref()) < 15_000);

        let empty_values: ArrayRef = Arc::new(ListViewArray::new(
            view_field(false),
            ScalarBuffer::from(vec![0i32; 10]),
            ScalarBuffer::from(vec![0i32; 10]),
            views.slice(0, 0),
            None,
        ));
        assert_eq!(
            view_buffer_bytes(compact_and_check(&empty_values).as_ref()),
            0
        );
    }

    #[test]
    fn test_dense_union_compaction() {
        let num_rows = 1000;
        let views = fixed_len_string_views(num_rows);
        let union = make_dense_union(&views);

        let dense = union.slice(0, 600);
        assert!(Arc::ptr_eq(&compact_and_check(&dense), &dense));

        // 50 `Int32` rows + 50 `Utf8View` rows out of 500 `Utf8View` child rows.
        let sparse = union.slice(0, 100);
        assert!(view_buffer_bytes(compact_and_check(&sparse).as_ref()) < 10_000);

        // Zero rows selecting the `Utf8View` child drops its retained data buffer.
        let all_ints: ArrayRef = Arc::new(
            UnionArray::try_new(
                int_view_union_fields(),
                ScalarBuffer::from(vec![0i8; 100]),
                Some(ScalarBuffer::from_iter(0..100i32)),
                vec![
                    Arc::new(Int32Array::from_iter_values(0..100)),
                    Arc::new(views.slice(0, 500)),
                ],
            )
            .unwrap(),
        );
        assert_eq!(view_buffer_bytes(compact_and_check(&all_ints).as_ref()), 0);

        // Many rows referencing a narrow span of the `Utf8View` child still compact.
        let repeated_span: ArrayRef = Arc::new(
            UnionArray::try_new(
                int_view_union_fields(),
                ScalarBuffer::from(vec![1i8; 1000]),
                Some(ScalarBuffer::from_iter((0..1000i32).map(|i| i % 50))),
                vec![
                    Arc::new(Int32Array::from_iter_values(0..1)),
                    Arc::new(views.slice(0, 500)),
                ],
            )
            .unwrap(),
        );
        assert!(view_buffer_bytes(compact_and_check(&repeated_span).as_ref()) < 10_000);
    }

    #[test]
    fn test_run_end_encoded_slice_compaction() {
        let num_rows = 1000;
        let ree: ArrayRef = Arc::new(
            RunArray::<Int32Type>::try_new(
                &Int32Array::from_iter_values(1..=num_rows as i32),
                &fixed_len_string_views(num_rows),
            )
            .unwrap(),
        );

        let dense = ree.slice(0, 600);
        assert!(Arc::ptr_eq(&compact_and_check(&dense), &dense));

        let sparse = ree.slice(100, 100);
        assert!(view_buffer_bytes(compact_and_check(&sparse).as_ref()) < 15_000);
    }

    #[test]
    fn test_inline_only_containers_skip_compaction() {
        let num_rows = 1000;
        let inline_views: ArrayRef = Arc::new(inline_string_views(num_rows));

        let inline_sparse: Vec<ArrayRef> = vec![
            Arc::new(DictionaryArray::<Int32Type>::new(
                Int32Array::from_iter_values(0..10),
                Arc::clone(&inline_views),
            )),
            Arc::new(ListViewArray::new(
                view_field(false),
                ScalarBuffer::from_iter(0..10i32),
                ScalarBuffer::from(vec![1i32; 10]),
                Arc::clone(&inline_views),
                None,
            )),
            Arc::new(
                UnionArray::try_new(
                    int_view_union_fields(),
                    ScalarBuffer::from(vec![1i8; 10]),
                    Some(ScalarBuffer::from_iter(0..10i32)),
                    vec![
                        Arc::new(Int32Array::from_iter_values(0..10)),
                        Arc::clone(&inline_views),
                    ],
                )
                .unwrap(),
            ),
            make_list(
                inline_views,
                Some(NullBuffer::from_iter((0..num_rows).map(|i| i % 20 == 0))),
            ),
        ];

        for arr in inline_sparse {
            assert!(Arc::ptr_eq(&compact_and_check(&arr), &arr));
        }
    }
}
