// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::any::Any;
use std::sync::Arc;

use arrow_buffer::bit_util::apply_bitwise_unary_op;
use arrow_buffer::{ArrowNativeType, BooleanBufferBuilder, NullBuffer, RunEndBuffer, ScalarBuffer};
use arrow_data::{ArrayData, ArrayDataBuilder};
use arrow_schema::{ArrowError, DataType, Field, FieldRef};

use crate::{
    Array, ArrayAccessor, ArrayRef, PrimitiveArray,
    builder::StringRunBuilder,
    make_array,
    run_iterator::RunArrayIter,
    types::{Int16Type, Int32Type, Int64Type, RunEndIndexType},
};

/// Recursively applies a function to the values of a RunEndEncoded array, preserving the run structure.
///
/// # Example
///
/// ```ignore
/// let result = ree_recurse!(array, Int32Type, my_function)?;
/// ```
///
/// This macro is useful for implementing functions that should work on the logical values
/// of a REE array while preserving the run-end encoding structure.
#[macro_export]
macro_rules! ree_map {
    ($array:expr, $run_type:ty, $func:expr) => {{
        let ree = $array.as_run_opt::<$run_type>().unwrap();
        let inner_values = $func(ree.values().as_ref())?;
        Ok(std::sync::Arc::new(ree.with_values(inner_values)))
    }};
}

/// An array of [run-end encoded values].
///
/// This encoding is variation on [run-length encoding (RLE)] and is good for representing
/// data containing the same values repeated consecutively.
///
/// A [`RunArray`] consists of a `run_ends` buffer and a `values` array of equivalent
/// lengths. The `run_ends` buffer stores the indexes at which the run ends. The
/// `values` array stores the corresponding value of each run. The below example
/// illustrates how a logical array is represented by a [`RunArray`]:
///
/// ```text
/// ┌ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─┐
///   ┌─────────────────┐  ┌─────────┐       ┌─────────────────┐
/// │ │        A        │  │    2    │ │     │        A        │
///   ├─────────────────┤  ├─────────┤       ├─────────────────┤
/// │ │        D        │  │    3    │ │     │        A        │    run length of 'A' = run_ends[0] - 0 = 2
///   ├─────────────────┤  ├─────────┤       ├─────────────────┤
/// │ │        B        │  │    6    │ │     │        D        │    run length of 'D' = run_ends[1] - run_ends[0] = 1
///   └─────────────────┘  └─────────┘       ├─────────────────┤
/// │        values          run_ends  │     │        B        │
///                                          ├─────────────────┤
/// └ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─┘     │        B        │
///                                          ├─────────────────┤
///                RunArray                  │        B        │    run length of 'B' = run_ends[2] - run_ends[1] = 3
///          offset = 0, len = 6             └─────────────────┘
///
///                                             Logical array
///                                                Contents
/// ```
///
/// # `offset` and `len`
///
/// The [`Array::len`] and [`Array::offset`] for a `RunArray` refer to the
/// **logical** length, not the `run_ends` and `values` child arrays. In the
/// example above the `RunArray` has length `6` even though `run_ends` and
/// `values` each contain `3` elements.
///
/// The values in `run_ends` represent indexes of the *unsliced* logical array.
/// This allows zero-copy [`RunArray::slice`]: `run_ends` and `values` are left
/// untouched and only `offset` and `len` are adjusted.
///
/// A [`RunArray`] must satisfy the following invariants:
///
/// * every run end is greater than zero and `run_ends` is strictly increasing
/// * `run_ends` has no null values
/// * `run_ends` and `values` have the same length
/// * if `len > 0`, the last run end is greater than or equal to `offset + len`.
///
/// Note an empty `RunArray` (`len == 0`) is valid even when `run_ends` is empty
/// or its last run end is less than `offset`. Note this is more permissive than
/// the Arrow C++ implementation.
///
/// The example below shows the same array as above after calling `slice(1, 3)`
///
/// ```text
/// ┌ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─┐
///   ┌─────────────────┐  ┌─────────┐       ┌ ─ ─ ─ ─ ─ ─ ─ ─ ┐
/// │ │        A        │  │    2    │ │              A             logical index 0: before offset, not visible
///   ├─────────────────┤  ├─────────┤       ┌─────────────────┐ ◄── offset = 1
/// │ │        D        │  │    3    │ │     │        A        │    logical index 1 < run_ends[0] = 2, so 'A'
///   ├─────────────────┤  ├─────────┤       ├─────────────────┤
/// │ │        B        │  │    6    │ │     │        D        │    logical index 2 < run_ends[1] = 3, so 'D'
///   └─────────────────┘  └─────────┘       ├─────────────────┤
/// │        values          run_ends  │     │        B        │    logical index 3 < run_ends[2] = 6, so 'B'
///                                          └─────────────────┘ ◄── offset + len = 4
/// └ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─┘              B             logical index 4: after offset + len, not visible
///                                          ├ ─ ─ ─ ─ ─ ─ ─ ─ ┤
///                RunArray                           B             logical index 5: after offset + len, not visible
///          offset = 1, len = 3             └ ─ ─ ─ ─ ─ ─ ─ ─ ┘
///
///                                             Logical array
///                                                Contents
/// ```
///
/// # Sliced child arrays
///
/// [`RunArray::slice`] doesn't slice child arrays, but a `RunArray` may be
/// built (for example from [`ArrayData`]) from child arrays that are already
/// sliced. In that case each child's own `offset` and `len` are respected,
/// independently of the logical `offset` and `len` of the `RunArray`:
///
/// * Run `i` ends at `run_ends.value(i)`, the `i`th (logical) element
/// * The value of run `i` is `values.value(i)`, the `i`th (logical) element
///
/// [run-end encoded values]: https://arrow.apache.org/docs/format/Columnar.html#run-end-encoded-layout
/// [run-length encoding (RLE)]: https://en.wikipedia.org/wiki/Run-length_encoding
pub struct RunArray<R: RunEndIndexType> {
    data_type: DataType,
    run_ends: RunEndBuffer<R::Native>,
    values: ArrayRef,
}

impl<R: RunEndIndexType> Clone for RunArray<R> {
    fn clone(&self) -> Self {
        Self {
            data_type: self.data_type.clone(),
            run_ends: self.run_ends.clone(),
            values: self.values.clone(),
        }
    }
}

impl<R: RunEndIndexType> RunArray<R> {
    /// Calculates the logical length of the array encoded by treating the `run_ends`
    /// array as if it were a [`RunEndBuffer`].
    pub fn logical_len(run_ends: &PrimitiveArray<R>) -> usize {
        let len = run_ends.len();
        if len == 0 {
            return 0;
        }
        run_ends.value(len - 1).as_usize()
    }

    /// Attempts to create a [`RunArray`] using the given `run_ends` and `values`.
    ///
    /// Uses default field names (`"run_ends"` non-nullable, `"values"` nullable).
    /// To customize the child fields (such as field names, metadata, or value
    /// nullability), use [`Self::try_new_with_fields`].
    ///
    /// The resulting array is unsliced: its logical offset is `0` and its logical
    /// length is the last value of `run_ends` (or `0` if `run_ends` is empty).
    ///
    /// # Errors
    ///
    /// Returns an error if the [`RunArray` invariants] are not satisfied:
    ///
    /// - If `run_ends` and `values` have different lengths
    /// - If `run_ends` has any null values
    /// - If `run_ends` doesn't consist of strictly increasing positive integers
    /// - If the last value of `run_ends` cannot be represented as `usize`
    ///
    /// [`RunArray` invariants]: RunArray#offset-and-len
    pub fn try_new(run_ends: &PrimitiveArray<R>, values: &dyn Array) -> Result<Self, ArrowError> {
        if run_ends.len() != values.len() {
            return Err(ArrowError::InvalidArgumentError(format!(
                "The run_ends array length should be the same as values array length. Run_ends array length is {}, values array length is {}",
                run_ends.len(),
                values.len()
            )));
        }

        if run_ends.null_count() != 0 {
            return Err(ArrowError::InvalidArgumentError(
                "Found null values in run_ends array. The run_ends array should not have null values."
                    .to_string(),
            ));
        }

        let logical_len = Self::validate_run_ends(run_ends.values())?;

        let data_type = DataType::RunEndEncoded(
            Arc::new(Field::new(
                Field::REE_RUN_ENDS_FIELD_DEFAULT_NAME,
                run_ends.data_type().clone(),
                false,
            )),
            Arc::new(Field::new(
                Field::REE_VALUES_FIELD_DEFAULT_NAME,
                values.data_type().clone(),
                true,
            )),
        );

        // Safety: validated above that the run ends are strictly increasing, strictly
        // positive integers, so the last value equals the logical length.
        let run_ends_buffer =
            unsafe { RunEndBuffer::new_unchecked(run_ends.values().clone(), 0, logical_len) };

        Ok(Self {
            data_type,
            run_ends: run_ends_buffer,
            values: values.to_arc(),
        })
    }

    /// Attempts to create a [`RunArray`] using the provided `run_ends_field`, `values_field`,
    /// `run_ends`, and `values`.
    ///
    /// Unlike [`Self::try_new`], this constructor allows specifying custom field names,
    /// metadata, and nullability for the run-ends and values child fields.
    ///
    /// The resulting array is unsliced: its logical offset is `0` and its logical
    /// length is the last value of `run_ends` (or `0` if `run_ends` is empty).
    ///
    /// # Errors
    ///
    /// Returns an error if the fields or [`RunArray` invariants] are not satisfied:
    ///
    /// - `run_ends_field` is nullable
    /// - `run_ends_field.data_type()` does not equal `R::DATA_TYPE`
    /// - `values_field.data_type()` does not equal `values.data_type()`
    /// - `values_field` is non-nullable and `values` contains logical nulls
    /// - `run_ends` and `values` have different lengths
    /// - `run_ends` does not consist of strictly increasing positive integers
    /// - the last value of `run_ends` cannot be represented as `usize`
    ///
    /// # Example
    ///
    /// ```
    /// # use std::sync::Arc;
    /// # use arrow_array::{Array, ArrayRef, RunArray, StringArray};
    /// # use arrow_array::types::Int32Type;
    /// # use arrow_buffer::ScalarBuffer;
    /// # use arrow_schema::{DataType, Field};
    /// let run_ends_field = Arc::new(Field::new("ends", DataType::Int32, false));
    /// let values_field = Arc::new(
    ///     Field::new("vals", DataType::Utf8, false).with_metadata([("k", "v")]),
    /// );
    /// let run_ends = ScalarBuffer::from(vec![2, 3, 5]);
    /// let values: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "c"]));
    ///
    /// let array = RunArray::<Int32Type>::try_new_with_fields(
    ///     Arc::clone(&run_ends_field),
    ///     Arc::clone(&values_field),
    ///     run_ends,
    ///     values,
    /// )
    /// .unwrap();
    ///
    /// assert_eq!(array.len(), 5);
    /// assert_eq!(array.run_ends_field(), &run_ends_field);
    /// assert_eq!(array.values_field(), &values_field);
    /// ```
    ///
    /// [`RunArray` invariants]: RunArray#offset-and-len
    pub fn try_new_with_fields(
        run_ends_field: FieldRef,
        values_field: FieldRef,
        run_ends: ScalarBuffer<R::Native>,
        values: ArrayRef,
    ) -> Result<Self, ArrowError> {
        if run_ends_field.is_nullable() {
            return Err(ArrowError::InvalidArgumentError(
                "The nullable should be set to false for the field defining run_ends array."
                    .to_string(),
            ));
        }

        if run_ends_field.data_type() != &R::DATA_TYPE {
            return Err(ArrowError::InvalidArgumentError(format!(
                "RunArray expected run_ends data type {} got {} for {:?}",
                R::DATA_TYPE,
                run_ends_field.data_type(),
                run_ends_field.name()
            )));
        }

        if values_field.data_type() != values.data_type() {
            return Err(ArrowError::InvalidArgumentError(format!(
                "RunArray expected values data type {} got {} for {:?}",
                values_field.data_type(),
                values.data_type(),
                values_field.name()
            )));
        }

        if run_ends.len() != values.len() {
            return Err(ArrowError::InvalidArgumentError(format!(
                "The run_ends array length should be the same as values array length. Run_ends array length is {}, values array length is {}",
                run_ends.len(),
                values.len()
            )));
        }

        if !values_field.is_nullable() && values.logical_null_count() != 0 {
            return Err(ArrowError::InvalidArgumentError(format!(
                "Non-nullable values field of RunArray {:?} cannot contain nulls",
                values_field.name()
            )));
        }

        let logical_len = Self::validate_run_ends(&run_ends)?;
        let data_type = DataType::RunEndEncoded(run_ends_field, values_field);

        // Safety: validated above that the run ends are strictly increasing, strictly
        // positive integers, so the last value equals the logical length.
        let run_ends_buffer = unsafe { RunEndBuffer::new_unchecked(run_ends, 0, logical_len) };

        Ok(Self {
            data_type,
            run_ends: run_ends_buffer,
            values,
        })
    }

    fn validate_run_ends(run_ends: &[R::Native]) -> Result<usize, ArrowError> {
        let Some(&first) = run_ends.first() else {
            return Ok(0);
        };

        let mut prev_value = first;
        if prev_value <= R::Native::usize_as(0) {
            return Err(ArrowError::InvalidArgumentError(format!(
                "The values in run_ends array should be strictly positive. Found value {prev_value:?} at index 0 that does not match the criteria."
            )));
        }

        for (ix, &run_end) in run_ends.iter().enumerate().skip(1) {
            if run_end <= prev_value {
                return Err(ArrowError::InvalidArgumentError(format!(
                    "The values in run_ends array should be strictly increasing. Found value {run_end:?} at index {ix} with previous value {prev_value:?} that does not match the criteria."
                )));
            }
            prev_value = run_end;
        }

        prev_value.to_usize().ok_or_else(|| {
            ArrowError::InvalidArgumentError(format!(
                "Run end value {prev_value:?} exceeds usize::MAX"
            ))
        })
    }

    /// Create a new [`RunArray`] from the provided parts, without validation
    ///
    /// # Safety
    ///
    /// `data_type` must be [`DataType::RunEndEncoded`], its fields and `values`
    /// must satisfy the field and nullability constraints checked by
    /// [`Self::try_new_with_fields`], and `run_ends` and `values` must satisfy
    /// the [`RunArray` invariants].
    ///
    /// [`RunArray` invariants]: RunArray#offset-and-len
    pub unsafe fn new_unchecked(
        data_type: DataType,
        run_ends: RunEndBuffer<R::Native>,
        values: ArrayRef,
    ) -> Self {
        if cfg!(feature = "force_validate") {
            match &data_type {
                DataType::RunEndEncoded(run_ends, values_field) => {
                    assert!(!run_ends.is_nullable(), "run_ends should not be nullable");
                    assert_eq!(
                        run_ends.data_type(),
                        &R::DATA_TYPE,
                        "Incorrect run ends type"
                    );
                    assert_eq!(
                        values_field.data_type(),
                        values.data_type(),
                        "Incorrect values type"
                    );
                }
                _ => {
                    panic!(
                        "Invalid data type {data_type:?} for RunArray. Should be DataType::RunEndEncoded"
                    );
                }
            }

            let run_array = Self {
                data_type,
                run_ends,
                values,
            };

            // Safety: `validate_data` checks below
            //    1. The given array data has exactly two child arrays.
            //    2. The first child array (run_ends) has valid data type.
            //    3. run_ends array does not have null values
            //    4. run_ends array has non-zero and strictly increasing values.
            //    5. The length of run_ends array and values array are the same.
            run_array
                .to_data()
                .validate_data()
                .expect("RunArray data should be valid");

            return run_array;
        }

        Self {
            data_type,
            run_ends,
            values,
        }
    }

    /// Deconstruct this array into its constituent parts
    pub fn into_parts(self) -> (DataType, RunEndBuffer<R::Native>, ArrayRef) {
        (self.data_type, self.run_ends, self.values)
    }

    /// The field that describes the run ends of this array.
    pub fn run_ends_field(&self) -> &FieldRef {
        match &self.data_type {
            DataType::RunEndEncoded(f, _) => f,
            _ => unreachable!(),
        }
    }

    /// The field that describes the values of this array.
    pub fn values_field(&self) -> &FieldRef {
        match &self.data_type {
            DataType::RunEndEncoded(_, f) => f,
            _ => unreachable!(),
        }
    }

    /// Returns a reference to the [`RunEndBuffer`].
    pub fn run_ends(&self) -> &RunEndBuffer<R::Native> {
        &self.run_ends
    }

    /// Returns a reference to the values array.
    ///
    /// Any slicing of this [`RunArray`] array is **not** applied to the returned
    /// values here and must be handled separately.
    pub fn values(&self) -> &ArrayRef {
        &self.values
    }

    /// Returns a new [`RunArray`] with the same `run_ends` and the supplied `values`.
    ///
    /// # Panics
    ///
    /// Panics if `values.len()` does not equal `self.values().len()`.
    ///
    /// # Example
    ///
    /// ```
    /// # use std::sync::Arc;
    /// # use arrow_array::{RunArray, Int32Array, StringArray, ArrayRef,Array};
    /// # use arrow_array::types::Int32Type;
    /// // A RunArray logically representing ["a", "a", "b", "c", "c"]
    /// let run_ends = Int32Array::from(vec![2, 3, 5]);
    /// let values: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "c"]));
    /// let run_array = RunArray::<Int32Type>::try_new(&run_ends, &values).unwrap();
    ///
    /// // Swap in new values while keeping the same run pattern.
    /// // The result logically represents ["x", "x", "y", "z", "z"].
    /// let new_values: ArrayRef = Arc::new(StringArray::from(vec!["x", "y", "z"]));
    /// let new_run_array = run_array.with_values(new_values);
    ///
    /// assert_eq!(new_run_array.len(), 5);
    /// assert_eq!(new_run_array.run_ends().values(), &[2, 3, 5]);
    /// ```
    pub fn with_values(&self, values: ArrayRef) -> Self {
        assert_eq!(values.len(), self.values.len());
        let (run_ends_field, values_field) = match &self.data_type {
            DataType::RunEndEncoded(r, v) => {
                let new_v = Arc::new(Field::new(
                    v.name(),
                    values.data_type().clone(),
                    v.is_nullable(),
                ));
                (r, new_v)
            }
            _ => unreachable!("RunArray should have type RunEndEncoded"),
        };
        let data_type = DataType::RunEndEncoded(Arc::clone(run_ends_field), values_field);

        Self {
            data_type,
            run_ends: self.run_ends.clone(),
            values,
        }
    }

    /// Similar to [`values`] but accounts for logical slicing, returning only the values
    /// that are part of the logical slice of this array.
    ///
    /// [`values`]: Self::values
    pub fn values_slice(&self) -> ArrayRef {
        if self.is_empty() {
            return self.values.slice(0, 0);
        }
        let start = self.get_start_physical_index();
        let end = self.get_end_physical_index();
        self.values.slice(start, end - start + 1)
    }

    /// Returns the physical index at which the array slice starts.
    ///
    /// See [`RunEndBuffer::get_start_physical_index`].
    pub fn get_start_physical_index(&self) -> usize {
        self.run_ends.get_start_physical_index()
    }

    /// Returns the physical index at which the array slice ends.
    ///
    /// See [`RunEndBuffer::get_end_physical_index`].
    pub fn get_end_physical_index(&self) -> usize {
        self.run_ends.get_end_physical_index()
    }

    /// Downcast this [`RunArray`] to a [`TypedRunArray`]
    ///
    /// ```
    /// use arrow_array::{Array, ArrayAccessor, RunArray, StringArray, types::Int32Type};
    ///
    /// let orig = [Some("a"), Some("b"), None];
    /// let run_array = RunArray::<Int32Type>::from_iter(orig);
    /// let typed = run_array.downcast::<StringArray>().unwrap();
    /// assert_eq!(typed.value(0), "a");
    /// assert_eq!(typed.value(1), "b");
    /// assert!(typed.values().is_null(2));
    /// ```
    pub fn downcast<V: 'static>(&self) -> Option<TypedRunArray<'_, R, V>> {
        let values = self.values.as_any().downcast_ref()?;
        Some(TypedRunArray {
            run_array: self,
            values,
        })
    }

    /// Calls [`RunEndBuffer::get_physical_index`].
    ///
    /// The result is arbitrary if `logical_index >= self.len()`
    pub fn get_physical_index(&self, logical_index: usize) -> usize {
        self.run_ends.get_physical_index(logical_index)
    }

    /// Returns the physical indices corresponding to the provided logical indices.
    ///
    /// See [`RunEndBuffer::get_physical_indices`] for more details.
    #[inline]
    pub fn get_physical_indices<I>(&self, logical_indices: &[I]) -> Result<Vec<usize>, ArrowError>
    where
        I: ArrowNativeType,
    {
        self.run_ends()
            .get_physical_indices(logical_indices)
            .map_err(|index| {
                ArrowError::InvalidArgumentError(format!(
                    "Logical index {} is out of bounds for RunArray of length {}",
                    index.as_usize(),
                    self.len()
                ))
            })
    }

    /// Returns a zero-copy slice of this array with the indicated offset and length.
    ///
    /// # Panics
    ///
    /// - Specified slice (`offset` + `length`) exceeds existing length
    pub fn slice(&self, offset: usize, length: usize) -> Self {
        Self {
            data_type: self.data_type.clone(),
            run_ends: self.run_ends.slice(offset, length),
            values: self.values.clone(),
        }
    }
}

/// Converts an [`ArrayData`] into a [`RunArray`].
///
/// The `len` and `offset` of `data` become the logical length and offset of the
/// [`RunArray`]; see the [`RunArray`] documentation for how they relate to the
/// run ends.
///
/// The `offset` and `len` of the `run_ends` child are respected: only the `len`
/// elements starting at `offset` are used as run ends. See [Sliced child
/// arrays].
///
/// [Sliced child arrays]: RunArray#sliced-child-arrays
///
/// # Panics
///
/// Panics if `data` is not a [`DataType::RunEndEncoded`] array with a `run_ends`
/// child of type `R`, or does not have exactly two children.
impl<R: RunEndIndexType> From<ArrayData> for RunArray<R> {
    // The method assumes the caller already validated the data using `ArrayData::validate_data()`
    fn from(data: ArrayData) -> Self {
        let (data_type, len, _nulls, offset, _buffers, child_data) = data.into_parts();

        match &data_type {
            DataType::RunEndEncoded(_, _) => {}
            _ => {
                panic!(
                    "Invalid data type {data_type:?} for RunArray. Should be DataType::RunEndEncoded"
                );
            }
        }

        let [run_end_child, values_child]: [ArrayData; 2] = child_data
            .try_into()
            .expect("RunArray data should have exactly two child arrays");

        // deconstruct the run ends child array
        let (
            run_end_data_type,
            run_end_len,
            _run_end_nulls,
            run_end_offset,
            run_end_buffers,
            _run_end_child_data,
        ) = run_end_child.into_parts();
        assert_eq!(run_end_data_type, R::DATA_TYPE, "Incorrect run ends type");
        let [run_end_buffer]: [arrow_buffer::Buffer; 1] = run_end_buffers
            .try_into()
            .expect("Run ends should have exactly one buffer");
        let scalar = ScalarBuffer::new(run_end_buffer, run_end_offset, run_end_len);
        let run_ends = unsafe { RunEndBuffer::new_unchecked(scalar, offset, len) };

        let values = make_array(values_child);

        Self {
            data_type,
            run_ends,
            values,
        }
    }
}

impl<R: RunEndIndexType> From<RunArray<R>> for ArrayData {
    fn from(array: RunArray<R>) -> Self {
        let len = array.run_ends.len();
        let offset = array.run_ends.offset();

        let run_ends = ArrayDataBuilder::new(R::DATA_TYPE)
            .len(array.run_ends.values().len())
            .buffers(vec![array.run_ends.into_inner().into_inner()]);

        let run_ends = unsafe { run_ends.build_unchecked() };

        let builder = ArrayDataBuilder::new(array.data_type)
            .len(len)
            .offset(offset)
            .child_data(vec![run_ends, array.values.to_data()]);

        unsafe { builder.build_unchecked() }
    }
}

/// SAFETY: Correctly implements the contract of Arrow Arrays
unsafe impl<T: RunEndIndexType> Array for RunArray<T> {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn to_arc(&self) -> ArrayRef {
        Arc::new(self.clone())
    }

    fn to_data(&self) -> ArrayData {
        self.clone().into()
    }

    fn into_data(self) -> ArrayData {
        self.into()
    }

    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn slice(&self, offset: usize, length: usize) -> ArrayRef {
        Arc::new(self.slice(offset, length))
    }

    fn len(&self) -> usize {
        self.run_ends.len()
    }

    fn is_empty(&self) -> bool {
        self.run_ends.is_empty()
    }

    fn shrink_to_fit(&mut self) {
        self.run_ends.shrink_to_fit();
        self.values.shrink_to_fit();
    }

    fn offset(&self) -> usize {
        self.run_ends.offset()
    }

    fn nulls(&self) -> Option<&NullBuffer> {
        None
    }

    fn logical_nulls(&self) -> Option<NullBuffer> {
        let len = self.len();
        let nulls = self.values.logical_nulls()?;
        let mut out = BooleanBufferBuilder::new(len);
        out.resize(len);
        if len > 0 {
            let offset = self.run_ends.offset();
            let physical_start = self.get_start_physical_index();
            let run_ends = &self.run_ends.values()[physical_start..=self.get_end_physical_index()];
            let valid = nulls.inner().slice(physical_start, run_ends.len());
            for (start, end) in valid.set_slices() {
                let start = start
                    .checked_sub(1)
                    .map_or(0, |i| run_ends[i].as_usize() - offset);
                let end = (run_ends[end - 1].as_usize() - offset).min(len);
                apply_bitwise_unary_op(out.as_slice_mut(), start, end - start, |_| u64::MAX);
            }
        }
        Some(out.finish().into())
    }

    fn is_nullable(&self) -> bool {
        !self.is_empty() && self.values.is_nullable()
    }

    fn get_buffer_memory_size(&self) -> usize {
        self.run_ends.inner().inner().capacity() + self.values.get_buffer_memory_size()
    }

    fn get_array_memory_size(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.run_ends.inner().inner().capacity()
            + self.values.get_array_memory_size()
    }

    #[cfg(feature = "pool")]
    fn claim(&self, pool: &dyn arrow_buffer::MemoryPool) {
        self.run_ends.claim(pool);
        self.values.claim(pool);
    }
}

impl<R: RunEndIndexType> std::fmt::Debug for RunArray<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        writeln!(
            f,
            "RunArray {{run_ends: {:?}, values: {:?}}}",
            self.run_ends.values(),
            self.values
        )
    }
}

/// Constructs a `RunArray` from an iterator of optional strings.
///
/// # Example:
/// ```
/// use arrow_array::{RunArray, PrimitiveArray, StringArray, types::Int16Type};
///
/// let test = vec!["a", "a", "b", "c", "c"];
/// let array: RunArray<Int16Type> = test
///     .iter()
///     .map(|&x| if x == "b" { None } else { Some(x) })
///     .collect();
/// assert_eq!(
///     "RunArray {run_ends: [2, 3, 5], values: StringArray\n[\n  \"a\",\n  null,\n  \"c\",\n]}\n",
///     format!("{:?}", array)
/// );
/// ```
impl<'a, T: RunEndIndexType> FromIterator<Option<&'a str>> for RunArray<T> {
    fn from_iter<I: IntoIterator<Item = Option<&'a str>>>(iter: I) -> Self {
        let it = iter.into_iter();
        let (lower, _) = it.size_hint();
        let mut builder = StringRunBuilder::with_capacity(lower, 256);
        it.for_each(|i| {
            builder.append_option(i);
        });

        builder.finish()
    }
}

/// Constructs a `RunArray` from an iterator of strings.
///
/// # Example:
///
/// ```
/// use arrow_array::{RunArray, PrimitiveArray, StringArray, types::Int16Type};
///
/// let test = vec!["a", "a", "b", "c"];
/// let array: RunArray<Int16Type> = test.into_iter().collect();
/// assert_eq!(
///     "RunArray {run_ends: [2, 3, 4], values: StringArray\n[\n  \"a\",\n  \"b\",\n  \"c\",\n]}\n",
///     format!("{:?}", array)
/// );
/// ```
impl<'a, T: RunEndIndexType> FromIterator<&'a str> for RunArray<T> {
    fn from_iter<I: IntoIterator<Item = &'a str>>(iter: I) -> Self {
        let it = iter.into_iter();
        let (lower, _) = it.size_hint();
        let mut builder = StringRunBuilder::with_capacity(lower, 256);
        it.for_each(|i| {
            builder.append_value(i);
        });

        builder.finish()
    }
}

///
/// A [`RunArray`] with `i16` run ends
///
/// # Example: Using `collect`
/// ```
/// # use arrow_array::{Array, Int16RunArray, Int16Array, StringArray};
/// # use std::sync::Arc;
///
/// let array: Int16RunArray = vec!["a", "a", "b", "c", "c"].into_iter().collect();
/// let values: Arc<dyn Array> = Arc::new(StringArray::from(vec!["a", "b", "c"]));
/// assert_eq!(array.run_ends().values(), &[2, 3, 5]);
/// assert_eq!(array.values(), &values);
/// ```
pub type Int16RunArray = RunArray<Int16Type>;

///
/// A [`RunArray`] with `i32` run ends
///
/// # Example: Using `collect`
/// ```
/// # use arrow_array::{Array, Int32RunArray, Int32Array, StringArray};
/// # use std::sync::Arc;
///
/// let array: Int32RunArray = vec!["a", "a", "b", "c", "c"].into_iter().collect();
/// let values: Arc<dyn Array> = Arc::new(StringArray::from(vec!["a", "b", "c"]));
/// assert_eq!(array.run_ends().values(), &[2, 3, 5]);
/// assert_eq!(array.values(), &values);
/// ```
pub type Int32RunArray = RunArray<Int32Type>;

///
/// A [`RunArray`] with `i64` run ends
///
/// # Example: Using `collect`
/// ```
/// # use arrow_array::{Array, Int64RunArray, Int64Array, StringArray};
/// # use std::sync::Arc;
///
/// let array: Int64RunArray = vec!["a", "a", "b", "c", "c"].into_iter().collect();
/// let values: Arc<dyn Array> = Arc::new(StringArray::from(vec!["a", "b", "c"]));
/// assert_eq!(array.run_ends().values(), &[2, 3, 5]);
/// assert_eq!(array.values(), &values);
/// ```
pub type Int64RunArray = RunArray<Int64Type>;

/// A [`RunArray`] typed on its child values array
///
/// Implements [`ArrayAccessor`] and [`IntoIterator`] allowing fast access to its elements
///
/// ```
/// use arrow_array::{RunArray, StringArray, types::Int32Type};
///
/// let orig = ["a", "b", "a", "b"];
/// let ree_array = RunArray::<Int32Type>::from_iter(orig);
///
/// // `TypedRunArray` allows you to access the values directly
/// let typed = ree_array.downcast::<StringArray>().unwrap();
///
/// for (maybe_val, orig) in typed.into_iter().zip(orig) {
///     assert_eq!(maybe_val.unwrap(), orig)
/// }
/// ```
pub struct TypedRunArray<'a, R: RunEndIndexType, V> {
    /// The run array
    run_array: &'a RunArray<R>,

    /// The values of the run_array
    values: &'a V,
}

// Manually implement `Clone` to avoid `V: Clone` type constraint
impl<R: RunEndIndexType, V> Clone for TypedRunArray<'_, R, V> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<R: RunEndIndexType, V> Copy for TypedRunArray<'_, R, V> {}

impl<R: RunEndIndexType, V> std::fmt::Debug for TypedRunArray<'_, R, V> {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        writeln!(f, "TypedRunArray({:?})", self.run_array)
    }
}

impl<'a, R: RunEndIndexType, V> TypedRunArray<'a, R, V> {
    /// Returns the run_ends of this [`TypedRunArray`]
    pub fn run_ends(&self) -> &'a RunEndBuffer<R::Native> {
        self.run_array.run_ends()
    }

    /// Returns the values of this [`TypedRunArray`]
    pub fn values(&self) -> &'a V {
        self.values
    }

    /// Returns the run array of this [`TypedRunArray`]
    pub fn run_array(&self) -> &'a RunArray<R> {
        self.run_array
    }
}

/// SAFETY: Correctly implements the contract of Arrow Arrays
unsafe impl<R: RunEndIndexType, V: Sync> Array for TypedRunArray<'_, R, V> {
    fn as_any(&self) -> &dyn Any {
        self.run_array
    }

    fn to_arc(&self) -> ArrayRef {
        Arc::new(self.run_array.clone())
    }

    fn to_data(&self) -> ArrayData {
        self.run_array.to_data()
    }

    fn into_data(self) -> ArrayData {
        self.run_array.into_data()
    }

    fn data_type(&self) -> &DataType {
        self.run_array.data_type()
    }

    fn slice(&self, offset: usize, length: usize) -> ArrayRef {
        Arc::new(self.run_array.slice(offset, length))
    }

    fn len(&self) -> usize {
        self.run_array.len()
    }

    fn is_empty(&self) -> bool {
        self.run_array.is_empty()
    }

    fn offset(&self) -> usize {
        self.run_array.offset()
    }

    fn nulls(&self) -> Option<&NullBuffer> {
        self.run_array.nulls()
    }

    fn logical_nulls(&self) -> Option<NullBuffer> {
        self.run_array.logical_nulls()
    }

    fn logical_null_count(&self) -> usize {
        self.run_array.logical_null_count()
    }

    fn is_nullable(&self) -> bool {
        self.run_array.is_nullable()
    }

    fn get_buffer_memory_size(&self) -> usize {
        self.run_array.get_buffer_memory_size()
    }

    fn get_array_memory_size(&self) -> usize {
        self.run_array.get_array_memory_size()
    }

    #[cfg(feature = "pool")]
    fn claim(&self, pool: &dyn arrow_buffer::MemoryPool) {
        self.run_array.claim(pool);
    }
}

// Array accessor converts the index of logical array to the index of the physical array
// using binary search. The time complexity is O(log N) where N is number of runs.
impl<'a, R, V> ArrayAccessor for TypedRunArray<'a, R, V>
where
    R: RunEndIndexType,
    V: Sync + Send,
    &'a V: ArrayAccessor,
    <&'a V as ArrayAccessor>::Item: Default,
{
    type Item = <&'a V as ArrayAccessor>::Item;

    fn value(&self, logical_index: usize) -> Self::Item {
        assert!(
            logical_index < self.len(),
            "Trying to access an element at index {} from a TypedRunArray of length {}",
            logical_index,
            self.len()
        );
        unsafe { self.value_unchecked(logical_index) }
    }

    unsafe fn value_unchecked(&self, logical_index: usize) -> Self::Item {
        let physical_index = self.run_array.get_physical_index(logical_index);
        unsafe { self.values().value_unchecked(physical_index) }
    }
}

impl<'a, R, V> IntoIterator for TypedRunArray<'a, R, V>
where
    R: RunEndIndexType,
    V: Sync + Send,
    &'a V: ArrayAccessor,
    <&'a V as ArrayAccessor>::Item: Default,
{
    type Item = Option<<&'a V as ArrayAccessor>::Item>;
    type IntoIter = RunArrayIter<'a, R, V>;

    fn into_iter(self) -> Self::IntoIter {
        RunArrayIter::new(self)
    }
}
/// An array that can be downcast to a [`RunArray`] of any run end type and any value type.
///
/// This can be used to efficiently implement kernels for all possible run end
/// types without needing to create specialized implementations for each key type.
pub trait AnyRunEndArray: Array {
    /// Returns the values of this array.
    fn values(&self) -> &Arc<dyn Array>;

    /// Returns a new run-end encoded array with the given values, preserving the
    /// existing run ends.
    fn with_values(&self, values: ArrayRef) -> ArrayRef;
}

impl<R: RunEndIndexType> AnyRunEndArray for RunArray<R> {
    fn values(&self) -> &Arc<dyn Array> {
        &self.values
    }

    fn with_values(&self, values: ArrayRef) -> ArrayRef {
        Arc::new(RunArray::<R>::with_values(self, values))
    }
}

#[cfg(test)]
mod tests {
    use rand::RngExt;
    use rand::rng;
    use rand::seq::SliceRandom;

    use super::*;
    use crate::Float32Array;
    use crate::Int64Array;
    use crate::builder::PrimitiveRunBuilder;
    use crate::cast::AsArray;
    use crate::new_empty_array;
    use crate::types::{Int8Type, UInt32Type};
    use crate::{Int16Array, Int32Array, StringArray};

    fn build_input_array(size: usize) -> Vec<Option<i32>> {
        // The input array is created by shuffling and repeating
        // the seed values random number of times.
        let mut seed: Vec<Option<i32>> = vec![
            None,
            None,
            None,
            Some(1),
            Some(2),
            Some(3),
            Some(4),
            Some(5),
            Some(6),
            Some(7),
            Some(8),
            Some(9),
        ];
        let mut result: Vec<Option<i32>> = Vec::with_capacity(size);
        let mut ix = 0;
        let mut rng = rng();
        // run length can go up to 8. Cap the max run length for smaller arrays to size / 2.
        let max_run_length = 8_usize.min(1_usize.max(size / 2));
        while result.len() < size {
            // shuffle the seed array if all the values are iterated.
            if ix == 0 {
                seed.shuffle(&mut rng);
            }
            // repeat the items between 1 and 8 times. Cap the length for smaller sized arrays
            let num = max_run_length.min(rng.random_range(1..=max_run_length));
            for _ in 0..num {
                result.push(seed[ix]);
            }
            ix += 1;
            if ix == seed.len() {
                ix = 0
            }
        }
        result.resize(size, None);
        result
    }

    // Asserts that `logical_array[logical_indices[*]] == physical_array[physical_indices[*]]`
    fn compare_logical_and_physical_indices(
        logical_indices: &[u32],
        logical_array: &[Option<i32>],
        physical_indices: &[usize],
        physical_array: &PrimitiveArray<Int32Type>,
    ) {
        assert_eq!(logical_indices.len(), physical_indices.len());

        // check value in logical index in the logical_array matches physical index in physical_array
        logical_indices
            .iter()
            .map(|f| f.as_usize())
            .zip(physical_indices.iter())
            .for_each(|(logical_ix, physical_ix)| {
                let expected = logical_array[logical_ix];
                match expected {
                    Some(val) => {
                        assert!(physical_array.is_valid(*physical_ix));
                        let actual = physical_array.value(*physical_ix);
                        assert_eq!(val, actual);
                    }
                    None => {
                        assert!(physical_array.is_null(*physical_ix))
                    }
                }
            });
    }
    #[test]
    fn test_run_array() {
        // Construct a value array
        let value_data =
            PrimitiveArray::<Int8Type>::from_iter_values([10_i8, 11, 12, 13, 14, 15, 16, 17]);

        // Construct a run_ends array:
        let run_ends_values = [4_i16, 6, 7, 9, 13, 18, 20, 22];
        let run_ends_data =
            PrimitiveArray::<Int16Type>::from_iter_values(run_ends_values.iter().copied());

        // Construct a run ends encoded array from the above two
        let ree_array = RunArray::<Int16Type>::try_new(&run_ends_data, &value_data).unwrap();

        assert_eq!(ree_array.len(), 22);
        assert_eq!(ree_array.null_count(), 0);

        let values = ree_array.values();
        assert_eq!(value_data.into_data(), values.to_data());
        assert_eq!(&DataType::Int8, values.data_type());

        let run_ends = ree_array.run_ends();
        assert_eq!(run_ends.values(), &run_ends_values);
    }

    #[test]
    fn test_run_array_empty() {
        let runs = new_empty_array(&DataType::Int16);
        let runs = runs.as_primitive::<Int16Type>();
        let values = new_empty_array(&DataType::Int64);
        let array = RunArray::try_new(runs, &values).unwrap();

        fn assertions(array: &RunArray<Int16Type>) {
            assert!(array.is_empty());
            assert_eq!(array.get_start_physical_index(), 0);
            assert_eq!(array.get_end_physical_index(), 0);
            assert!(array.get_physical_indices::<i16>(&[]).unwrap().is_empty());
            assert!(array.run_ends().is_empty());
            assert_eq!(array.run_ends().sliced_values().count(), 0);
        }

        assertions(&array);
        assertions(&array.slice(0, 0));
    }

    #[test]
    fn test_run_array_fmt_debug() {
        let mut builder = PrimitiveRunBuilder::<Int16Type, UInt32Type>::with_capacity(3);
        builder.append_value(12345678);
        builder.append_null();
        builder.append_value(22345678);
        let array = builder.finish();
        assert_eq!(
            "RunArray {run_ends: [1, 2, 3], values: PrimitiveArray<UInt32>\n[\n  12345678,\n  null,\n  22345678,\n]}\n",
            format!("{array:?}")
        );

        let mut builder = PrimitiveRunBuilder::<Int16Type, UInt32Type>::with_capacity(20);
        for _ in 0..20 {
            builder.append_value(1);
        }
        let array = builder.finish();

        assert_eq!(array.len(), 20);
        assert_eq!(array.null_count(), 0);
        assert_eq!(array.logical_null_count(), 0);

        assert_eq!(
            "RunArray {run_ends: [20], values: PrimitiveArray<UInt32>\n[\n  1,\n]}\n",
            format!("{array:?}")
        );
    }

    #[test]
    fn test_run_array_from_iter() {
        let test = vec!["a", "a", "b", "c"];
        let array: RunArray<Int16Type> = test
            .iter()
            .map(|&x| if x == "b" { None } else { Some(x) })
            .collect();
        assert_eq!(
            "RunArray {run_ends: [2, 3, 4], values: StringArray\n[\n  \"a\",\n  null,\n  \"c\",\n]}\n",
            format!("{array:?}")
        );

        assert_eq!(array.len(), 4);
        assert_eq!(array.null_count(), 0);
        assert_eq!(array.logical_null_count(), 1);

        let array: RunArray<Int16Type> = test.into_iter().collect();
        assert_eq!(
            "RunArray {run_ends: [2, 3, 4], values: StringArray\n[\n  \"a\",\n  \"b\",\n  \"c\",\n]}\n",
            format!("{array:?}")
        );
    }

    #[test]
    fn test_run_array_run_ends_as_primitive_array() {
        let test = vec!["a", "b", "c", "a"];
        let array: RunArray<Int16Type> = test.into_iter().collect();

        assert_eq!(array.len(), 4);
        assert_eq!(array.null_count(), 0);
        assert_eq!(array.logical_null_count(), 0);

        let run_ends = array.run_ends();
        assert_eq!(&[1, 2, 3, 4], run_ends.values());
    }

    #[test]
    fn test_run_array_as_primitive_array_with_null() {
        let test = vec![Some("a"), None, Some("b"), None, None, Some("a")];
        let array: RunArray<Int32Type> = test.into_iter().collect();

        assert_eq!(array.len(), 6);
        assert_eq!(array.null_count(), 0);
        assert_eq!(array.logical_null_count(), 3);

        let run_ends = array.run_ends();
        assert_eq!(&[1, 2, 3, 5, 6], run_ends.values());

        let values_data = array.values();
        assert_eq!(2, values_data.null_count());
        assert_eq!(5, values_data.len());
    }

    #[test]
    fn test_run_array_all_nulls() {
        let test = vec![None, None, None];
        let array: RunArray<Int32Type> = test.into_iter().collect();

        assert_eq!(array.len(), 3);
        assert_eq!(array.null_count(), 0);
        assert_eq!(array.logical_null_count(), 3);

        let run_ends = array.run_ends();
        assert_eq!(3, run_ends.len());
        assert_eq!(&[3], run_ends.values());

        let values_data = array.values();
        assert_eq!(1, values_data.null_count());
    }

    #[test]
    fn test_run_array_try_new() {
        let values: StringArray = [Some("foo"), Some("bar"), None, Some("baz")]
            .into_iter()
            .collect();
        let run_ends: Int32Array = [Some(1), Some(2), Some(3), Some(4)].into_iter().collect();

        let array = RunArray::<Int32Type>::try_new(&run_ends, &values).unwrap();
        assert_eq!(array.values().data_type(), &DataType::Utf8);

        assert_eq!(array.null_count(), 0);
        assert_eq!(array.logical_null_count(), 1);
        assert_eq!(array.len(), 4);
        assert_eq!(array.values().null_count(), 1);

        assert_eq!(
            "RunArray {run_ends: [1, 2, 3, 4], values: StringArray\n[\n  \"foo\",\n  \"bar\",\n  null,\n  \"baz\",\n]}\n",
            format!("{array:?}")
        );
    }

    #[test]
    fn test_run_array_int16_type_definition() {
        let array: Int16RunArray = vec!["a", "a", "b", "c", "c"].into_iter().collect();
        let values: Arc<dyn Array> = Arc::new(StringArray::from(vec!["a", "b", "c"]));
        assert_eq!(array.run_ends().values(), &[2, 3, 5]);
        assert_eq!(array.values(), &values);
    }

    #[test]
    fn test_run_array_empty_string() {
        let array: Int16RunArray = vec!["a", "a", "", "", "c"].into_iter().collect();
        let values: Arc<dyn Array> = Arc::new(StringArray::from(vec!["a", "", "c"]));
        assert_eq!(array.run_ends().values(), &[2, 4, 5]);
        assert_eq!(array.values(), &values);
    }

    #[test]
    fn test_run_array_length_mismatch() {
        let values: StringArray = [Some("foo"), Some("bar"), None, Some("baz")]
            .into_iter()
            .collect();
        let run_ends: Int32Array = [Some(1), Some(2), Some(3)].into_iter().collect();

        let actual = RunArray::<Int32Type>::try_new(&run_ends, &values);
        let expected = ArrowError::InvalidArgumentError("The run_ends array length should be the same as values array length. Run_ends array length is 3, values array length is 4".to_string());
        assert_eq!(expected.to_string(), actual.err().unwrap().to_string());
    }
    #[test]
    fn test_run_array_with_values_changes_value_type() {
        let values = StringArray::from(vec!["foo", "bar", "baz"]);
        let run_ends: Int32Array = [Some(1), Some(2), Some(3)].into_iter().collect();
        let ree = RunArray::<Int32Type>::try_new(&run_ends, &values).unwrap();

        let new_values = Int64Array::from(vec![10, 20, 30]);
        let result = ree.with_values(Arc::new(new_values));

        match result.data_type() {
            DataType::RunEndEncoded(_, v) => {
                assert_eq!(v.data_type(), &DataType::Int64);
            }
            other => panic!("expected RunEndEncoded, got {other:?}"),
        }

        assert_eq!(result.values().data_type(), &DataType::Int64);
        assert_eq!(result.values().len(), 3);
    }

    #[test]
    fn test_run_array_run_ends_with_null() {
        let values: StringArray = [Some("foo"), Some("bar"), Some("baz")]
            .into_iter()
            .collect();
        let run_ends: Int32Array = [Some(1), None, Some(3)].into_iter().collect();

        let actual = RunArray::<Int32Type>::try_new(&run_ends, &values);
        let expected = ArrowError::InvalidArgumentError(
            "Found null values in run_ends array. The run_ends array should not have null values."
                .to_string(),
        );
        assert_eq!(expected.to_string(), actual.err().unwrap().to_string());
    }

    #[test]
    fn test_run_array_run_ends_with_empty_null_buffer() {
        let values = Int32Array::from(vec![7, 8]);
        let run_ends = Int32Array::new(vec![2, 3].into(), Some(NullBuffer::new_valid(2)));

        assert_eq!(run_ends.null_count(), 0);
        assert!(run_ends.nulls().is_some());

        let array = RunArray::<Int32Type>::try_new(&run_ends, &values).unwrap();
        assert_eq!(array.len(), 3);
    }

    #[test]
    fn test_run_array_run_ends_with_zeroes() {
        let values: StringArray = [Some("foo"), Some("bar"), Some("baz")]
            .into_iter()
            .collect();
        let run_ends: Int32Array = [Some(0), Some(1), Some(3)].into_iter().collect();

        let actual = RunArray::<Int32Type>::try_new(&run_ends, &values);
        let expected = ArrowError::InvalidArgumentError("The values in run_ends array should be strictly positive. Found value 0 at index 0 that does not match the criteria.".to_string());
        assert_eq!(expected.to_string(), actual.err().unwrap().to_string());
    }

    #[test]
    fn test_run_array_run_ends_non_increasing() {
        let values: StringArray = [Some("foo"), Some("bar"), Some("baz")]
            .into_iter()
            .collect();
        let run_ends: Int32Array = [Some(1), Some(4), Some(4)].into_iter().collect();

        let actual = RunArray::<Int32Type>::try_new(&run_ends, &values);
        let expected = ArrowError::InvalidArgumentError("The values in run_ends array should be strictly increasing. Found value 4 at index 2 with previous value 4 that does not match the criteria.".to_string());
        assert_eq!(expected.to_string(), actual.err().unwrap().to_string());
    }

    #[test]
    #[should_panic(expected = "Incorrect run ends type")]
    fn test_run_array_run_ends_data_type_mismatch() {
        let a = RunArray::<Int32Type>::from_iter(["32"]);
        let _ = RunArray::<Int64Type>::from(a.into_data());
    }

    #[test]
    fn test_ree_array_accessor() {
        let input_array = build_input_array(256);

        // Encode the input_array to ree_array
        let mut builder =
            PrimitiveRunBuilder::<Int16Type, Int32Type>::with_capacity(input_array.len());
        builder.extend(input_array.iter().copied());
        let run_array = builder.finish();
        let typed = run_array.downcast::<PrimitiveArray<Int32Type>>().unwrap();

        // Access every index and check if the value in the input array matches returned value.
        for (i, inp_val) in input_array.iter().enumerate() {
            if let Some(val) = inp_val {
                let actual = typed.value(i);
                assert_eq!(*val, actual)
            } else {
                let physical_ix = run_array.get_physical_index(i);
                assert!(typed.values().is_null(physical_ix));
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_get_physical_indices() {
        // Test for logical lengths starting from 10 to 250 increasing by 10
        for logical_len in (0..250).step_by(10) {
            let input_array = build_input_array(logical_len);

            // create run array using input_array
            let mut builder = PrimitiveRunBuilder::<Int32Type, Int32Type>::new();
            builder.extend(input_array.clone());

            let run_array = builder.finish();
            let physical_values_array = run_array.values().as_primitive::<Int32Type>();

            // create an array consisting of all the indices repeated twice and shuffled.
            let mut logical_indices: Vec<u32> = (0_u32..(logical_len as u32)).collect();
            // add same indices once more
            logical_indices.append(&mut logical_indices.clone());
            let mut rng = rng();
            logical_indices.shuffle(&mut rng);

            let physical_indices = run_array.get_physical_indices(&logical_indices).unwrap();

            assert_eq!(logical_indices.len(), physical_indices.len());

            // check value in logical index in the input_array matches physical index in typed_run_array
            compare_logical_and_physical_indices(
                &logical_indices,
                &input_array,
                &physical_indices,
                physical_values_array,
            );
        }
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_get_physical_indices_sliced() {
        let total_len = 80;
        let input_array = build_input_array(total_len);

        // Encode the input_array to run array
        let mut builder =
            PrimitiveRunBuilder::<Int16Type, Int32Type>::with_capacity(input_array.len());
        builder.extend(input_array.iter().copied());
        let run_array = builder.finish();
        let physical_values_array = run_array.values().as_primitive::<Int32Type>();

        // test for all slice lengths.
        for slice_len in 1..=total_len {
            // create an array consisting of all the indices repeated twice and shuffled.
            let mut logical_indices: Vec<u32> = (0_u32..(slice_len as u32)).collect();
            // add same indices once more
            logical_indices.append(&mut logical_indices.clone());
            let mut rng = rng();
            logical_indices.shuffle(&mut rng);

            // test for offset = 0 and slice length = slice_len
            // slice the input array using which the run array was built.
            let sliced_input_array = &input_array[0..slice_len];

            // slice the run array
            let sliced_run_array: RunArray<Int16Type> =
                run_array.slice(0, slice_len).into_data().into();

            // Get physical indices.
            let physical_indices = sliced_run_array
                .get_physical_indices(&logical_indices)
                .unwrap();

            compare_logical_and_physical_indices(
                &logical_indices,
                sliced_input_array,
                &physical_indices,
                physical_values_array,
            );

            // test for offset = total_len - slice_len and slice length = slice_len
            // slice the input array using which the run array was built.
            let sliced_input_array = &input_array[total_len - slice_len..total_len];

            // slice the run array
            let sliced_run_array: RunArray<Int16Type> = run_array
                .slice(total_len - slice_len, slice_len)
                .into_data()
                .into();

            // Get physical indices
            let physical_indices = sliced_run_array
                .get_physical_indices(&logical_indices)
                .unwrap();

            compare_logical_and_physical_indices(
                &logical_indices,
                sliced_input_array,
                &physical_indices,
                physical_values_array,
            );
        }
    }

    #[test]
    fn test_logical_nulls() {
        let run = Int32Array::from(vec![3, 6, 9, 12]);
        let values = Int32Array::from(vec![Some(0), None, Some(1), None]);
        let array = RunArray::try_new(&run, &values).unwrap();

        let expected = [
            true, true, true, false, false, false, true, true, true, false, false, false,
        ];

        let n = array.logical_nulls().unwrap();
        assert_eq!(n.null_count(), 6);

        let slices = [(0, 12), (0, 2), (2, 5), (3, 0), (3, 3), (3, 4), (4, 8)];
        for (offset, length) in slices {
            let a = array.slice(offset, length);
            let n = a.logical_nulls().unwrap();
            let n = n.into_iter().collect::<Vec<_>>();
            assert_eq!(&n, &expected[offset..offset + length], "{offset} {length}");
        }

        for bitmap_offset in [0, 1, 3, 7, 63, 64, 65] {
            for boundary in [63usize, 64, 65] {
                for invert in [false, true] {
                    let valid: Vec<_> = (0usize..132)
                        .map(|i| (i.abs_diff(boundary) <= 2 || (126..129).contains(&i)) ^ invert)
                        .collect();
                    let values = Int32Array::from_iter(
                        (0..bitmap_offset)
                            .map(|i| (i % 2 == 0).then_some(-1))
                            .chain(valid.iter().enumerate().map(|(i, v)| v.then_some(i as i32))),
                    )
                    .slice(bitmap_offset, valid.len());
                    assert_eq!(values.nulls().unwrap().offset(), bitmap_offset);
                    let mut expected = Vec::new();
                    let run =
                        Int32Array::from_iter_values(valid.iter().enumerate().map(|(i, v)| {
                            expected.extend(std::iter::repeat_n(*v, i % 5 + 1));
                            expected.len() as i32
                        }));
                    let array = RunArray::try_new(&run, &values).unwrap();
                    for offset in [0, 1, 2, 63, 64, 65, 184, 189, 194, expected.len()] {
                        for length in [0, 1, 65, expected.len() - offset] {
                            let length = length.min(expected.len() - offset);
                            let actual = array.slice(offset, length).logical_nulls().unwrap();
                            let expected = &expected[offset..offset + length];
                            assert_eq!(
                                actual.null_count(),
                                expected.iter().filter(|v| !**v).count()
                            );
                            assert!(
                                actual.iter().eq(expected.iter().copied()),
                                "bitmap_offset={bitmap_offset} boundary={boundary} invert={invert} offset={offset} length={length}"
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn test_run_array_eq_identical() {
        let run_ends1 = Int32Array::from(vec![2, 4, 6]);
        let values1 = StringArray::from(vec!["a", "b", "c"]);
        let array1 = RunArray::<Int32Type>::try_new(&run_ends1, &values1).unwrap();

        let run_ends2 = Int32Array::from(vec![2, 4, 6]);
        let values2 = StringArray::from(vec!["a", "b", "c"]);
        let array2 = RunArray::<Int32Type>::try_new(&run_ends2, &values2).unwrap();

        assert_eq!(array1, array2);
    }

    #[test]
    fn test_run_array_ne_different_run_ends() {
        let run_ends1 = Int32Array::from(vec![2, 4, 6]);
        let values1 = StringArray::from(vec!["a", "b", "c"]);
        let array1 = RunArray::<Int32Type>::try_new(&run_ends1, &values1).unwrap();

        let run_ends2 = Int32Array::from(vec![1, 4, 6]);
        let values2 = StringArray::from(vec!["a", "b", "c"]);
        let array2 = RunArray::<Int32Type>::try_new(&run_ends2, &values2).unwrap();

        assert_ne!(array1, array2);
    }

    #[test]
    fn test_run_array_ne_different_values() {
        let run_ends1 = Int32Array::from(vec![2, 4, 6]);
        let values1 = StringArray::from(vec!["a", "b", "c"]);
        let array1 = RunArray::<Int32Type>::try_new(&run_ends1, &values1).unwrap();

        let run_ends2 = Int32Array::from(vec![2, 4, 6]);
        let values2 = StringArray::from(vec!["a", "b", "d"]);
        let array2 = RunArray::<Int32Type>::try_new(&run_ends2, &values2).unwrap();

        assert_ne!(array1, array2);
    }

    #[test]
    fn test_run_array_eq_with_nulls() {
        let run_ends1 = Int32Array::from(vec![2, 4, 6]);
        let values1 = StringArray::from(vec![Some("a"), None, Some("c")]);
        let array1 = RunArray::<Int32Type>::try_new(&run_ends1, &values1).unwrap();

        let run_ends2 = Int32Array::from(vec![2, 4, 6]);
        let values2 = StringArray::from(vec![Some("a"), None, Some("c")]);
        let array2 = RunArray::<Int32Type>::try_new(&run_ends2, &values2).unwrap();

        assert_eq!(array1, array2);
    }

    #[test]
    fn test_run_array_eq_different_run_end_types() {
        let run_ends_i16_1 = Int16Array::from(vec![2_i16, 4, 6]);
        let values_i16_1 = StringArray::from(vec!["a", "b", "c"]);
        let array_i16_1 = RunArray::<Int16Type>::try_new(&run_ends_i16_1, &values_i16_1).unwrap();

        let run_ends_i16_2 = Int16Array::from(vec![2_i16, 4, 6]);
        let values_i16_2 = StringArray::from(vec!["a", "b", "c"]);
        let array_i16_2 = RunArray::<Int16Type>::try_new(&run_ends_i16_2, &values_i16_2).unwrap();

        assert_eq!(array_i16_1, array_i16_2);
    }

    #[test]
    fn test_run_array_values_slice() {
        // 0, 0, 1, 1, 1, 2...2 (15 2s)
        let run_ends: PrimitiveArray<Int32Type> = vec![2, 5, 20].into();
        let values: PrimitiveArray<Int32Type> = vec![0, 1, 2].into();
        let array = RunArray::<Int32Type>::try_new(&run_ends, &values).unwrap();

        let slice = array.slice(1, 4); // 0 | 1, 1, 1 |
        // logical indices: 1, 2, 3, 4
        // physical indices: 0, 1, 1, 1
        // values at 0 is 0
        // values at 1 is 1
        // values slice should be [0, 1]
        assert_eq!(slice.get_start_physical_index(), 0);
        assert_eq!(slice.get_end_physical_index(), 1);

        let values_slice = slice.values_slice();
        let values_slice = values_slice.as_primitive::<Int32Type>();
        assert_eq!(values_slice.values(), &[0, 1]);

        let slice2 = array.slice(2, 3); // 1, 1, 1
        // logical indices: 2, 3, 4
        // physical indices: 1, 1, 1
        assert_eq!(slice2.get_start_physical_index(), 1);
        assert_eq!(slice2.get_end_physical_index(), 1);

        let values_slice2 = slice2.values_slice();
        let values_slice2 = values_slice2.as_primitive::<Int32Type>();
        assert_eq!(values_slice2.values(), &[1]);
    }

    #[test]
    fn test_run_array_values_slice_empty() {
        let run_ends = Int32Array::from(vec![2, 5, 10]);
        let values = StringArray::from(vec!["a", "b", "c"]);
        let array = RunArray::<Int32Type>::try_new(&run_ends, &values).unwrap();

        let slice = array.slice(0, 0);
        assert_eq!(slice.len(), 0);

        let values_slice = slice.values_slice();
        assert_eq!(values_slice.len(), 0);
        assert_eq!(values_slice.data_type(), &DataType::Utf8);
    }

    #[test]
    fn test_run_array_eq_empty() {
        let run_ends = Int32Array::from(vec![2, 5, 10]);
        let values = StringArray::from(vec!["a", "b", "c"]);
        let array = RunArray::<Int32Type>::try_new(&run_ends, &values).unwrap();

        let slice1 = array.slice(0, 0);
        let slice2 = array.slice(1, 0);
        let slice3 = array.slice(10, 0);

        assert_eq!(slice1, slice2);
        assert_eq!(slice2, slice3);

        let empty_array = new_empty_array(array.data_type());
        let empty_array = crate::cast::as_run_array::<Int32Type>(empty_array.as_ref());

        assert_eq!(&slice1, empty_array);
    }

    #[test]
    fn test_run_array_eq_diff_physical_same_logical() {
        let run_ends1 = Int32Array::from(vec![1, 3, 6]);
        let values1 = StringArray::from(vec!["a", "b", "c"]);
        let array1 = RunArray::<Int32Type>::try_new(&run_ends1, &values1).unwrap();

        let run_ends2 = Int32Array::from(vec![1, 2, 3, 4, 5, 6]);
        let values2 = StringArray::from(vec!["a", "b", "b", "c", "c", "c"]);
        let array2 = RunArray::<Int32Type>::try_new(&run_ends2, &values2).unwrap();

        assert_eq!(array1, array2);
    }

    #[test]
    fn test_run_array_eq_sliced() {
        let run_ends1 = Int32Array::from(vec![2, 5, 10]);
        let values1 = StringArray::from(vec!["a", "b", "c"]);
        let array1 = RunArray::<Int32Type>::try_new(&run_ends1, &values1).unwrap();
        // Logical: a, a, b, b, b, c, c, c, c, c

        let slice1 = array1.slice(1, 6);
        // Logical: a, b, b, b, c, c

        let run_ends2 = Int32Array::from(vec![1, 4, 6]);
        let values2 = StringArray::from(vec!["a", "b", "c"]);
        let array2 = RunArray::<Int32Type>::try_new(&run_ends2, &values2).unwrap();
        // Logical: a, b, b, b, c, c

        assert_eq!(slice1, array2);

        let slice2 = array1.slice(2, 3);
        // Logical: b, b, b
        let run_ends3 = Int32Array::from(vec![3]);
        let values3 = StringArray::from(vec!["b"]);
        let array3 = RunArray::<Int32Type>::try_new(&run_ends3, &values3).unwrap();
        assert_eq!(slice2, array3);
    }

    #[test]
    fn test_run_array_eq_sliced_different_offsets() {
        let run_ends1 = Int32Array::from(vec![2, 5, 10]);
        let values1 = StringArray::from(vec!["a", "b", "c"]);
        let array1 = RunArray::<Int32Type>::try_new(&run_ends1, &values1).unwrap();
        let array2 = array1.clone();
        assert_eq!(array1, array2);

        let slice1 = array1.slice(1, 4); // a, b, b, b
        let slice2 = array1.slice(1, 4);
        assert_eq!(slice1, slice2);

        let slice3 = array1.slice(0, 4); // a, a, b, b
        assert_ne!(slice1, slice3);
    }

    #[test]
    #[cfg(not(feature = "force_validate"))]
    fn allow_to_create_invalid_array_using_new_unchecked() {
        let valid = RunArray::<Int32Type>::from_iter(["32"]);
        let (_, buffer, values) = valid.into_parts();

        let _ = unsafe {
            // mismatch data type
            RunArray::<Int32Type>::new_unchecked(DataType::Int64, buffer, values)
        };
    }

    #[test]
    #[should_panic(
        expected = "Invalid data type Int64 for RunArray. Should be DataType::RunEndEncoded"
    )]
    #[cfg(feature = "force_validate")]
    fn should_not_be_able_to_create_invalid_array_using_new_unchecked_when_force_validate_is_enabled()
     {
        let valid = RunArray::<Int32Type>::from_iter(["32"]);
        let (_, buffer, values) = valid.into_parts();

        let _ = unsafe {
            // mismatch data type
            RunArray::<Int32Type>::new_unchecked(DataType::Int64, buffer, values)
        };
    }

    #[test]
    fn test_run_array_roundtrip() {
        let run = Int32Array::from(vec![3, 6, 9, 12]);
        let values = Int32Array::from(vec![Some(0), None, Some(1), None]);
        let array = RunArray::try_new(&run, &values).unwrap();

        let (dt, buffer, values) = array.clone().into_parts();
        let created_from_parts =
            unsafe { RunArray::<Int32Type>::new_unchecked(dt, buffer, values) };
        assert_eq!(array, created_from_parts);
    }

    #[test]
    fn test_from_array_data_offset() {
        let dt = DataType::RunEndEncoded(
            Arc::new(Field::new(
                Field::REE_RUN_ENDS_FIELD_DEFAULT_NAME,
                DataType::Int32,
                false,
            )),
            Arc::new(Field::new(
                Field::REE_VALUES_FIELD_DEFAULT_NAME,
                DataType::Float32,
                true,
            )),
        );

        let runs = ArrayData::builder(DataType::Int32)
            .len(2)
            .offset(2)
            .add_buffer(vec![-10_i32, -20, 1_i32, 4, 0, 100].into())
            .build()
            .unwrap();
        let values = Float32Array::from(vec![1.5, 2.5]);

        let data = ArrayDataBuilder::new(dt)
            .len(3)
            .child_data(vec![runs, values.to_data()])
            .build()
            .unwrap();
        let array = RunArray::<Int32Type>::from(data);
        let array = array.downcast::<Float32Array>().unwrap();

        assert_eq!(array.value(0), 1.5);
        assert_eq!(array.value(1), 2.5);
        assert_eq!(array.value(2), 2.5);
    }

    #[test]
    fn test_run_array_try_new_with_fields() {
        let run_ends_field =
            Arc::new(Field::new("ends", DataType::Int32, false).with_metadata([("role", "index")]));
        let values_field =
            Arc::new(Field::new("vals", DataType::Utf8, false).with_metadata([("unit", "name")]));
        let values: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "c"]));

        let array = RunArray::<Int32Type>::try_new_with_fields(
            Arc::clone(&run_ends_field),
            Arc::clone(&values_field),
            ScalarBuffer::from(vec![2, 3, 5]),
            Arc::clone(&values),
        )
        .unwrap();

        assert_eq!(array.len(), 5);
        assert_eq!(array.offset(), 0);
        assert_eq!(array.run_ends_field(), &run_ends_field);
        assert_eq!(array.values_field(), &values_field);
        assert_eq!(
            array.data_type(),
            &DataType::RunEndEncoded(run_ends_field, values_field)
        );
        assert_eq!(array.run_ends().values(), &[2, 3, 5]);
        assert_eq!(array.values(), &values);
        array.to_data().validate_full().unwrap();
    }

    #[test]
    fn test_run_array_try_new_with_fields_index_types() {
        let values: ArrayRef = Arc::new(Int32Array::from(vec![10, 20]));
        let values_field = Arc::new(Field::new("vals", DataType::Int32, false));

        let i16_field = Arc::new(Field::new("ends_i16", DataType::Int16, false));
        let i16_arr = RunArray::<Int16Type>::try_new_with_fields(
            Arc::clone(&i16_field),
            Arc::clone(&values_field),
            ScalarBuffer::from(vec![1_i16, 4]),
            Arc::clone(&values),
        )
        .unwrap();
        assert_eq!(i16_arr.len(), 4);
        assert_eq!(i16_arr.run_ends_field(), &i16_field);
        i16_arr.to_data().validate_full().unwrap();

        let i64_field = Arc::new(Field::new("ends_i64", DataType::Int64, false));
        let i64_arr = RunArray::<Int64Type>::try_new_with_fields(
            Arc::clone(&i64_field),
            values_field,
            ScalarBuffer::from(vec![2_i64, 5]),
            values,
        )
        .unwrap();
        assert_eq!(i64_arr.len(), 5);
        assert_eq!(i64_arr.run_ends_field(), &i64_field);
        i64_arr.to_data().validate_full().unwrap();
    }

    #[test]
    fn test_run_array_try_new_with_fields_empty() {
        let run_ends_field =
            Arc::new(Field::new("ends", DataType::Int16, false).with_metadata([("k", "run")]));
        let values_field =
            Arc::new(Field::new("vals", DataType::Int64, false).with_metadata([("k", "val")]));
        let values = new_empty_array(&DataType::Int64);

        let array = RunArray::<Int16Type>::try_new_with_fields(
            Arc::clone(&run_ends_field),
            Arc::clone(&values_field),
            ScalarBuffer::from(Vec::<i16>::new()),
            values,
        )
        .unwrap();

        assert!(array.is_empty());
        assert_eq!(array.len(), 0);
        assert_eq!(array.run_ends_field(), &run_ends_field);
        assert_eq!(array.values_field(), &values_field);
        array.to_data().validate_full().unwrap();
    }

    #[test]
    fn test_run_array_try_new_with_fields_nullability() {
        let run_ends_field = Arc::new(Field::new("run_ends", DataType::Int32, false));
        let nullable_values_field = Arc::new(Field::new("values", DataType::Utf8, true));
        let non_nullable_values_field = Arc::new(Field::new("values", DataType::Utf8, false));

        // Nullable values field accepts nulls in values.
        let values_with_null: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), None]));
        let array = RunArray::<Int32Type>::try_new_with_fields(
            Arc::clone(&run_ends_field),
            nullable_values_field,
            ScalarBuffer::from(vec![1, 3]),
            Arc::clone(&values_with_null),
        )
        .unwrap();
        assert_eq!(array.logical_null_count(), 2);
        array.to_data().validate_full().unwrap();

        // Non-nullable values field accepts a zero-null validity buffer.
        let valid_with_null_buf: ArrayRef = Arc::new(Int32Array::new(
            vec![7, 8].into(),
            Some(NullBuffer::new_valid(2)),
        ));
        let array = RunArray::<Int32Type>::try_new_with_fields(
            Arc::clone(&run_ends_field),
            Arc::new(Field::new("values", DataType::Int32, false)),
            ScalarBuffer::from(vec![2, 3]),
            valid_with_null_buf,
        )
        .unwrap();
        assert_eq!(array.len(), 3);
        array.to_data().validate_full().unwrap();

        // Non-nullable values field rejects direct nulls (matching ListArray/StructArray).
        let err = RunArray::<Int32Type>::try_new_with_fields(
            Arc::clone(&run_ends_field),
            non_nullable_values_field,
            ScalarBuffer::from(vec![1, 3]),
            values_with_null,
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "Invalid argument error: Non-nullable values field of RunArray \"values\" cannot contain nulls"
        );

        // Non-nullable values field rejects logical nulls (e.g. dictionary pointing to null value).
        let dict_keys = crate::Int8Array::from(vec![0, 1]);
        let dict_values: ArrayRef = Arc::new(Int32Array::from(vec![Some(10), None]));
        let dict_array: ArrayRef =
            Arc::new(crate::DictionaryArray::<Int8Type>::try_new(dict_keys, dict_values).unwrap());
        let dict_field = Arc::new(Field::new(
            "dict_vals",
            dict_array.data_type().clone(),
            false,
        ));
        let err = RunArray::<Int32Type>::try_new_with_fields(
            Arc::clone(&run_ends_field),
            dict_field,
            ScalarBuffer::from(vec![1, 2]),
            dict_array,
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "Invalid argument error: Non-nullable values field of RunArray \"dict_vals\" cannot contain nulls"
        );

        // Non-nullable values field rejects non-empty NullArray.
        let null_array: ArrayRef = Arc::new(crate::NullArray::new(1));
        let err = RunArray::<Int32Type>::try_new_with_fields(
            run_ends_field,
            Arc::new(Field::new("null_vals", DataType::Null, false)),
            ScalarBuffer::from(vec![2]),
            null_array,
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "Invalid argument error: Non-nullable values field of RunArray \"null_vals\" cannot contain nulls"
        );
    }

    #[test]
    fn test_run_array_try_new_with_fields_validation_errors() {
        let valid_run_ends_field = Arc::new(Field::new("run_ends", DataType::Int32, false));
        let valid_values_field = Arc::new(Field::new("values", DataType::Utf8, true));
        let valid_values: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));

        // Arrow REE spec requires the run_ends field to be non-nullable.
        let err = RunArray::<Int32Type>::try_new_with_fields(
            Arc::new(Field::new("run_ends", DataType::Int32, true)),
            Arc::clone(&valid_values_field),
            ScalarBuffer::from(vec![1, 2]),
            Arc::clone(&valid_values),
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "Invalid argument error: The nullable should be set to false for the field defining run_ends array."
        );

        // run_ends_field data type must match the RunEndIndexType R.
        let err = RunArray::<Int32Type>::try_new_with_fields(
            Arc::new(Field::new("ends", DataType::Int64, false)),
            Arc::clone(&valid_values_field),
            ScalarBuffer::from(vec![1, 2]),
            Arc::clone(&valid_values),
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "Invalid argument error: RunArray expected run_ends data type Int32 got Int64 for \"ends\""
        );

        // values_field data type must match values.data_type().
        let err = RunArray::<Int32Type>::try_new_with_fields(
            Arc::clone(&valid_run_ends_field),
            Arc::new(Field::new("vals", DataType::Int32, true)),
            ScalarBuffer::from(vec![1, 2]),
            Arc::clone(&valid_values),
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "Invalid argument error: RunArray expected values data type Int32 got Utf8 for \"vals\""
        );

        // Physical lengths of run_ends and values must match.
        let err = RunArray::<Int32Type>::try_new_with_fields(
            Arc::clone(&valid_run_ends_field),
            Arc::clone(&valid_values_field),
            ScalarBuffer::from(vec![1, 2, 3]),
            Arc::clone(&valid_values),
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "Invalid argument error: The run_ends array length should be the same as values array length. Run_ends array length is 3, values array length is 2"
        );

        // Run ends must be strictly positive.
        let err = RunArray::<Int32Type>::try_new_with_fields(
            Arc::clone(&valid_run_ends_field),
            Arc::clone(&valid_values_field),
            ScalarBuffer::from(vec![0, 2]),
            Arc::clone(&valid_values),
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "Invalid argument error: The values in run_ends array should be strictly positive. Found value 0 at index 0 that does not match the criteria."
        );

        let err = RunArray::<Int32Type>::try_new_with_fields(
            Arc::clone(&valid_run_ends_field),
            Arc::clone(&valid_values_field),
            ScalarBuffer::from(vec![-1, 2]),
            Arc::clone(&valid_values),
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "Invalid argument error: The values in run_ends array should be strictly positive. Found value -1 at index 0 that does not match the criteria."
        );

        // Run ends must be strictly increasing.
        let err = RunArray::<Int32Type>::try_new_with_fields(
            Arc::clone(&valid_run_ends_field),
            Arc::clone(&valid_values_field),
            ScalarBuffer::from(vec![2, 2]),
            valid_values,
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "Invalid argument error: The values in run_ends array should be strictly increasing. Found value 2 at index 1 with previous value 2 that does not match the criteria."
        );

        let three_values: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "c"]));
        let err = RunArray::<Int32Type>::try_new_with_fields(
            valid_run_ends_field,
            valid_values_field,
            ScalarBuffer::from(vec![1, 3, 2]),
            three_values,
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "Invalid argument error: The values in run_ends array should be strictly increasing. Found value 2 at index 2 with previous value 3 that does not match the criteria."
        );
    }
}
