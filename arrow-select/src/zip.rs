// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`zip`]: Combine values from two arrays based on boolean mask

use crate::filter::{SlicesIterator, prep_null_mask_filter};
use arrow_array::cast::AsArray;
use arrow_array::types::{
    BinaryType, BinaryViewType, ByteArrayType, ByteViewType, LargeBinaryType, LargeUtf8Type,
    StringViewType, Utf8Type,
};
use arrow_array::*;
use arrow_buffer::{
    ArrowNativeType, BooleanBuffer, Buffer, MutableBuffer, NullBuffer, OffsetBuffer, ScalarBuffer,
    ToByteSlice,
};
use arrow_data::transform::MutableArrayData;
use arrow_data::{ArrayData, ByteView, MAX_INLINE_VIEW_LEN};
use arrow_schema::{ArrowError, DataType};
use std::fmt::{Debug, Formatter};
use std::hash::Hash;
use std::marker::PhantomData;
use std::ops::{BitAnd, BitOr, Not};
use std::sync::{Arc, OnceLock};

/// Zip two arrays by some boolean mask.
///
/// - Where `mask` is `true`, values of `truthy` are taken
/// - Where `mask` is `false` or `NULL`, values of `falsy` are taken
///
/// # Example: `zip` two arrays
/// ```
/// # use std::sync::Arc;
/// # use arrow_array::{ArrayRef, BooleanArray, Int32Array};
/// # use arrow_select::zip::zip;
/// // mask: [true, true, false, NULL, true]
/// let mask = BooleanArray::from(vec![
///   Some(true), Some(true), Some(false), None, Some(true)
/// ]);
/// // truthy array: [1, NULL, 3, 4, 5]
/// let truthy = Int32Array::from(vec![
///   Some(1), None, Some(3), Some(4), Some(5)
/// ]);
/// // falsy array: [10, 20, 30, 40, 50]
/// let falsy = Int32Array::from(vec![
///   Some(10), Some(20), Some(30), Some(40), Some(50)
/// ]);
/// // zip with this mask select the first, second and last value from `truthy`
/// // and the third and fourth value from `falsy`
/// let result = zip(&mask, &truthy, &falsy).unwrap();
/// // Expected: [1, NULL, 30, 40, 5]
/// let expected: ArrayRef = Arc::new(Int32Array::from(vec![
///   Some(1), None, Some(30), Some(40), Some(5)
/// ]));
/// assert_eq!(&result, &expected);
/// ```
///
/// # Example: `zip` and array with a scalar
///
/// Use `zip` to replace certain values in an array with a scalar
///
/// ```
/// # use std::sync::Arc;
/// # use arrow_array::{ArrayRef, BooleanArray, Int32Array};
/// # use arrow_select::zip::zip;
/// // mask: [true, true, false, NULL, true]
/// let mask = BooleanArray::from(vec![
///   Some(true), Some(true), Some(false), None, Some(true)
/// ]);
/// //  array: [1, NULL, 3, 4, 5]
/// let arr = Int32Array::from(vec![
///   Some(1), None, Some(3), Some(4), Some(5)
/// ]);
/// // scalar: 42
/// let scalar = Int32Array::new_scalar(42);
/// // zip the array with the  mask select the first, second and last value from `arr`
/// // and fill the third and fourth value with the scalar 42
/// let result = zip(&mask, &arr, &scalar).unwrap();
/// // Expected: [1, NULL, 42, 42, 5]
/// let expected: ArrayRef = Arc::new(Int32Array::from(vec![
///   Some(1), None, Some(42), Some(42), Some(5)
/// ]));
/// assert_eq!(&result, &expected);
/// ```
pub fn zip(
    mask: &BooleanArray,
    truthy: &dyn Datum,
    falsy: &dyn Datum,
) -> Result<ArrayRef, ArrowError> {
    let (truthy_array, truthy_is_scalar) = truthy.get();
    let (falsy_array, falsy_is_scalar) = falsy.get();

    if falsy_is_scalar && truthy_is_scalar {
        let zipper = ScalarZipper::try_new(truthy, falsy)?;
        return zipper.zip_impl.create_output(mask);
    }

    let truthy = truthy_array;
    let falsy = falsy_array;

    if truthy.data_type() != falsy.data_type() {
        return Err(ArrowError::InvalidArgumentError(
            "arguments need to have the same data type".into(),
        ));
    }

    if truthy_is_scalar && truthy.len() != 1 {
        return Err(ArrowError::InvalidArgumentError(
            "scalar arrays must have 1 element".into(),
        ));
    }
    if !truthy_is_scalar && truthy.len() != mask.len() {
        return Err(ArrowError::InvalidArgumentError(
            "all arrays should have the same length".into(),
        ));
    }
    if falsy_is_scalar && falsy.len() != 1 {
        return Err(ArrowError::InvalidArgumentError(
            "scalar arrays must have 1 element".into(),
        ));
    }
    if !falsy_is_scalar && falsy.len() != mask.len() {
        return Err(ArrowError::InvalidArgumentError(
            "all arrays should have the same length".into(),
        ));
    }

    if truthy_is_scalar != falsy_is_scalar {
        let (array, scalar) = if truthy_is_scalar {
            (falsy, truthy)
        } else {
            (truthy, falsy)
        };
        if let Some(output) = zip_primitive_with_scalar(mask, array, scalar, truthy_is_scalar) {
            return output;
        }
    }

    let falsy = falsy.to_data();
    let truthy = truthy.to_data();

    zip_impl(mask, &truthy, truthy_is_scalar, &falsy, falsy_is_scalar)
}

/// [`zip`] of a primitive `array` with a `scalar` on the other side, or `None` for the types it
/// does not handle. `scalar_is_truthy` says which side the scalar is on.
///
/// The output values are a select per row between the array's value and the scalar's, and its
/// null buffer has a closed form, so no row goes through [`MutableArrayData`]. With a null
/// scalar the values under the scalar's rows are never read, so the array's values buffer is
/// shared as it is.
fn zip_primitive_with_scalar(
    mask: &BooleanArray,
    array: &dyn Array,
    scalar: &dyn Array,
    scalar_is_truthy: bool,
) -> Option<Result<ArrayRef, ArrowError>> {
    let width = array.data_type().primitive_width()?;
    let array = array.to_data();
    let scalar = scalar.to_data();
    let len = array.len();

    // The rows that take the array's value
    let mut from_array = maybe_prep_null_mask_filter(mask);
    if scalar_is_truthy {
        from_array = !&from_array;
    }

    let scalar_valid = scalar.is_valid(0);
    let nulls = match (scalar_valid, array.nulls()) {
        (true, None) => None,
        (true, Some(nulls)) => Some(nulls.inner() | &!&from_array),
        (false, None) => Some(from_array.clone()),
        (false, Some(nulls)) => Some(nulls.inner() & &from_array),
    };

    let values = if scalar_valid {
        match width {
            1 => blend::<i8, 1>(&from_array, &array, &scalar)?,
            2 => blend::<i16, 1>(&from_array, &array, &scalar)?,
            4 => blend::<i32, 1>(&from_array, &array, &scalar)?,
            8 => blend::<i64, 1>(&from_array, &array, &scalar)?,
            16 => blend::<i64, 2>(&from_array, &array, &scalar)?,
            32 => blend::<i64, 4>(&from_array, &array, &scalar)?,
            _ => return None,
        }
    } else {
        array.buffers()[0].slice_with_length(array.offset() * width, len * width)
    };

    let data = ArrayData::builder(array.data_type().clone())
        .len(len)
        .add_buffer(values)
        .nulls(nulls.map(NullBuffer::new));
    Some(data.build().map(make_array))
}

/// An integer lane that [`blend`] selects with.
trait BlendLane:
    ArrowNativeType + BitAnd<Output = Self> + BitOr<Output = Self> + Not<Output = Self>
{
    /// `mask` (0 or -1) at this width.
    fn from_mask(mask: i32) -> Self;
}

macro_rules! blend_lane {
    ($($t:ty),*) => {
        $(impl BlendLane for $t {
            #[inline]
            fn from_mask(mask: i32) -> Self {
                mask as $t
            }
        })*
    };
}
blend_lane!(i8, i16, i64);

impl BlendLane for i32 {
    #[inline]
    fn from_mask(mask: i32) -> Self {
        mask
    }
}

/// For each bit of `word`, an `i32` with all bits set if it is set, else clear.
#[inline]
fn lane_masks(word: u64) -> [i32; 64] {
    // Each mask tests a constant bit of one byte of the word. This compiles without a branch per
    // bit on x86_64 (SSE2) and aarch64.
    let mut masks = [0; 64];
    let (mask_bytes, _) = masks.as_chunks_mut::<8>();
    for (masks, byte) in mask_bytes.iter_mut().zip(word.to_le_bytes()) {
        let byte = i32::from(byte);
        for (j, mask) in masks.iter_mut().enumerate() {
            let bit = 1 << j;
            *mask = -i32::from(byte & bit == bit);
        }
    }
    masks
}

/// The values of `array` where `from_array` is set and the scalar's value elsewhere. Each value
/// is read as `K` integers `U`, so a 16 or 32 byte value is 2 or 4 lanes of `i64` under one mask.
/// `None` if either values buffer is not aligned to `U`.
fn blend<U: BlendLane, const K: usize>(
    from_array: &BooleanBuffer,
    array: &ArrayData,
    scalar: &ArrayData,
) -> Option<Buffer> {
    fn rows<U: ArrowNativeType, const K: usize>(data: &ArrayData) -> Option<&[[U; K]]> {
        let buffer = &data.buffers()[0];
        let aligned = buffer.as_ptr().align_offset(align_of::<U>()) == 0;
        aligned.then(|| {
            let values = &buffer.typed_data::<U>()[data.offset() * K..][..data.len() * K];
            values.as_chunks::<K>().0
        })
    }
    let values = rows::<U, K>(array)?;
    let scalar = rows::<U, K>(scalar)?[0];

    // Each block of 64 rows is appended as a whole, so the output is written once and never
    // zeroed first.
    let mut output = MutableBuffer::with_capacity(values.len() * K * size_of::<U>());
    let (value_blocks, value_rest) = values.as_chunks::<64>();
    let mut words = from_array.bit_chunks().iter_padded();
    let fill = [scalar; 64];
    let mut blended = fill;

    for (values, word) in value_blocks.iter().zip(&mut words) {
        let block = match word {
            u64::MAX => values,
            0 => &fill,
            _ => {
                // The lane masks go to an array first. Computed inside the select, they let LLVM
                // turn it into a branch per row around a conditional load, which mispredicts on
                // every other row of a random mask.
                let masks = lane_masks(word);
                for ((output, values), &mask) in blended.iter_mut().zip(values).zip(&masks) {
                    let lane = U::from_mask(mask);
                    for ((output, &value), &scalar) in output.iter_mut().zip(values).zip(&scalar) {
                        *output = (value & lane) | (scalar & !lane);
                    }
                }
                &blended
            }
        };
        output.extend_from_slice(block.as_flattened());
    }
    let word = words.next().unwrap_or_default();
    for (j, value) in value_rest.iter().enumerate() {
        output.extend_from_slice(if (word >> j) & 1 != 0 { value } else { &scalar });
    }
    Some(output.into())
}

fn count_true_runs(mask: &BooleanBuffer) -> usize {
    let mut slices = 0;
    let mut previous = 0;
    for chunk in mask.bit_chunks().iter_padded() {
        let starts = chunk & !((chunk << 1) | previous);
        slices += starts.count_ones() as usize;
        previous = chunk >> 63;
    }
    slices
}

fn should_use_interleave(mask: &BooleanBuffer) -> bool {
    const MIN_LEN: usize = 1024;

    // Interleave's fixed dispatch and index construction costs are not competitive
    // for small arrays. For larger arrays, use the run count that determines the
    // amount of work performed by the MutableArrayData implementation.
    mask.len() >= MIN_LEN && count_true_runs(mask) > mask.len() / 8
}

fn interleave_arrays(
    mask: &BooleanBuffer,
    truthy: &ArrayData,
    truthy_is_scalar: bool,
    falsy: &ArrayData,
    falsy_is_scalar: bool,
) -> Result<ArrayRef, ArrowError> {
    let truthy = make_array(truthy.clone());
    let falsy = make_array(falsy.clone());
    let indices: Vec<_> = mask
        .iter()
        .enumerate()
        .map(|(idx, selected)| {
            let is_scalar = if selected {
                truthy_is_scalar
            } else {
                falsy_is_scalar
            };
            // A scalar is a single row array, so every row reads its first value
            (usize::from(!selected), if is_scalar { 0 } else { idx })
        })
        .collect();
    crate::interleave::interleave(&[truthy.as_ref(), falsy.as_ref()], &indices)
}

fn zip_impl(
    mask: &BooleanArray,
    truthy: &ArrayData,
    truthy_is_scalar: bool,
    falsy: &ArrayData,
    falsy_is_scalar: bool,
) -> Result<ArrayRef, ArrowError> {
    let mask_buffer = maybe_prep_null_mask_filter(mask);
    if !truthy_is_scalar && !falsy_is_scalar && should_use_interleave(&mask_buffer) {
        return interleave_arrays(&mask_buffer, truthy, false, falsy, false);
    }

    let mut mutable = match MutableArrayData::try_new(vec![truthy, falsy], false, truthy.len()) {
        Ok(mutable) => mutable,
        // `MutableArrayData` concatenates the two dictionaries, which can overflow
        // the key type even when their merged values fit, so let `interleave`
        // merge them instead
        Err(ArrowError::DictionaryKeyOverflowError) => {
            return interleave_arrays(
                &mask_buffer,
                truthy,
                truthy_is_scalar,
                falsy,
                falsy_is_scalar,
            );
        }
        Err(e) => return Err(e),
    };

    // the SlicesIterator slices only the true values. So the gaps left by this iterator we need to
    // fill with falsy values

    // keep track of how much is filled
    let mut filled = 0;

    for (start, end) in SlicesIterator::from(&mask_buffer) {
        // the gap needs to be filled with falsy values
        if start > filled {
            if falsy_is_scalar {
                for _ in filled..start {
                    // Copy the first item from the 'falsy' array into the output buffer.
                    mutable.try_extend(1, 0, 1)?;
                }
            } else {
                mutable.try_extend(1, filled, start)?;
            }
        }
        // fill with truthy values
        if truthy_is_scalar {
            for _ in start..end {
                // Copy the first item from the 'truthy' array into the output buffer.
                mutable.try_extend(0, 0, 1)?;
            }
        } else {
            mutable.try_extend(0, start, end)?;
        }
        filled = end;
    }
    // the remaining part is falsy
    if filled < mask.len() {
        if falsy_is_scalar {
            for _ in filled..mask.len() {
                // Copy the first item from the 'falsy' array into the output buffer.
                mutable.try_extend(1, 0, 1)?;
            }
        } else {
            mutable.try_extend(1, filled, mask.len())?;
        }
    }

    let data = mutable.freeze();
    Ok(make_array(data))
}

/// Zipper for 2 scalars
///
/// Useful for using in `IF <expr> THEN <scalar> ELSE <scalar> END` expressions
///
/// # Example
/// ```
/// # use std::sync::Arc;
/// # use arrow_array::{ArrayRef, BooleanArray, Int32Array, Scalar, cast::AsArray, types::Int32Type};
///
/// # use arrow_select::zip::ScalarZipper;
/// let scalar_truthy = Scalar::new(Int32Array::from_value(42, 1));
/// let scalar_falsy = Scalar::new(Int32Array::from_value(123, 1));
/// let zipper = ScalarZipper::try_new(&scalar_truthy, &scalar_falsy).unwrap();
///
/// // Later when we have a boolean mask
/// let mask = BooleanArray::from(vec![true, false, true, false, true]);
/// let result = zipper.zip(&mask).unwrap();
/// let actual = result.as_primitive::<Int32Type>();
/// let expected = Int32Array::from(vec![Some(42), Some(123), Some(42), Some(123), Some(42)]);
/// ```
///
#[derive(Debug, Clone)]
pub struct ScalarZipper {
    zip_impl: Arc<dyn ZipImpl>,
}

impl ScalarZipper {
    /// Try to create a new ScalarZipper from two scalar Datum
    ///
    /// # Errors
    /// returns error if:
    /// - the two Datum have different data types
    /// - either Datum is not a scalar (or has more than 1 element)
    ///
    pub fn try_new(truthy: &dyn Datum, falsy: &dyn Datum) -> Result<Self, ArrowError> {
        let (truthy, truthy_is_scalar) = truthy.get();
        let (falsy, falsy_is_scalar) = falsy.get();

        if truthy.data_type() != falsy.data_type() {
            return Err(ArrowError::InvalidArgumentError(
                "arguments need to have the same data type".into(),
            ));
        }

        if !truthy_is_scalar {
            return Err(ArrowError::InvalidArgumentError(
                "only scalar arrays are supported".into(),
            ));
        }

        if !falsy_is_scalar {
            return Err(ArrowError::InvalidArgumentError(
                "only scalar arrays are supported".into(),
            ));
        }

        if truthy.len() != 1 {
            return Err(ArrowError::InvalidArgumentError(
                "scalar arrays must have 1 element".into(),
            ));
        }
        if falsy.len() != 1 {
            return Err(ArrowError::InvalidArgumentError(
                "scalar arrays must have 1 element".into(),
            ));
        }

        macro_rules! primitive_size_helper {
            ($t:ty) => {
                Arc::new(PrimitiveScalarImpl::<$t>::new(truthy, falsy)) as Arc<dyn ZipImpl>
            };
        }

        let zip_impl = downcast_primitive! {
            truthy.data_type() => (primitive_size_helper),
            DataType::Utf8 => {
                Arc::new(BytesScalarImpl::<Utf8Type>::new(truthy, falsy)) as Arc<dyn ZipImpl>
            },
            DataType::LargeUtf8 => {
                Arc::new(BytesScalarImpl::<LargeUtf8Type>::new(truthy, falsy)) as Arc<dyn ZipImpl>
            },
            DataType::Binary => {
                Arc::new(BytesScalarImpl::<BinaryType>::new(truthy, falsy)) as Arc<dyn ZipImpl>
            },
            DataType::LargeBinary => {
                Arc::new(BytesScalarImpl::<LargeBinaryType>::new(truthy, falsy)) as Arc<dyn ZipImpl>
            },
            DataType::Utf8View => {
                Arc::new(ByteViewScalarImpl::<StringViewType>::new(truthy, falsy)) as Arc<dyn ZipImpl>
            },
            DataType::BinaryView => {
                Arc::new(ByteViewScalarImpl::<BinaryViewType>::new(truthy, falsy)) as Arc<dyn ZipImpl>
            },
            _ => {
                Arc::new(FallbackImpl::new(truthy, falsy)) as Arc<dyn ZipImpl>
            },
        };

        Ok(Self { zip_impl })
    }

    /// Creating output array based on input boolean array and the two scalar values the zipper was created with
    /// See struct level documentation for examples.
    pub fn zip(&self, mask: &BooleanArray) -> Result<ArrayRef, ArrowError> {
        self.zip_impl.create_output(mask)
    }
}

/// Impl for creating output array based on a mask
trait ZipImpl: Debug + Send + Sync {
    /// Creating output array based on input boolean array
    fn create_output(&self, input: &BooleanArray) -> Result<ArrayRef, ArrowError>;
}

#[derive(Debug, PartialEq)]
struct FallbackImpl {
    truthy: ArrayData,
    falsy: ArrayData,
}

impl FallbackImpl {
    fn new(left: &dyn Array, right: &dyn Array) -> Self {
        Self {
            truthy: left.to_data(),
            falsy: right.to_data(),
        }
    }
}

impl ZipImpl for FallbackImpl {
    fn create_output(&self, predicate: &BooleanArray) -> Result<ArrayRef, ArrowError> {
        zip_impl(predicate, &self.truthy, true, &self.falsy, true)
    }
}

struct PrimitiveScalarImpl<T: ArrowPrimitiveType> {
    data_type: DataType,
    truthy: Option<T::Native>,
    falsy: Option<T::Native>,
}

impl<T: ArrowPrimitiveType> Debug for PrimitiveScalarImpl<T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PrimitiveScalarImpl")
            .field("data_type", &self.data_type)
            .field("truthy", &self.truthy)
            .field("falsy", &self.falsy)
            .finish()
    }
}

impl<T: ArrowPrimitiveType> PrimitiveScalarImpl<T> {
    fn new(truthy: &dyn Array, falsy: &dyn Array) -> Self {
        Self {
            data_type: truthy.data_type().clone(),
            truthy: Self::get_value_from_scalar(truthy),
            falsy: Self::get_value_from_scalar(falsy),
        }
    }

    fn get_value_from_scalar(scalar: &dyn Array) -> Option<T::Native> {
        if scalar.is_null(0) {
            None
        } else {
            let value = scalar.as_primitive::<T>().value(0);

            Some(value)
        }
    }

    /// return an output array that has
    /// `value` in all locations where predicate is true
    /// `null` otherwise
    fn get_scalar_and_null_buffer_for_single_non_nullable(
        predicate: BooleanBuffer,
        value: T::Native,
    ) -> (Vec<T::Native>, Option<NullBuffer>) {
        let result_len = predicate.len();
        let nulls = NullBuffer::new(predicate);
        let scalars = vec![value; result_len];

        (scalars, Some(nulls))
    }
}

impl<T: ArrowPrimitiveType> ZipImpl for PrimitiveScalarImpl<T> {
    fn create_output(&self, predicate: &BooleanArray) -> Result<ArrayRef, ArrowError> {
        let result_len = predicate.len();
        // Nulls are treated as false
        let predicate = maybe_prep_null_mask_filter(predicate);

        let (scalars, nulls): (Vec<T::Native>, Option<NullBuffer>) = match (self.truthy, self.falsy)
        {
            (Some(truthy_val), Some(falsy_val)) => {
                let scalars: Vec<T::Native> = predicate
                    .iter()
                    .map(|b| if b { truthy_val } else { falsy_val })
                    .collect();

                (scalars, None)
            }
            (Some(truthy_val), None) => {
                // If a value is true we need the TRUTHY and the null buffer will have 1 (meaning not null)
                // If a value is false we need the FALSY and the null buffer will have 0 (meaning null)

                Self::get_scalar_and_null_buffer_for_single_non_nullable(predicate, truthy_val)
            }
            (None, Some(falsy_val)) => {
                // Flipping the boolean buffer as we want the opposite of the TRUE case
                //
                // if the condition is true we want null so we need to NOT the value so we get 0 (meaning null)
                // if the condition is false we want the FALSY value so we need to NOT the value so we get 1 (meaning not null)
                let predicate = predicate.not();

                Self::get_scalar_and_null_buffer_for_single_non_nullable(predicate, falsy_val)
            }
            (None, None) => {
                // All values are null
                let nulls = NullBuffer::new_null(result_len);
                let scalars = vec![T::default_value(); result_len];

                (scalars, Some(nulls))
            }
        };

        let scalars = ScalarBuffer::<T::Native>::from(scalars);
        let output = PrimitiveArray::<T>::try_new(scalars, nulls)?;

        // Keep decimal precisions, scales or timestamps timezones
        let output = output.with_data_type(self.data_type.clone());

        Ok(Arc::new(output))
    }
}

#[derive(PartialEq, Hash)]
struct BytesScalarImpl<T: ByteArrayType> {
    truthy: Option<Vec<u8>>,
    falsy: Option<Vec<u8>>,
    phantom: PhantomData<T>,
}

impl<T: ByteArrayType> Debug for BytesScalarImpl<T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BytesScalarImpl")
            .field("truthy", &self.truthy)
            .field("falsy", &self.falsy)
            .finish()
    }
}

impl<T: ByteArrayType> BytesScalarImpl<T> {
    fn new(truthy_value: &dyn Array, falsy_value: &dyn Array) -> Self {
        Self {
            truthy: Self::get_value_from_scalar(truthy_value),
            falsy: Self::get_value_from_scalar(falsy_value),
            phantom: PhantomData,
        }
    }

    fn get_value_from_scalar(scalar: &dyn Array) -> Option<Vec<u8>> {
        if scalar.is_null(0) {
            None
        } else {
            let bytes: &[u8] = scalar.as_bytes::<T>().value(0).as_ref();

            Some(bytes.to_vec())
        }
    }

    /// return an output array that has
    /// `value` in all locations where predicate is true
    /// `null` otherwise
    #[expect(clippy::type_complexity)]
    fn get_scalar_and_null_buffer_for_single_non_nullable(
        predicate: BooleanBuffer,
        value: &[u8],
    ) -> Result<(Buffer, OffsetBuffer<T::Offset>, Option<NullBuffer>), ArrowError> {
        let value_length = value.len();

        let number_of_true = predicate.count_set_bits();

        // Fast path for all nulls
        if number_of_true == 0 {
            // All values are null
            let nulls = NullBuffer::new_null(predicate.len());

            return Ok((
                // Empty bytes
                Buffer::from(&[]),
                // All nulls so all lengths are 0
                OffsetBuffer::<T::Offset>::new_zeroed(predicate.len()),
                Some(nulls),
            ));
        }

        let offsets = OffsetBuffer::<T::Offset>::from_lengths(
            predicate.iter().map(|b| if b { value_length } else { 0 }),
        );

        let mut bytes = MutableBuffer::default();
        bytes
            .try_repeat_slice_n_times(value, number_of_true)
            .map_err(|e| ArrowError::MemoryError(e.to_string()))?;

        let bytes = Buffer::from(bytes);

        // If a value is true we need the TRUTHY and the null buffer will have 1 (meaning not null)
        // If a value is false we need the FALSY and the null buffer will have 0 (meaning null)
        let nulls = NullBuffer::new(predicate);

        Ok((bytes, offsets, Some(nulls)))
    }

    /// Create a [`Buffer`] where `value` slice is repeated `number_of_values` times
    /// and [`OffsetBuffer`] where there are `number_of_values` lengths, and all equals to `value` length
    fn get_bytes_and_offset_for_all_same_value(
        number_of_values: usize,
        value: &[u8],
    ) -> Result<(Buffer, OffsetBuffer<T::Offset>), ArrowError> {
        let value_length = value.len();

        let offsets =
            OffsetBuffer::<T::Offset>::from_repeated_length(value_length, number_of_values);

        let mut bytes = MutableBuffer::default();
        bytes
            .try_repeat_slice_n_times(value, number_of_values)
            .map_err(|e| ArrowError::MemoryError(e.to_string()))?;
        let bytes = Buffer::from(bytes);

        Ok((bytes, offsets))
    }

    fn create_output_on_non_nulls(
        predicate: &BooleanBuffer,
        truthy_val: &[u8],
        falsy_val: &[u8],
    ) -> Result<(Buffer, OffsetBuffer<<T as ByteArrayType>::Offset>), ArrowError> {
        let true_count = predicate.count_set_bits();

        match true_count {
            0 => {
                // All values are falsy
                return Self::get_bytes_and_offset_for_all_same_value(predicate.len(), falsy_val);
            }
            n if n == predicate.len() => {
                // All values are truthy
                return Self::get_bytes_and_offset_for_all_same_value(predicate.len(), truthy_val);
            }

            _ => {
                // Fallback
            }
        }

        let total_number_of_bytes = true_count
            .checked_mul(truthy_val.len())
            .and_then(|truthy_bytes| {
                let falsy_bytes = (predicate.len() - true_count).checked_mul(falsy_val.len())?;
                truthy_bytes.checked_add(falsy_bytes)
            })
            .ok_or_else(|| ArrowError::MemoryError("zip output size overflow".to_string()))?;
        T::Offset::from_usize(total_number_of_bytes)
            .ok_or(ArrowError::OffsetOverflowError(total_number_of_bytes))?;
        let mut mutable = MutableBuffer::try_with_capacity(total_number_of_bytes)
            .map_err(|e| ArrowError::MemoryError(e.to_string()))?;
        let mut offsets = Vec::<T::Offset>::with_capacity(predicate.len() + 1);
        offsets.push(T::Offset::usize_as(0));
        let mut current_offset: usize = 0;

        // keep track of how much is filled
        let mut filled = 0;

        let truthy_len = truthy_val.len();
        let falsy_len = falsy_val.len();

        // Each run's offsets are bounded by the checked total output size.
        SlicesIterator::from(predicate).try_for_each(|(start, end)| -> Result<(), ArrowError> {
            // the gap needs to be filled with falsy values
            if start > filled {
                let false_repeat_count = start - filled;
                // Push false value `repeat_count` times
                mutable
                    .try_repeat_slice_n_times(falsy_val, false_repeat_count)
                    .map_err(|e| ArrowError::MemoryError(e.to_string()))?;

                let start_offset = current_offset;
                current_offset += falsy_len * false_repeat_count;
                offsets.extend(
                    (1..=false_repeat_count)
                        .map(|index| T::Offset::usize_as(start_offset + index * falsy_len)),
                );
            }

            let true_repeat_count = end - start;
            // fill with truthy values
            mutable
                .try_repeat_slice_n_times(truthy_val, true_repeat_count)
                .map_err(|e| ArrowError::MemoryError(e.to_string()))?;

            let start_offset = current_offset;
            current_offset += truthy_len * true_repeat_count;
            offsets.extend(
                (1..=true_repeat_count)
                    .map(|index| T::Offset::usize_as(start_offset + index * truthy_len)),
            );
            filled = end;
            Ok(())
        })?;
        // the remaining part is falsy
        if filled < predicate.len() {
            let false_repeat_count = predicate.len() - filled;
            // Copy the first item from the 'falsy' array into the output buffer.
            mutable
                .try_repeat_slice_n_times(falsy_val, false_repeat_count)
                .map_err(|e| ArrowError::MemoryError(e.to_string()))?;

            let start_offset = current_offset;
            current_offset += falsy_len * false_repeat_count;
            offsets.extend(
                (1..=false_repeat_count)
                    .map(|index| T::Offset::usize_as(start_offset + index * falsy_len)),
            );
        }

        debug_assert_eq!(current_offset, total_number_of_bytes);
        // SAFETY: offsets start at zero, are monotonically increasing, and fit in T::Offset.
        let offsets = unsafe { OffsetBuffer::new_unchecked(offsets.into()) };
        Ok((mutable.into(), offsets))
    }
}

impl<T: ByteArrayType> ZipImpl for BytesScalarImpl<T> {
    fn create_output(&self, predicate: &BooleanArray) -> Result<ArrayRef, ArrowError> {
        let result_len = predicate.len();
        // Nulls are treated as false
        let predicate = maybe_prep_null_mask_filter(predicate);

        let (bytes, offsets, nulls): (Buffer, OffsetBuffer<T::Offset>, Option<NullBuffer>) =
            match (self.truthy.as_deref(), self.falsy.as_deref()) {
                (Some(truthy_val), Some(falsy_val)) => {
                    let (bytes, offsets) =
                        Self::create_output_on_non_nulls(&predicate, truthy_val, falsy_val)?;

                    (bytes, offsets, None)
                }
                (Some(truthy_val), None) => {
                    Self::get_scalar_and_null_buffer_for_single_non_nullable(predicate, truthy_val)?
                }
                (None, Some(falsy_val)) => {
                    // Flipping the boolean buffer as we want the opposite of the TRUE case
                    //
                    // if the condition is true we want null so we need to NOT the value so we get 0 (meaning null)
                    // if the condition is false we want the FALSE value so we need to NOT the value so we get 1 (meaning not null)
                    let predicate = predicate.not();
                    Self::get_scalar_and_null_buffer_for_single_non_nullable(predicate, falsy_val)?
                }
                (None, None) => {
                    // All values are null
                    let nulls = NullBuffer::new_null(result_len);

                    (
                        // Empty bytes
                        Buffer::from(&[]),
                        // All nulls so all lengths are 0
                        OffsetBuffer::<T::Offset>::new_zeroed(predicate.len()),
                        Some(nulls),
                    )
                }
            };

        let output = unsafe {
            // Safety: the values are based on valid inputs
            // and `try_new` is expensive for strings as it validate that the input is valid utf8
            GenericByteArray::<T>::new_unchecked(offsets, bytes, nulls)
        };

        Ok(Arc::new(output))
    }
}

fn maybe_prep_null_mask_filter(predicate: &BooleanArray) -> BooleanBuffer {
    // Nulls are treated as false
    if predicate.null_count() == 0 {
        predicate.values().clone()
    } else {
        let cleaned = prep_null_mask_filter(predicate);
        let (boolean_buffer, _) = cleaned.into_parts();
        boolean_buffer
    }
}

struct ByteViewScalar {
    /// The scalar view. When out-of-line (`length > MAX_INLINE_VIEW_LEN`),
    /// `buffer_index` is normalized to `0` and `buffer` is `Some(...)`.
    view: u128,
    buffer: Option<Buffer>,
}

impl ByteViewScalar {
    fn from_array<T: ByteViewType>(scalar: &dyn Array) -> Option<Self> {
        if scalar.is_null(0) {
            return None;
        }
        let byte_view_array = scalar.as_byte_view::<T>();
        let raw_view = byte_view_array.views()[0];
        if (raw_view as u32) <= MAX_INLINE_VIEW_LEN {
            Some(Self {
                view: raw_view,
                buffer: None,
            })
        } else {
            let byte_view = ByteView::from(raw_view);
            let buffer = byte_view_array.data_buffers()[byte_view.buffer_index as usize].clone();
            Some(Self {
                view: byte_view.with_buffer_index(0).as_u128(),
                buffer: Some(buffer),
            })
        }
    }
}

struct ByteViewScalarImpl<T: ByteViewType> {
    truthy: Option<ByteViewScalar>,
    falsy: Option<ByteViewScalar>,
    phantom: PhantomData<T>,
}

static EMPTY_ARC: OnceLock<Arc<[Buffer]>> = OnceLock::new();
fn empty_arc_buffers() -> Arc<[Buffer]> {
    Arc::clone(EMPTY_ARC.get_or_init(|| Arc::new([])))
}

fn buffer_to_arc_buffers(buffer: Option<&Buffer>) -> Arc<[Buffer]> {
    match buffer {
        Some(buf) => Arc::new([buf.clone()]),
        None => empty_arc_buffers(),
    }
}

impl<T: ByteViewType> ByteViewScalarImpl<T> {
    fn new(truthy: &dyn Array, falsy: &dyn Array) -> Self {
        Self {
            truthy: ByteViewScalar::from_array::<T>(truthy),
            falsy: ByteViewScalar::from_array::<T>(falsy),
            phantom: PhantomData,
        }
    }

    fn get_views_for_single_non_nullable(
        predicate: BooleanBuffer,
        scalar: &ByteViewScalar,
    ) -> (ScalarBuffer<u128>, Arc<[Buffer]>, Option<NullBuffer>) {
        let number_of_true = predicate.count_set_bits();
        let number_of_values = predicate.len();

        // Fast path for all nulls
        if number_of_true == 0 {
            // All values are null
            return (
                vec![0; number_of_values].into(),
                empty_arc_buffers(),
                Some(NullBuffer::new_null(number_of_values)),
            );
        }
        let bytes = vec![scalar.view; number_of_values];

        // If value is true and we want to handle the TRUTHY case, the null buffer will have 1 (meaning not null)
        // If value is false and we want to handle the FALSY case, the null buffer will have 0 (meaning null)
        let nulls = NullBuffer::new(predicate);
        (
            bytes.into(),
            buffer_to_arc_buffers(scalar.buffer.as_ref()),
            Some(nulls),
        )
    }

    #[expect(clippy::type_complexity)]
    fn get_views_for_non_nullable(
        predicate: BooleanBuffer,
        result_len: usize,
        truthy: &ByteViewScalar,
        falsy: &ByteViewScalar,
    ) -> Result<(ScalarBuffer<u128>, Arc<[Buffer]>, Option<NullBuffer>), ArrowError> {
        if result_len == 0 {
            return Ok((Vec::new().into(), empty_arc_buffers(), None));
        }

        let true_count = predicate.count_set_bits();
        match true_count {
            0 => {
                // all values are falsy
                Ok((
                    vec![falsy.view; result_len].into(),
                    buffer_to_arc_buffers(falsy.buffer.as_ref()),
                    None,
                ))
            }
            n if n == predicate.len() => {
                // all values are truthy
                Ok((
                    vec![truthy.view; result_len].into(),
                    buffer_to_arc_buffers(truthy.buffer.as_ref()),
                    None,
                ))
            }
            _ => {
                let (buffers, view_falsy): (Arc<[Buffer]>, u128) =
                    match (&truthy.buffer, &falsy.buffer) {
                        (None, None) => (empty_arc_buffers(), falsy.view),
                        (Some(tb), None) => (Arc::new([tb.clone()]), falsy.view),
                        (None, Some(fb)) => (Arc::new([fb.clone()]), falsy.view),
                        (Some(tb), Some(fb)) if tb.ptr_eq(fb) => {
                            (Arc::new([tb.clone()]), falsy.view)
                        }
                        (Some(tb), Some(fb)) => {
                            let remapped =
                                ByteView::from(falsy.view).with_buffer_index(1).as_u128();
                            (Arc::new([tb.clone(), fb.clone()]), remapped)
                        }
                    };

                let total_number_of_bytes = predicate
                    .len()
                    .checked_mul(std::mem::size_of::<u128>())
                    .ok_or_else(|| ArrowError::MemoryError("zip output size overflow".into()))?;
                let mut mutable = MutableBuffer::try_with_capacity(total_number_of_bytes)
                    .map_err(|e| ArrowError::MemoryError(e.to_string()))?;
                let mut filled = 0;

                SlicesIterator::from(&predicate).try_for_each(
                    |(start, end)| -> Result<(), ArrowError> {
                        if start > filled {
                            let false_repeat_count = start - filled;
                            mutable
                                .try_repeat_slice_n_times(
                                    view_falsy.to_byte_slice(),
                                    false_repeat_count,
                                )
                                .map_err(|e| ArrowError::MemoryError(e.to_string()))?;
                        }
                        let true_repeat_count = end - start;
                        mutable
                            .try_repeat_slice_n_times(
                                truthy.view.to_byte_slice(),
                                true_repeat_count,
                            )
                            .map_err(|e| ArrowError::MemoryError(e.to_string()))?;
                        filled = end;
                        Ok(())
                    },
                )?;

                if filled < predicate.len() {
                    let false_repeat_count = predicate.len() - filled;
                    mutable
                        .try_repeat_slice_n_times(view_falsy.to_byte_slice(), false_repeat_count)
                        .map_err(|e| ArrowError::MemoryError(e.to_string()))?;
                }

                let bytes = Buffer::from(mutable);
                Ok((bytes.into(), buffers, None))
            }
        }
    }
}

impl<T: ByteViewType> Debug for ByteViewScalarImpl<T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ByteViewScalarImpl")
            .field("truthy", &self.truthy.as_ref().map(|s| s.view))
            .field("falsy", &self.falsy.as_ref().map(|s| s.view))
            .finish()
    }
}

impl<T: ByteViewType> ZipImpl for ByteViewScalarImpl<T> {
    fn create_output(&self, predicate: &BooleanArray) -> Result<ArrayRef, ArrowError> {
        let result_len = predicate.len();
        // Nulls are treated as false
        let predicate = maybe_prep_null_mask_filter(predicate);

        let (views, buffers, nulls) = match (&self.truthy, &self.falsy) {
            (Some(truthy), Some(falsy)) => {
                Self::get_views_for_non_nullable(predicate, result_len, truthy, falsy)?
            }
            (Some(truthy), None) => Self::get_views_for_single_non_nullable(predicate, truthy),
            (None, Some(falsy)) => {
                let predicate = predicate.not();
                Self::get_views_for_single_non_nullable(predicate, falsy)
            }
            (None, None) => {
                // All values are null
                (
                    vec![0; result_len].into(),
                    empty_arc_buffers(),
                    Some(NullBuffer::new_null(result_len)),
                )
            }
        };

        let result = unsafe { GenericByteViewArray::<T>::new_unchecked(views, buffers, nulls) };
        Ok(Arc::new(result))
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use arrow_array::types::{Int8Type, Int32Type};
    use arrow_schema::{IntervalUnit, TimeUnit};
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    #[test]
    fn test_count_true_runs() {
        let assert_runs = |values: &[bool], expected| {
            let mask: BooleanBuffer = values.iter().copied().collect();
            assert_eq!(count_true_runs(&mask), expected, "mask: {values:?}");
        };

        assert_runs(&[], 0);
        assert_runs(&[false, false, false], 0);
        assert_runs(&[true, true, true], 1);
        assert_runs(&[true, false, true, true, false, true], 3);

        // Exercise runs crossing 64-bit chunk boundaries and trailing padding.
        let mut values = vec![false; 130];
        values[0] = true;
        values[63..66].fill(true);
        values[128..].fill(true);
        assert_runs(&values, 3);

        // Exercise a non-zero bit offset, as masks may be sliced.
        let mut offset_values = vec![false; 135];
        offset_values[3..133].copy_from_slice(&values);
        let offset_mask: BooleanBuffer = offset_values.into_iter().collect();
        assert_eq!(count_true_runs(&offset_mask.slice(3, 130)), 3);
    }

    #[test]
    fn test_zip_dictionaries_whose_combined_values_overflow_the_key_type() {
        // Concatenating two dictionaries of 100 values overflows Int8 keys, but
        // the values are the same in both, so the merged dictionary fits
        let values: Vec<String> = (0..100).map(|i| format!("v{i}")).collect();
        let dictionary = |keys: Vec<i8>| -> ArrayRef {
            Arc::new(
                DictionaryArray::<Int8Type>::try_new(
                    Int8Array::from(keys),
                    Arc::new(StringArray::from(values.clone())),
                )
                .unwrap(),
            )
        };
        let mask = BooleanArray::from(vec![Some(true), Some(false), None, Some(true)]);
        let truthy = dictionary(vec![0, 1, 2, 3]);
        let falsy = dictionary(vec![10, 20, 30, 40]);
        let truthy_scalar = Scalar::new(dictionary(vec![7]));
        let falsy_scalar = Scalar::new(dictionary(vec![5]));

        let cases: [(&dyn Datum, &dyn Datum, [&str; 4]); 4] = [
            (&truthy, &falsy, ["v0", "v20", "v30", "v3"]),
            (&truthy, &falsy_scalar, ["v0", "v5", "v5", "v3"]),
            (&truthy_scalar, &falsy, ["v7", "v20", "v30", "v7"]),
            (&truthy_scalar, &falsy_scalar, ["v7", "v5", "v5", "v7"]),
        ];
        for (truthy_datum, falsy_datum, expected) in cases {
            let actual = zip(&mask, truthy_datum, falsy_datum).unwrap();
            assert_eq!(actual.data_type(), truthy.data_type());
            let actual: Vec<_> = actual
                .as_dictionary::<Int8Type>()
                .downcast_dict::<StringArray>()
                .unwrap()
                .into_iter()
                .collect();
            assert_eq!(actual, expected.map(Some));
        }
    }

    #[test]
    fn test_should_use_interleave() {
        let short: BooleanBuffer = (0..64).map(|i| i % 2 == 0).collect();
        assert!(!should_use_interleave(&short));

        let fragmented: BooleanBuffer = (0..8192).map(|i| i % 2 == 0).collect();
        assert!(should_use_interleave(&fragmented));

        let long_runs: BooleanBuffer = (0..8192).map(|i| i < 4096).collect();
        assert!(!should_use_interleave(&long_runs));

        let sparse: BooleanBuffer = (0..8192).map(|i| i % 10 == 0).collect();
        assert!(!should_use_interleave(&sparse));

        let dense: BooleanBuffer = (0..8192).map(|i| i % 10 != 0).collect();
        assert!(!should_use_interleave(&dense));

        let fragmented_head: BooleanBuffer = (0..8192).map(|i| i < 256 && i % 2 == 0).collect();
        assert!(!should_use_interleave(&fragmented_head));

        let fragmented_edges: BooleanBuffer = (0..8192)
            .map(|i| !(256..7936).contains(&i) && i % 2 == 0)
            .collect();
        assert!(!should_use_interleave(&fragmented_edges));

        // Exercise arbitrary bit offsets as masks may be sliced
        let offset: BooleanBuffer = (0..8195).map(|i| i >= 3 && i % 2 == 1).collect();
        assert!(should_use_interleave(&offset.slice(3, 8192)));
    }

    #[test]
    fn test_interleave_arrays() {
        let mask = BooleanArray::from(vec![Some(true), None, Some(true), Some(false)]);
        let mask = maybe_prep_null_mask_filter(&mask);
        let truthy = Int32Array::from(vec![Some(1), None, Some(3), Some(4)]).to_data();
        let falsy = Int32Array::from(vec![Some(10), Some(20), None, Some(40)]).to_data();
        let expected = Int32Array::from(vec![Some(1), Some(20), Some(3), Some(40)]);

        let actual = interleave_arrays(&mask, &truthy, false, &falsy, false).unwrap();
        assert_eq!(actual.as_primitive::<Int32Type>(), &expected);
    }

    #[test]
    fn test_zip_fragmented_array_mask() {
        let mask: BooleanArray = (0..8192)
            .map(|i| match i % 3 {
                0 => Some(true),
                1 => Some(false),
                _ => None,
            })
            .collect();
        let truthy: Int32Array = (0..8192).map(|i| (i % 7 != 0).then_some(i)).collect();
        let falsy: Int32Array = (0..8192).map(|i| (i % 11 != 0).then_some(-i)).collect();
        let expected: Int32Array = (0..8192)
            .map(|i| {
                let array = if i % 3 == 0 { &truthy } else { &falsy };
                array.is_valid(i).then(|| array.value(i))
            })
            .collect();

        let actual = zip(&mask, &truthy, &falsy).unwrap();
        assert_eq!(actual.as_primitive::<Int32Type>(), &expected);
    }

    #[test]
    fn test_zip_kernel_one() {
        let a = Int32Array::from(vec![Some(5), None, Some(7), None, Some(1)]);
        let b = Int32Array::from(vec![None, Some(3), Some(6), Some(7), Some(3)]);
        let mask = BooleanArray::from(vec![true, true, false, false, true]);
        let out = zip(&mask, &a, &b).unwrap();
        let actual = out.as_any().downcast_ref::<Int32Array>().unwrap();
        let expected = Int32Array::from(vec![Some(5), None, Some(6), Some(7), Some(1)]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_two() {
        let a = Int32Array::from(vec![Some(5), None, Some(7), None, Some(1)]);
        let b = Int32Array::from(vec![None, Some(3), Some(6), Some(7), Some(3)]);
        let mask = BooleanArray::from(vec![false, false, true, true, false]);
        let out = zip(&mask, &a, &b).unwrap();
        let actual = out.as_any().downcast_ref::<Int32Array>().unwrap();
        let expected = Int32Array::from(vec![None, Some(3), Some(7), None, Some(3)]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_scalar_falsy_1() {
        let a = Int32Array::from(vec![Some(5), None, Some(7), None, Some(1)]);

        let fallback = Scalar::new(Int32Array::from_value(42, 1));

        let mask = BooleanArray::from(vec![true, true, false, false, true]);
        let out = zip(&mask, &a, &fallback).unwrap();
        let actual = out.as_any().downcast_ref::<Int32Array>().unwrap();
        let expected = Int32Array::from(vec![Some(5), None, Some(42), Some(42), Some(1)]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_scalar_falsy_2() {
        let a = Int32Array::from(vec![Some(5), None, Some(7), None, Some(1)]);

        let fallback = Scalar::new(Int32Array::from_value(42, 1));

        let mask = BooleanArray::from(vec![false, false, true, true, false]);
        let out = zip(&mask, &a, &fallback).unwrap();
        let actual = out.as_any().downcast_ref::<Int32Array>().unwrap();
        let expected = Int32Array::from(vec![Some(42), Some(42), Some(7), None, Some(42)]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_scalar_truthy_1() {
        let a = Int32Array::from(vec![Some(5), None, Some(7), None, Some(1)]);

        let fallback = Scalar::new(Int32Array::from_value(42, 1));

        let mask = BooleanArray::from(vec![true, true, false, false, true]);
        let out = zip(&mask, &fallback, &a).unwrap();
        let actual = out.as_any().downcast_ref::<Int32Array>().unwrap();
        let expected = Int32Array::from(vec![Some(42), Some(42), Some(7), None, Some(42)]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_scalar_truthy_2() {
        let a = Int32Array::from(vec![Some(5), None, Some(7), None, Some(1)]);

        let fallback = Scalar::new(Int32Array::from_value(42, 1));

        let mask = BooleanArray::from(vec![false, false, true, true, false]);
        let out = zip(&mask, &fallback, &a).unwrap();
        let actual = out.as_any().downcast_ref::<Int32Array>().unwrap();
        let expected = Int32Array::from(vec![Some(5), None, Some(42), Some(42), Some(1)]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_scalar_both_mask_ends_with_true() {
        let scalar_truthy = Scalar::new(Int32Array::from_value(42, 1));
        let scalar_falsy = Scalar::new(Int32Array::from_value(123, 1));

        let mask = BooleanArray::from(vec![true, true, false, false, true]);
        let out = zip(&mask, &scalar_truthy, &scalar_falsy).unwrap();
        let actual = out.as_any().downcast_ref::<Int32Array>().unwrap();
        let expected = Int32Array::from(vec![Some(42), Some(42), Some(123), Some(123), Some(42)]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_scalar_both_mask_ends_with_false() {
        let scalar_truthy = Scalar::new(Int32Array::from_value(42, 1));
        let scalar_falsy = Scalar::new(Int32Array::from_value(123, 1));

        let mask = BooleanArray::from(vec![true, true, false, true, false, false]);
        let out = zip(&mask, &scalar_truthy, &scalar_falsy).unwrap();
        let actual = out.as_any().downcast_ref::<Int32Array>().unwrap();
        let expected = Int32Array::from(vec![
            Some(42),
            Some(42),
            Some(123),
            Some(42),
            Some(123),
            Some(123),
        ]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_primitive_scalar_none_1() {
        let scalar_truthy = Scalar::new(Int32Array::from_value(42, 1));
        let scalar_falsy = Scalar::new(Int32Array::new_null(1));

        let mask = BooleanArray::from(vec![true, true, false, false, true]);
        let out = zip(&mask, &scalar_truthy, &scalar_falsy).unwrap();
        let actual = out.as_any().downcast_ref::<Int32Array>().unwrap();
        let expected = Int32Array::from(vec![Some(42), Some(42), None, None, Some(42)]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_primitive_scalar_none_2() {
        let scalar_truthy = Scalar::new(Int32Array::from_value(42, 1));
        let scalar_falsy = Scalar::new(Int32Array::new_null(1));

        let mask = BooleanArray::from(vec![false, false, true, true, false]);
        let out = zip(&mask, &scalar_truthy, &scalar_falsy).unwrap();
        let actual = out.as_any().downcast_ref::<Int32Array>().unwrap();
        let expected = Int32Array::from(vec![None, None, Some(42), Some(42), None]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_primitive_scalar_both_null() {
        let scalar_truthy = Scalar::new(Int32Array::new_null(1));
        let scalar_falsy = Scalar::new(Int32Array::new_null(1));

        let mask = BooleanArray::from(vec![false, false, true, true, false]);
        let out = zip(&mask, &scalar_truthy, &scalar_falsy).unwrap();
        let actual = out.as_any().downcast_ref::<Int32Array>().unwrap();
        let expected = Int32Array::from(vec![None, None, None, None, None]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_primitive_array_with_nulls_is_mask_should_be_treated_as_false() {
        let truthy = Int32Array::from_iter_values(vec![1, 2, 3, 4, 5, 6]);
        let falsy = Int32Array::from_iter_values(vec![7, 8, 9, 10, 11, 12]);

        let mask = {
            let booleans = BooleanBuffer::from(vec![true, true, false, true, false, false]);
            let nulls = NullBuffer::from(vec![
                true, true, true,
                false, // null treated as false even though in the original mask it was true
                true, true,
            ]);
            BooleanArray::new(booleans, Some(nulls))
        };
        let out = zip(&mask, &truthy, &falsy).unwrap();
        let actual = out.as_any().downcast_ref::<Int32Array>().unwrap();
        let expected = Int32Array::from(vec![
            Some(1),
            Some(2),
            Some(9),
            Some(10), // true in mask but null
            Some(11),
            Some(12),
        ]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_primitive_scalar_with_boolean_array_mask_with_nulls_should_be_treated_as_false()
     {
        let scalar_truthy = Scalar::new(Int32Array::from_value(42, 1));
        let scalar_falsy = Scalar::new(Int32Array::from_value(123, 1));

        let mask = {
            let booleans = BooleanBuffer::from(vec![true, true, false, true, false, false]);
            let nulls = NullBuffer::from(vec![
                true, true, true,
                false, // null treated as false even though in the original mask it was true
                true, true,
            ]);
            BooleanArray::new(booleans, Some(nulls))
        };
        let out = zip(&mask, &scalar_truthy, &scalar_falsy).unwrap();
        let actual = out.as_any().downcast_ref::<Int32Array>().unwrap();
        let expected = Int32Array::from(vec![
            Some(42),
            Some(42),
            Some(123),
            Some(123), // true in mask but null
            Some(123),
            Some(123),
        ]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_string_array_with_nulls_is_mask_should_be_treated_as_false() {
        let truthy = StringArray::from_iter_values(vec!["1", "2", "3", "4", "5", "6"]);
        let falsy = StringArray::from_iter_values(vec!["7", "8", "9", "10", "11", "12"]);

        let mask = {
            let booleans = BooleanBuffer::from(vec![true, true, false, true, false, false]);
            let nulls = NullBuffer::from(vec![
                true, true, true,
                false, // null treated as false even though in the original mask it was true
                true, true,
            ]);
            BooleanArray::new(booleans, Some(nulls))
        };
        let out = zip(&mask, &truthy, &falsy).unwrap();
        let actual = out.as_string::<i32>();
        let expected = StringArray::from_iter_values(vec![
            "1", "2", "9", "10", // true in mask but null
            "11", "12",
        ]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_large_string_scalar_with_boolean_array_mask_with_nulls_should_be_treated_as_false()
     {
        let scalar_truthy = Scalar::new(LargeStringArray::from_iter_values(["test"]));
        let scalar_falsy = Scalar::new(LargeStringArray::from_iter_values(["something else"]));

        let mask = {
            let booleans = BooleanBuffer::from(vec![true, true, false, true, false, false]);
            let nulls = NullBuffer::from(vec![
                true, true, true,
                false, // null treated as false even though in the original mask it was true
                true, true,
            ]);
            BooleanArray::new(booleans, Some(nulls))
        };
        let out = zip(&mask, &scalar_truthy, &scalar_falsy).unwrap();
        let actual = out.as_any().downcast_ref::<LargeStringArray>().unwrap();
        let expected = LargeStringArray::from_iter(vec![
            Some("test"),
            Some("test"),
            Some("something else"),
            Some("something else"), // true in mask but null
            Some("something else"),
            Some("something else"),
        ]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_bytes_scalar_none_1() {
        let scalar_truthy = Scalar::new(StringArray::from_iter_values(["hello"]));
        let scalar_falsy = Scalar::new(StringArray::new_null(1));

        let mask = BooleanArray::from(vec![true, true, false, false, true]);
        let out = zip(&mask, &scalar_truthy, &scalar_falsy).unwrap();
        let actual = out.as_any().downcast_ref::<StringArray>().unwrap();
        let expected = StringArray::from_iter(vec![
            Some("hello"),
            Some("hello"),
            None,
            None,
            Some("hello"),
        ]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_bytes_scalar_none_2() {
        let scalar_truthy = Scalar::new(StringArray::new_null(1));
        let scalar_falsy = Scalar::new(StringArray::from_iter_values(["hello"]));

        let mask = BooleanArray::from(vec![true, true, false, false, true]);
        let out = zip(&mask, &scalar_truthy, &scalar_falsy).unwrap();
        let actual = out.as_any().downcast_ref::<StringArray>().unwrap();
        let expected = StringArray::from_iter(vec![None, None, Some("hello"), Some("hello"), None]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_bytes_scalar_both() {
        let scalar_truthy = Scalar::new(StringArray::from_iter_values(["test"]));
        let scalar_falsy = Scalar::new(StringArray::from_iter_values(["something else"]));

        // mask ends with false
        let mask = BooleanArray::from(vec![true, true, false, true, false, false]);
        let out = zip(&mask, &scalar_truthy, &scalar_falsy).unwrap();
        let actual = out.as_any().downcast_ref::<StringArray>().unwrap();
        let expected = StringArray::from_iter(vec![
            Some("test"),
            Some("test"),
            Some("something else"),
            Some("test"),
            Some("something else"),
            Some("something else"),
        ]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_scalar_bytes_offset_overflow() {
        // Repeating a 64 KiB scalar 32,768 times exceeds i32::MAX.
        // The size must be rejected before allocating the output buffer.
        let value = vec![0_u8; 65_536];
        let large = Scalar::new(BinaryArray::from_iter_values([value.as_slice()]));
        let empty = Scalar::new(BinaryArray::from_iter_values([b"".as_slice()]));
        let mask = BooleanArray::from_iter((0..65_536).map(|i| Some(i % 2 == 0)));

        for (truthy, falsy) in [(&large, &empty), (&empty, &large)] {
            assert!(matches!(
                zip(&mask, truthy, falsy),
                Err(ArrowError::OffsetOverflowError(2_147_483_648))
            ));
        }
    }

    #[test]
    fn test_zip_scalar_bytes_only_taking_one_side() {
        let mask_len = 5;
        let all_true_mask = BooleanArray::from(vec![true; mask_len]);
        let all_false_mask = BooleanArray::from(vec![false; mask_len]);

        let null_scalar = Scalar::new(StringArray::new_null(1));
        let non_null_scalar_1 = Scalar::new(StringArray::from_iter_values(["test"]));
        let non_null_scalar_2 = Scalar::new(StringArray::from_iter_values(["something else"]));

        {
            // 1. Test where left is null and right is non-null
            //    and mask is all true
            let out = zip(&all_true_mask, &null_scalar, &non_null_scalar_1).unwrap();
            let actual = out.as_string::<i32>();
            let expected = StringArray::from_iter(std::iter::repeat_n(None::<&str>, mask_len));
            assert_eq!(actual, &expected);
        }

        {
            // 2. Test where left is null and right is non-null
            //    and mask is all false
            let out = zip(&all_false_mask, &null_scalar, &non_null_scalar_1).unwrap();
            let actual = out.as_string::<i32>();
            let expected = StringArray::from_iter(std::iter::repeat_n(Some("test"), mask_len));
            assert_eq!(actual, &expected);
        }

        {
            // 3. Test where left is non-null and right is null
            //    and mask is all true
            let out = zip(&all_true_mask, &non_null_scalar_1, &null_scalar).unwrap();
            let actual = out.as_string::<i32>();
            let expected = StringArray::from_iter(std::iter::repeat_n(Some("test"), mask_len));
            assert_eq!(actual, &expected);
        }

        {
            // 4. Test where left is non-null and right is null
            //    and mask is all false
            let out = zip(&all_false_mask, &non_null_scalar_1, &null_scalar).unwrap();
            let actual = out.as_string::<i32>();
            let expected = StringArray::from_iter(std::iter::repeat_n(None::<&str>, mask_len));
            assert_eq!(actual, &expected);
        }

        {
            // 5. Test where both left and right are not null
            //    and mask is all true
            let out = zip(&all_true_mask, &non_null_scalar_1, &non_null_scalar_2).unwrap();
            let actual = out.as_string::<i32>();
            let expected = StringArray::from_iter(std::iter::repeat_n(Some("test"), mask_len));
            assert_eq!(actual, &expected);
        }

        {
            // 6. Test where both left and right are not null
            //    and mask is all false
            let out = zip(&all_false_mask, &non_null_scalar_1, &non_null_scalar_2).unwrap();
            let actual = out.as_string::<i32>();
            let expected =
                StringArray::from_iter(std::iter::repeat_n(Some("something else"), mask_len));
            assert_eq!(actual, &expected);
        }

        {
            // 7. Test where both left and right are null
            //    and mask is random
            let mask = BooleanArray::from(vec![true, false, true, false, true]);
            let out = zip(&mask, &null_scalar, &null_scalar).unwrap();
            let actual = out.as_string::<i32>();
            let expected = StringArray::from_iter(std::iter::repeat_n(None::<&str>, mask_len));
            assert_eq!(actual, &expected);
        }
    }

    #[test]
    fn test_scalar_zipper() {
        let scalar_truthy = Scalar::new(Int32Array::from_value(42, 1));
        let scalar_falsy = Scalar::new(Int32Array::from_value(123, 1));

        let mask = BooleanArray::from(vec![false, false, true, true, false]);

        let scalar_zipper = ScalarZipper::try_new(&scalar_truthy, &scalar_falsy).unwrap();
        let out = scalar_zipper.zip(&mask).unwrap();
        let actual = out.as_primitive::<Int32Type>();
        let expected = Int32Array::from(vec![Some(123), Some(123), Some(42), Some(42), Some(123)]);
        assert_eq!(actual, &expected);

        // test with different mask length as well
        let mask = BooleanArray::from(vec![true, false, true]);
        let out = scalar_zipper.zip(&mask).unwrap();
        let actual = out.as_primitive::<Int32Type>();
        let expected = Int32Array::from(vec![Some(42), Some(123), Some(42)]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_scalar_strings() {
        let scalar_truthy = Scalar::new(StringArray::from(vec!["hello"]));
        let scalar_falsy = Scalar::new(StringArray::from(vec!["world"]));

        let mask = BooleanArray::from(vec![true, false, true, false, true]);
        let out = zip(&mask, &scalar_truthy, &scalar_falsy).unwrap();
        let actual = out.as_string::<i32>();
        let expected = StringArray::from(vec![
            Some("hello"),
            Some("world"),
            Some("hello"),
            Some("world"),
            Some("hello"),
        ]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_scalar_binary() {
        let truthy_bytes: &[u8] = b"\xFF\xFE\xFD";
        let falsy_bytes: &[u8] = b"world";
        let scalar_truthy = Scalar::new(BinaryArray::from_iter_values(
            // Non valid UTF8 bytes
            vec![truthy_bytes],
        ));
        let scalar_falsy = Scalar::new(BinaryArray::from_iter_values(vec![falsy_bytes]));

        let mask = BooleanArray::from(vec![true, false, true, false, true]);
        let out = zip(&mask, &scalar_truthy, &scalar_falsy).unwrap();
        let actual = out.as_binary::<i32>();
        let expected = BinaryArray::from(vec![
            Some(truthy_bytes),
            Some(falsy_bytes),
            Some(truthy_bytes),
            Some(falsy_bytes),
            Some(truthy_bytes),
        ]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_scalar_large_binary() {
        let truthy_bytes: &[u8] = b"hey";
        let falsy_bytes: &[u8] = b"world";
        let scalar_truthy = Scalar::new(LargeBinaryArray::from_iter_values(vec![truthy_bytes]));
        let scalar_falsy = Scalar::new(LargeBinaryArray::from_iter_values(vec![falsy_bytes]));

        let mask = BooleanArray::from(vec![true, false, true, false, true]);
        let out = zip(&mask, &scalar_truthy, &scalar_falsy).unwrap();
        let actual = out.as_binary::<i64>();
        let expected = LargeBinaryArray::from(vec![
            Some(truthy_bytes),
            Some(falsy_bytes),
            Some(truthy_bytes),
            Some(falsy_bytes),
            Some(truthy_bytes),
        ]);
        assert_eq!(actual, &expected);
    }

    // Test to ensure that the precision and scale are kept when zipping Decimal128 data
    #[test]
    fn test_zip_decimal_with_custom_precision_and_scale() {
        let arr = Decimal128Array::from_iter_values([12345, 456, 7890, -123223423432432])
            .with_precision_and_scale(20, 2)
            .unwrap();

        let arr: ArrayRef = Arc::new(arr);

        let scalar_1 = Scalar::new(arr.slice(0, 1));
        let scalar_2 = Scalar::new(arr.slice(1, 1));
        let null_scalar = Scalar::new(new_null_array(arr.data_type(), 1));
        let array_1: ArrayRef = arr.slice(0, 2);
        let array_2: ArrayRef = arr.slice(2, 2);

        test_zip_output_data_types_for_input(scalar_1, scalar_2, null_scalar, array_1, array_2);
    }

    // Test to ensure that the timezone is kept when zipping TimestampArray data
    #[test]
    fn test_zip_timestamp_with_timezone() {
        let arr = TimestampSecondArray::from(vec![0, 1000, 2000, 4000])
            .with_timezone("+01:00".to_string());

        let arr: ArrayRef = Arc::new(arr);

        let scalar_1 = Scalar::new(arr.slice(0, 1));
        let scalar_2 = Scalar::new(arr.slice(1, 1));
        let null_scalar = Scalar::new(new_null_array(arr.data_type(), 1));
        let array_1: ArrayRef = arr.slice(0, 2);
        let array_2: ArrayRef = arr.slice(2, 2);

        test_zip_output_data_types_for_input(scalar_1, scalar_2, null_scalar, array_1, array_2);
    }

    fn test_zip_output_data_types_for_input(
        scalar_1: Scalar<ArrayRef>,
        scalar_2: Scalar<ArrayRef>,
        null_scalar: Scalar<ArrayRef>,
        array_1: ArrayRef,
        array_2: ArrayRef,
    ) {
        // non null Scalar vs non null Scalar
        test_zip_output_data_type(&scalar_1, &scalar_2, 10);

        // null Scalar vs non-null Scalar (and vice versa)
        test_zip_output_data_type(&null_scalar, &scalar_1, 10);
        test_zip_output_data_type(&scalar_1, &null_scalar, 10);

        // non-null Scalar and array (and vice versa)
        test_zip_output_data_type(&array_1.as_ref(), &scalar_1, array_1.len());
        test_zip_output_data_type(&scalar_1, &array_1.as_ref(), array_1.len());

        // Array and null scalar (and vice versa)
        test_zip_output_data_type(&array_1.as_ref(), &null_scalar, array_1.len());

        test_zip_output_data_type(&null_scalar, &array_1.as_ref(), array_1.len());

        // Both arrays
        test_zip_output_data_type(&array_1.as_ref(), &array_2.as_ref(), array_1.len());
    }

    fn test_zip_output_data_type(truthy: &dyn Datum, falsy: &dyn Datum, mask_length: usize) {
        let expected_data_type = truthy.get().0.data_type().clone();
        assert_eq!(&expected_data_type, falsy.get().0.data_type());

        // Try different masks to test different paths
        let mask_all_true = BooleanArray::from(vec![true; mask_length]);
        let mask_all_false = BooleanArray::from(vec![false; mask_length]);
        let mask_some_true_and_false =
            BooleanArray::from((0..mask_length).map(|i| i % 2 == 0).collect::<Vec<bool>>());

        for mask in [&mask_all_true, &mask_all_false, &mask_some_true_and_false] {
            let out = zip(mask, truthy, falsy).unwrap();
            assert_eq!(out.data_type(), &expected_data_type);
        }
    }

    #[test]
    fn zip_scalar_fallback_impl() {
        let truthy_list_item_scalar = Some(vec![Some(1), None, Some(3)]);
        let truthy_list_array_scalar =
            Scalar::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
                truthy_list_item_scalar.clone(),
            ]));
        let falsy_list_item_scalar = Some(vec![None, Some(2), Some(4)]);
        let falsy_list_array_scalar =
            Scalar::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
                falsy_list_item_scalar.clone(),
            ]));
        let mask = BooleanArray::from(vec![true, false, true, false, false, true, false]);
        let out = zip(&mask, &truthy_list_array_scalar, &falsy_list_array_scalar).unwrap();
        let actual = out.as_list::<i32>();

        let expected = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            truthy_list_item_scalar.clone(),
            falsy_list_item_scalar.clone(),
            truthy_list_item_scalar.clone(),
            falsy_list_item_scalar.clone(),
            falsy_list_item_scalar.clone(),
            truthy_list_item_scalar.clone(),
            falsy_list_item_scalar.clone(),
        ]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_scalar_strings_array_view() {
        let scalar_truthy = Scalar::new(StringViewArray::from(vec!["hello"]));
        let scalar_falsy = Scalar::new(StringViewArray::from(vec!["world"]));

        let mask = BooleanArray::from(vec![true, false, true, false]);
        let out = zip(&mask, &scalar_truthy, &scalar_falsy).unwrap();
        let actual = out.as_string_view();
        let expected = StringViewArray::from(vec![
            Some("hello"),
            Some("world"),
            Some("hello"),
            Some("world"),
        ]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_scalar_binary_array_view() {
        let scalar_truthy = Scalar::new(BinaryViewArray::from_iter_values(vec![b"hello"]));
        let scalar_falsy = Scalar::new(BinaryViewArray::from_iter_values(vec![b"world"]));

        let mask = BooleanArray::from(vec![true, false]);
        let out = zip(&mask, &scalar_truthy, &scalar_falsy).unwrap();
        let actual = out.as_byte_view();
        let expected = BinaryViewArray::from_iter_values(vec![b"hello", b"world"]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_scalar_strings_array_view_with_nulls() {
        let scalar_truthy = Scalar::new(StringViewArray::from_iter_values(["hello"]));
        let scalar_falsy = Scalar::new(StringViewArray::new_null(1));

        let mask = BooleanArray::from(vec![true, true, false, false, true]);
        let out = zip(&mask, &scalar_truthy, &scalar_falsy).unwrap();
        let actual = out.as_any().downcast_ref::<StringViewArray>().unwrap();
        let expected = StringViewArray::from_iter(vec![
            Some("hello"),
            Some("hello"),
            None,
            None,
            Some("hello"),
        ]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_scalar_strings_array_view_all_true_null() {
        let scalar_truthy = Scalar::new(StringViewArray::new_null(1));
        let scalar_falsy = Scalar::new(StringViewArray::new_null(1));
        let mask = BooleanArray::from(vec![true, true]);
        let out = zip(&mask, &scalar_truthy, &scalar_falsy).unwrap();
        let actual = out.as_any().downcast_ref::<StringViewArray>().unwrap();
        let expected = StringViewArray::from_iter(vec![None::<String>, None]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_scalar_strings_array_view_all_false_null() {
        let scalar_truthy = Scalar::new(StringViewArray::new_null(1));
        let scalar_falsy = Scalar::new(StringViewArray::new_null(1));
        let mask = BooleanArray::from(vec![false, false]);
        let out = zip(&mask, &scalar_truthy, &scalar_falsy).unwrap();
        let actual = out.as_any().downcast_ref::<StringViewArray>().unwrap();
        let expected = StringViewArray::from_iter(vec![None::<String>, None]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_scalar_string_array_view_all_true() {
        let scalar_truthy = Scalar::new(StringViewArray::from(vec!["hello"]));
        let scalar_falsy = Scalar::new(StringViewArray::from(vec!["world"]));

        let mask = BooleanArray::from(vec![true, true]);
        let out = zip(&mask, &scalar_truthy, &scalar_falsy).unwrap();
        let actual = out.as_string_view();
        let expected = StringViewArray::from(vec![Some("hello"), Some("hello")]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_scalar_string_array_view_all_false() {
        let scalar_truthy = Scalar::new(StringViewArray::from(vec!["hello"]));
        let scalar_falsy = Scalar::new(StringViewArray::from(vec!["world"]));

        let mask = BooleanArray::from(vec![false, false]);
        let out = zip(&mask, &scalar_truthy, &scalar_falsy).unwrap();
        let actual = out.as_string_view();
        let expected = StringViewArray::from(vec![Some("world"), Some("world")]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_scalar_strings_large_strings() {
        let scalar_truthy = Scalar::new(StringViewArray::from(vec!["longer than 12 bytes"]));
        let scalar_falsy = Scalar::new(StringViewArray::from(vec!["another longer than 12 bytes"]));

        let mask = BooleanArray::from(vec![true, false]);
        let out = zip(&mask, &scalar_truthy, &scalar_falsy).unwrap();
        let actual = out.as_string_view();
        let expected = StringViewArray::from(vec![
            Some("longer than 12 bytes"),
            Some("another longer than 12 bytes"),
        ]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_scalar_strings_array_view_large_short_strings() {
        let scalar_truthy = Scalar::new(StringViewArray::from(vec!["hello"]));
        let scalar_falsy = Scalar::new(StringViewArray::from(vec!["longer than 12 bytes"]));

        let mask = BooleanArray::from(vec![true, false, true, false]);
        let out = zip(&mask, &scalar_truthy, &scalar_falsy).unwrap();
        let actual = out.as_string_view();
        let expected = StringViewArray::from(vec![
            Some("hello"),
            Some("longer than 12 bytes"),
            Some("hello"),
            Some("longer than 12 bytes"),
        ]);
        assert_eq!(actual, &expected);
    }
    #[test]
    fn test_zip_kernel_scalar_strings_array_view_large_all_true() {
        let scalar_truthy = Scalar::new(StringViewArray::from(vec!["longer than 12 bytes"]));
        let scalar_falsy = Scalar::new(StringViewArray::from(vec!["another longer than 12 bytes"]));

        let mask = BooleanArray::from(vec![true, true]);
        let out = zip(&mask, &scalar_truthy, &scalar_falsy).unwrap();
        let actual = out.as_string_view();
        let expected = StringViewArray::from(vec![
            Some("longer than 12 bytes"),
            Some("longer than 12 bytes"),
        ]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_scalar_strings_array_view_large_all_false() {
        let scalar_truthy = Scalar::new(StringViewArray::from(vec!["longer than 12 bytes"]));
        let scalar_falsy = Scalar::new(StringViewArray::from(vec!["another longer than 12 bytes"]));

        let mask = BooleanArray::from(vec![false, false]);
        let out = zip(&mask, &scalar_truthy, &scalar_falsy).unwrap();
        let actual = out.as_string_view();
        let expected = StringViewArray::from(vec![
            Some("another longer than 12 bytes"),
            Some("another longer than 12 bytes"),
        ]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_scalar_strings_array_view_sliced_inline() {
        // Both scalars are inlined, but each slice keeps its array's data buffer
        let truthy =
            StringViewArray::from(vec!["x", "a string longer than twelve bytes"]).slice(0, 1);
        let falsy =
            StringViewArray::from(vec!["hello", "another string longer than twelve"]).slice(0, 1);

        let mask = BooleanArray::from(vec![true, false, true, false]);
        let out = zip(&mask, &Scalar::new(&truthy), &Scalar::new(&falsy)).unwrap();
        out.to_data().validate_full().unwrap();
        let actual = out.as_string_view();
        assert!(actual.data_buffers().is_empty());
        let expected = StringViewArray::from(vec!["x", "hello", "x", "hello"]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_scalar_strings_array_view_sliced_long_falsy() {
        // A 13 byte falsy value is not inlined, so it must be remapped after the truthy buffers
        let truthy =
            StringViewArray::from(vec!["a string longer than twelve bytes", "x"]).slice(0, 1);
        let falsy = StringViewArray::from(vec!["y", "thirteen byte"]).slice(1, 1);

        let mask = BooleanArray::from(vec![true, false]);
        let out = zip(&mask, &Scalar::new(&truthy), &Scalar::new(&falsy)).unwrap();
        out.to_data().validate_full().unwrap();
        let actual = out.as_string_view();
        let expected =
            StringViewArray::from(vec!["a string longer than twelve bytes", "thirteen byte"]);
        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_zip_kernel_scalar_binary_array_view_sliced_inline_max_len() {
        // A 12 byte inlined value whose bytes 8 to 11 are 0xFF must not be read as a buffer index
        let truthy = BinaryViewArray::from_iter_values([
            b"x".as_slice(),
            b"another value longer than twelve",
        ])
        .slice(0, 1);
        let falsy = BinaryViewArray::from_iter_values([
            [0xFFu8; 12].as_slice(),
            b"a value longer than twelve bytes",
        ])
        .slice(0, 1);

        let mask = BooleanArray::from(vec![true, false]);
        let out = zip(&mask, &Scalar::new(&truthy), &Scalar::new(&falsy)).unwrap();
        out.to_data().validate_full().unwrap();
        let actual = out.as_binary_view();
        assert!(actual.data_buffers().is_empty());
        let expected = BinaryViewArray::from_iter_values([b"x".as_slice(), &[0xFFu8; 12]]);
        assert_eq!(actual, &expected);
    }

    fn make_long_view(buffer_index: u32, offset: usize, bytes: &[u8]) -> u128 {
        ByteView::new(bytes.len() as u32, &bytes[..4])
            .with_buffer_index(buffer_index)
            .with_offset(offset as u32)
            .as_u128()
    }

    fn make_inline_view(bytes: &[u8]) -> u128 {
        assert!(bytes.len() <= MAX_INLINE_VIEW_LEN as usize);
        let mut raw = [0u8; 16];
        raw[..4].copy_from_slice(&(bytes.len() as u32).to_le_bytes());
        raw[4..4 + bytes.len()].copy_from_slice(bytes);
        u128::from_le_bytes(raw)
    }

    #[test]
    fn test_zip_scalar_byte_view_only_retains_referenced_buffers() {
        let padding = b"padding_";
        let truthy_str = "truthy_long_string_value";
        let falsy_str = "falsy_long_string_value";
        let inline_truthy = "tiny";
        let inline_falsy = "small_12byte";

        let truthy_buf = Buffer::from([padding.as_slice(), truthy_str.as_bytes()].concat());
        let falsy_buf = Buffer::from([padding.as_slice(), falsy_str.as_bytes()].concat());
        let unused_buf_0 = Buffer::from_slice_ref(b"unused_buffer_0_data_longer_than_12");
        let unused_buf_1 = Buffer::from_slice_ref(b"unused_buffer_1_data_longer_than_12");

        // Truthy source has 3 buffers; row 0 is inline and row 1 references buffer index 1 at a non-zero offset.
        let truthy_source = StringViewArray::try_new(
            vec![
                make_inline_view(inline_truthy.as_bytes()),
                make_long_view(1, padding.len(), truthy_str.as_bytes()),
            ]
            .into(),
            vec![
                unused_buf_0.clone(),
                truthy_buf.clone(),
                unused_buf_1.clone(),
            ],
            None,
        )
        .unwrap();
        let long_truthy = Scalar::new(truthy_source.slice(1, 1));
        let short_truthy = Scalar::new(truthy_source.slice(0, 1));

        // Falsy source has 3 buffers; row 0 is inline and row 1 references buffer index 2 at a non-zero offset.
        let falsy_source = StringViewArray::try_new(
            vec![
                make_inline_view(inline_falsy.as_bytes()),
                make_long_view(2, padding.len(), falsy_str.as_bytes()),
            ]
            .into(),
            vec![unused_buf_0.clone(), unused_buf_1, falsy_buf.clone()],
            None,
        )
        .unwrap();
        let long_falsy = Scalar::new(falsy_source.slice(1, 1));
        let short_falsy = Scalar::new(falsy_source.slice(0, 1));

        let mixed_mask = BooleanArray::from(vec![Some(true), None, Some(false), Some(true)]);
        let all_true_mask = BooleanArray::from(vec![true, true]);
        let all_false_mask = BooleanArray::from(vec![Some(false), None]);
        let empty_mask = BooleanArray::from(Vec::<bool>::new());

        // Both long scalars from distinct multi-buffer sources: retain 2, 1, 1, 0 buffers.
        let out = zip(&mixed_mask, &long_truthy, &long_falsy).unwrap();
        out.to_data().validate_full().unwrap();
        let actual = out.as_string_view();
        assert_eq!(actual.data_buffers().len(), 2);
        assert!(actual.data_buffers()[0].ptr_eq(&truthy_buf));
        assert!(actual.data_buffers()[1].ptr_eq(&falsy_buf));
        assert_eq!(
            actual,
            &StringViewArray::from(vec![truthy_str, falsy_str, falsy_str, truthy_str])
        );

        let out = zip(&all_true_mask, &long_truthy, &long_falsy).unwrap();
        out.to_data().validate_full().unwrap();
        let actual = out.as_string_view();
        assert_eq!(actual.data_buffers().len(), 1);
        assert!(actual.data_buffers()[0].ptr_eq(&truthy_buf));
        assert_eq!(actual, &StringViewArray::from(vec![truthy_str, truthy_str]));

        let out = zip(&all_false_mask, &long_truthy, &long_falsy).unwrap();
        out.to_data().validate_full().unwrap();
        let actual = out.as_string_view();
        assert_eq!(actual.data_buffers().len(), 1);
        assert!(actual.data_buffers()[0].ptr_eq(&falsy_buf));
        assert_eq!(actual, &StringViewArray::from(vec![falsy_str, falsy_str]));

        let out = zip(&empty_mask, &long_truthy, &long_falsy).unwrap();
        out.to_data().validate_full().unwrap();
        let actual = out.as_string_view();
        assert!(actual.is_empty());
        assert!(actual.data_buffers().is_empty());

        // Both inline scalars sliced from multi-buffer sources: always retain 0 buffers.
        for mask in [&mixed_mask, &all_true_mask, &all_false_mask, &empty_mask] {
            let out = zip(mask, &short_truthy, &short_falsy).unwrap();
            out.to_data().validate_full().unwrap();
            assert!(out.as_string_view().data_buffers().is_empty());
        }

        // Mixed long truthy + inline falsy: retain 1 buffer on mixed/all-true, 0 on all-false.
        let out = zip(&mixed_mask, &long_truthy, &short_falsy).unwrap();
        out.to_data().validate_full().unwrap();
        let actual = out.as_string_view();
        assert_eq!(actual.data_buffers().len(), 1);
        assert!(actual.data_buffers()[0].ptr_eq(&truthy_buf));
        assert_eq!(
            actual,
            &StringViewArray::from(vec![truthy_str, inline_falsy, inline_falsy, truthy_str])
        );

        let out = zip(&all_false_mask, &long_truthy, &short_falsy).unwrap();
        out.to_data().validate_full().unwrap();
        let actual = out.as_string_view();
        assert!(actual.data_buffers().is_empty());
        assert_eq!(
            actual,
            &StringViewArray::from(vec![inline_falsy, inline_falsy])
        );

        // Mixed inline truthy + long falsy: retain 1 buffer on mixed/all-false, 0 on all-true.
        let out = zip(&mixed_mask, &short_truthy, &long_falsy).unwrap();
        out.to_data().validate_full().unwrap();
        let actual = out.as_string_view();
        assert_eq!(actual.data_buffers().len(), 1);
        assert!(actual.data_buffers()[0].ptr_eq(&falsy_buf));
        assert_eq!(
            actual,
            &StringViewArray::from(vec![inline_truthy, falsy_str, falsy_str, inline_truthy])
        );

        let out = zip(&all_true_mask, &short_truthy, &long_falsy).unwrap();
        out.to_data().validate_full().unwrap();
        let actual = out.as_string_view();
        assert!(actual.data_buffers().is_empty());
        assert_eq!(
            actual,
            &StringViewArray::from(vec![inline_truthy, inline_truthy])
        );

        // Both long scalars referencing the same buffer: deduplicate to 1 buffer.
        let first = "first_shared_buffer_value";
        let second = "second_shared_buffer_value";
        let shared_buf = Buffer::from([first.as_bytes(), second.as_bytes()].concat());
        let shared_source = StringViewArray::try_new(
            vec![
                make_long_view(1, 0, first.as_bytes()),
                make_long_view(1, first.len(), second.as_bytes()),
            ]
            .into(),
            vec![unused_buf_0, shared_buf.clone()],
            None,
        )
        .unwrap();
        let out = zip(
            &mixed_mask,
            &Scalar::new(shared_source.slice(0, 1)),
            &Scalar::new(shared_source.slice(1, 1)),
        )
        .unwrap();
        out.to_data().validate_full().unwrap();
        let actual = out.as_string_view();
        assert_eq!(actual.data_buffers().len(), 1);
        assert!(actual.data_buffers()[0].ptr_eq(&shared_buf));
        assert_eq!(
            actual,
            &StringViewArray::from(vec![first, second, second, first])
        );

        // BinaryViewArray multi-buffer scalars also retain only referenced buffers.
        let bin_truthy_bytes = b"\x00\xFF_binary_truthy_long_value";
        let bin_falsy_bytes = b"\xFE\x01_binary_falsy_long_value";
        let bin_truthy_buf = Buffer::from([padding.as_slice(), bin_truthy_bytes].concat());
        let bin_falsy_buf = Buffer::from([padding.as_slice(), bin_falsy_bytes].concat());
        let bin_unused = Buffer::from_slice_ref(b"unused_binary_buffer");
        let bin_truthy = BinaryViewArray::try_new(
            vec![make_long_view(1, padding.len(), bin_truthy_bytes)].into(),
            vec![bin_unused.clone(), bin_truthy_buf.clone()],
            None,
        )
        .unwrap();
        let bin_falsy = BinaryViewArray::try_new(
            vec![make_long_view(1, padding.len(), bin_falsy_bytes)].into(),
            vec![bin_unused, bin_falsy_buf.clone()],
            None,
        )
        .unwrap();

        let out = zip(
            &mixed_mask,
            &Scalar::new(&bin_truthy),
            &Scalar::new(&bin_falsy),
        )
        .unwrap();
        out.to_data().validate_full().unwrap();
        let actual = out.as_binary_view();
        assert_eq!(actual.data_buffers().len(), 2);
        assert!(actual.data_buffers()[0].ptr_eq(&bin_truthy_buf));
        assert!(actual.data_buffers()[1].ptr_eq(&bin_falsy_buf));
        assert_eq!(
            actual,
            &BinaryViewArray::from_iter_values([
                bin_truthy_bytes.as_slice(),
                bin_falsy_bytes.as_slice(),
                bin_falsy_bytes.as_slice(),
                bin_truthy_bytes.as_slice(),
            ])
        );
    }

    #[test]
    fn test_zip_scalar_byte_view_single_non_null_buffer_retention() {
        let padding = b"padding_";
        let long_str = "single_non_null_long_string";
        let inline_str = "inline_val";

        let long_buf = Buffer::from([padding.as_slice(), long_str.as_bytes()].concat());
        let unused_buf = Buffer::from_slice_ref(b"unused_extra_buffer_data");
        let source = StringViewArray::try_new(
            vec![
                make_inline_view(inline_str.as_bytes()),
                make_long_view(1, padding.len(), long_str.as_bytes()),
            ]
            .into(),
            vec![unused_buf, long_buf.clone()],
            None,
        )
        .unwrap();

        let long_scalar = Scalar::new(source.slice(1, 1));
        let inline_scalar = Scalar::new(source.slice(0, 1));
        let null_scalar = Scalar::new(StringViewArray::new_null(1));

        let mixed_mask = BooleanArray::from(vec![Some(true), None, Some(false), Some(true)]);
        let all_true_mask = BooleanArray::from(vec![true, true]);
        let all_false_mask = BooleanArray::from(vec![Some(false), None]);
        let empty_mask = BooleanArray::from(Vec::<bool>::new());

        // (Some(long), None): 1 buffer when at least one row is true, 0 when all output values are null.
        let out = zip(&mixed_mask, &long_scalar, &null_scalar).unwrap();
        out.to_data().validate_full().unwrap();
        let actual = out.as_string_view();
        assert_eq!(actual.data_buffers().len(), 1);
        assert!(actual.data_buffers()[0].ptr_eq(&long_buf));
        assert_eq!(
            actual,
            &StringViewArray::from(vec![Some(long_str), None, None, Some(long_str)])
        );

        for mask in [&all_false_mask, &empty_mask] {
            let out = zip(mask, &long_scalar, &null_scalar).unwrap();
            out.to_data().validate_full().unwrap();
            assert!(out.as_string_view().data_buffers().is_empty());
        }

        // (None, Some(long)): 1 buffer when at least one row is false/null, 0 when all rows are true/empty.
        let out = zip(&mixed_mask, &null_scalar, &long_scalar).unwrap();
        out.to_data().validate_full().unwrap();
        let actual = out.as_string_view();
        assert_eq!(actual.data_buffers().len(), 1);
        assert!(actual.data_buffers()[0].ptr_eq(&long_buf));
        assert_eq!(
            actual,
            &StringViewArray::from(vec![None, Some(long_str), Some(long_str), None])
        );

        for mask in [&all_true_mask, &empty_mask] {
            let out = zip(mask, &null_scalar, &long_scalar).unwrap();
            out.to_data().validate_full().unwrap();
            assert!(out.as_string_view().data_buffers().is_empty());
        }

        // Inline scalar paired with null scalar: always 0 buffers.
        for (truthy, falsy) in [
            (&inline_scalar, &null_scalar),
            (&null_scalar, &inline_scalar),
        ] {
            for mask in [&mixed_mask, &all_true_mask, &all_false_mask, &empty_mask] {
                let out = zip(mask, truthy, falsy).unwrap();
                out.to_data().validate_full().unwrap();
                assert!(out.as_string_view().data_buffers().is_empty());
            }
        }
    }

    #[test]
    fn test_scalar_zipper_byte_view_reuse_minimal_buffers() {
        let padding = b"pad_";
        let truthy_str = "scalar_zipper_truthy_long_str";
        let falsy_str = "scalar_zipper_falsy_long_str";
        let truthy_buf = Buffer::from([padding.as_slice(), truthy_str.as_bytes()].concat());
        let falsy_buf = Buffer::from([padding.as_slice(), falsy_str.as_bytes()].concat());
        let unused_buf = Buffer::from_slice_ref(b"unused_zipper_buffer");

        let truthy = StringViewArray::try_new(
            vec![make_long_view(1, padding.len(), truthy_str.as_bytes())].into(),
            vec![unused_buf.clone(), truthy_buf.clone()],
            None,
        )
        .unwrap();
        let falsy = StringViewArray::try_new(
            vec![make_long_view(1, padding.len(), falsy_str.as_bytes())].into(),
            vec![unused_buf, falsy_buf.clone()],
            None,
        )
        .unwrap();

        let zipper = ScalarZipper::try_new(&Scalar::new(&truthy), &Scalar::new(&falsy)).unwrap();

        let out_true = zipper.zip(&BooleanArray::from(vec![true, true])).unwrap();
        out_true.to_data().validate_full().unwrap();
        let view_true = out_true.as_string_view();
        assert_eq!(view_true.data_buffers().len(), 1);
        assert!(view_true.data_buffers()[0].ptr_eq(&truthy_buf));
        assert_eq!(
            view_true,
            &StringViewArray::from(vec![truthy_str, truthy_str])
        );

        let out_false = zipper.zip(&BooleanArray::from(vec![false, false])).unwrap();
        out_false.to_data().validate_full().unwrap();
        let view_false = out_false.as_string_view();
        assert_eq!(view_false.data_buffers().len(), 1);
        assert!(view_false.data_buffers()[0].ptr_eq(&falsy_buf));
        assert_eq!(
            view_false,
            &StringViewArray::from(vec![falsy_str, falsy_str])
        );

        let out_mixed = zipper.zip(&BooleanArray::from(vec![false, true])).unwrap();
        out_mixed.to_data().validate_full().unwrap();
        let view_mixed = out_mixed.as_string_view();
        assert_eq!(view_mixed.data_buffers().len(), 2);
        assert!(view_mixed.data_buffers()[0].ptr_eq(&truthy_buf));
        assert!(view_mixed.data_buffers()[1].ptr_eq(&falsy_buf));
        assert_eq!(
            view_mixed,
            &StringViewArray::from(vec![falsy_str, truthy_str])
        );

        let out_empty = zipper.zip(&BooleanArray::from(Vec::<bool>::new())).unwrap();
        out_empty.to_data().validate_full().unwrap();
        assert!(out_empty.as_string_view().data_buffers().is_empty());
    }

    /// Primitive data of `data_type` with random bytes and nulls, sliced at `offset`.
    fn random_primitive(
        rng: &mut StdRng,
        data_type: &DataType,
        len: usize,
        offset: usize,
        null_fraction: f64,
    ) -> ArrayRef {
        let width = data_type.primitive_width().unwrap();
        let total = len + offset;
        let mut bytes = MutableBuffer::from_len_zeroed(total * width);
        bytes.iter_mut().for_each(|byte| *byte = rng.random());
        let nulls = (null_fraction > 0.0)
            .then(|| NullBuffer::from_iter((0..total).map(|_| !rng.random_bool(null_fraction))));
        let data = ArrayData::builder(data_type.clone())
            .len(total)
            .add_buffer(bytes.into())
            .nulls(nulls)
            .build()
            .unwrap();
        make_array(data).slice(offset, len)
    }

    #[test]
    fn test_zip_primitive_with_scalar_matches_general_path() {
        let mut rng = StdRng::seed_from_u64(0x5ca1_ab1e_0dd5_f00d);
        let data_types = [
            DataType::Int8,
            DataType::Int16,
            DataType::Float32,
            DataType::Int64,
            DataType::Timestamp(TimeUnit::Millisecond, Some("+01:00".into())),
            DataType::Decimal128(38, 2),
            DataType::Interval(IntervalUnit::MonthDayNano),
            DataType::Decimal256(76, 3),
        ];
        for data_type in &data_types {
            for len in [0, 1, 63, 64, 65, 130, 1000] {
                for mask_shape in 0..5 {
                    let mask_offset = rng.random_range(0..9);
                    let mask_bits: Vec<Option<bool>> = (0..len + mask_offset)
                        .map(|i| match mask_shape {
                            0 => Some(rng.random_bool(0.5)),
                            1 => Some(true),
                            2 => Some(false),
                            3 => Some(i / 100 % 2 == 0),
                            _ => rng.random_bool(0.8).then(|| rng.random_bool(0.5)),
                        })
                        .collect();
                    let mask = BooleanArray::from(mask_bits).slice(mask_offset, len);

                    for array_nulls in [0.0, 0.3] {
                        let array_offset = rng.random_range(0..5);
                        let array =
                            random_primitive(&mut rng, data_type, len, array_offset, array_nulls);
                        for scalar_null in [false, true] {
                            let scalar = random_primitive(
                                &mut rng,
                                data_type,
                                1,
                                1,
                                if scalar_null { 1.0 } else { 0.0 },
                            );
                            for scalar_is_truthy in [false, true] {
                                let scalar_datum = Scalar::new(Arc::clone(&scalar));
                                let (truthy, falsy): (&dyn Datum, &dyn Datum) = if scalar_is_truthy
                                {
                                    (&scalar_datum, &array)
                                } else {
                                    (&array, &scalar_datum)
                                };
                                let actual = zip(&mask, truthy, falsy).unwrap();
                                let expected = zip_impl(
                                    &mask,
                                    &truthy.get().0.to_data(),
                                    scalar_is_truthy,
                                    &falsy.get().0.to_data(),
                                    !scalar_is_truthy,
                                )
                                .unwrap();
                                assert_eq!(
                                    &actual, &expected,
                                    "{data_type} len {len} mask shape {mask_shape} array nulls \
                                     {array_nulls} scalar null {scalar_null} scalar truthy \
                                     {scalar_is_truthy}"
                                );
                            }
                        }
                    }
                }
            }
        }
    }
}
