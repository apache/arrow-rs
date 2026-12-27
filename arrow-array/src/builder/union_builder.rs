// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::builder::ArrayBuilder;
use crate::builder::PrimitiveBuilder;
use crate::builder::buffer_builder::{Int8BufferBuilder, Int32BufferBuilder};
use crate::{ArrayRef, ArrowPrimitiveType, UnionArray};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{ArrowError, DataType, Field};
use std::any::Any;
use std::collections::BTreeMap;
use std::sync::Arc;

/// A type-erased [`PrimitiveBuilder`] used by [`FieldData`].
///
/// [`ArrayBuilder`] has no `append_null`, which a sparse union needs, and no
/// data type accessor. `append_value` stays off this trait because it is
/// generic over `T::Native`.
trait FieldBuilder: ArrayBuilder {
    fn data_type(&self) -> DataType;

    fn is_type(&self, data_type: &DataType) -> bool;

    fn append_null(&mut self);
}

impl<T: ArrowPrimitiveType> FieldBuilder for PrimitiveBuilder<T> {
    fn data_type(&self) -> DataType {
        T::DATA_TYPE.clone()
    }

    fn is_type(&self, data_type: &DataType) -> bool {
        data_type == &T::DATA_TYPE
    }

    fn append_null(&mut self) {
        PrimitiveBuilder::<T>::append_null(self)
    }
}

/// `FieldData` is a helper struct to track the state of the fields in the `UnionBuilder`.
struct FieldData {
    /// The type id for this field
    type_id: i8,
    /// Whether a null has been appended to this field, not counting the
    /// placeholders of a sparse union
    nullable: bool,
    /// The builder for this field, which also carries its data type
    builder: Box<dyn FieldBuilder>,
}

impl std::fmt::Debug for FieldData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FieldData")
            .field("type_id", &self.type_id)
            .field("data_type", &self.builder.data_type())
            .field("nullable", &self.nullable)
            .field("len", &self.builder.len())
            .finish()
    }
}

impl FieldData {
    /// Creates a new `FieldData`.
    fn new<T: ArrowPrimitiveType>(type_id: i8, capacity: usize) -> Self {
        Self {
            type_id,
            nullable: false,
            builder: Box::new(PrimitiveBuilder::<T>::with_capacity(capacity)),
        }
    }

    /// Appends a single value to this `FieldData`.
    fn append_value<T: ArrowPrimitiveType>(&mut self, v: T::Native) {
        self.builder
            .as_any_mut()
            .downcast_mut::<PrimitiveBuilder<T>>()
            .expect("Tried to append unexpected type")
            .append_value(v);
    }

    /// Appends a null to this `FieldData`.
    fn append_null(&mut self) {
        self.builder.append_null();
    }
}

/// Builder for [`UnionArray`]
///
/// Example: **Dense Memory Layout**
///
/// ```
/// # use arrow_array::builder::UnionBuilder;
/// # use arrow_array::types::{Float64Type, Int32Type};
///
/// let mut builder = UnionBuilder::new_dense();
/// builder.append::<Int32Type>("a", 1).unwrap();
/// builder.append::<Float64Type>("b", 3.0).unwrap();
/// builder.append::<Int32Type>("a", 4).unwrap();
/// let union = builder.build().unwrap();
///
/// assert_eq!(union.type_id(0), 0);
/// assert_eq!(union.type_id(1), 1);
/// assert_eq!(union.type_id(2), 0);
///
/// assert_eq!(union.value_offset(0), 0);
/// assert_eq!(union.value_offset(1), 0);
/// assert_eq!(union.value_offset(2), 1);
/// ```
///
/// Example: **Sparse Memory Layout**
/// ```
/// # use arrow_array::builder::UnionBuilder;
/// # use arrow_array::types::{Float64Type, Int32Type};
///
/// let mut builder = UnionBuilder::new_sparse();
/// builder.append::<Int32Type>("a", 1).unwrap();
/// builder.append::<Float64Type>("b", 3.0).unwrap();
/// builder.append::<Int32Type>("a", 4).unwrap();
/// let union = builder.build().unwrap();
///
/// assert_eq!(union.type_id(0), 0);
/// assert_eq!(union.type_id(1), 1);
/// assert_eq!(union.type_id(2), 0);
///
/// assert_eq!(union.value_offset(0), 0);
/// assert_eq!(union.value_offset(1), 1);
/// assert_eq!(union.value_offset(2), 2);
/// ```
#[derive(Debug, Default)]
pub struct UnionBuilder {
    /// The current number of slots in the array
    len: usize,
    /// Maps field names to `FieldData` instances which track the builders for that field
    fields: BTreeMap<String, FieldData>,
    /// Builder to keep track of type ids
    type_id_builder: Int8BufferBuilder,
    /// Builder to keep track of offsets (`None` for sparse unions)
    value_offset_builder: Option<Int32BufferBuilder>,
    initial_capacity: usize,
}

impl UnionBuilder {
    /// Creates a new dense array builder.
    pub fn new_dense() -> Self {
        Self::with_capacity_dense(1024)
    }

    /// Creates a new sparse array builder.
    pub fn new_sparse() -> Self {
        Self::with_capacity_sparse(1024)
    }

    /// Creates a new dense array builder with capacity.
    pub fn with_capacity_dense(capacity: usize) -> Self {
        Self {
            len: 0,
            fields: Default::default(),
            type_id_builder: Int8BufferBuilder::new(capacity),
            value_offset_builder: Some(Int32BufferBuilder::new(capacity)),
            initial_capacity: capacity,
        }
    }

    /// Creates a new sparse array builder  with capacity.
    pub fn with_capacity_sparse(capacity: usize) -> Self {
        Self {
            len: 0,
            fields: Default::default(),
            type_id_builder: Int8BufferBuilder::new(capacity),
            value_offset_builder: None,
            initial_capacity: capacity,
        }
    }

    /// Appends a null to this builder, encoding the null in the array
    /// of the `type_name` child / field.
    ///
    /// Since `UnionArray` encodes nulls as an entry in its children
    /// (it doesn't have a validity bitmap itself), and where the null
    /// is part of the final array, appending a NULL requires
    /// specifying which field (child) to use.
    ///
    /// The child [`Field`] is nullable in the built array if a null was
    /// appended to it, and non-nullable otherwise.
    #[inline]
    pub fn append_null<T: ArrowPrimitiveType>(
        &mut self,
        type_name: &str,
    ) -> Result<(), ArrowError> {
        self.append_option::<T>(type_name, None)
    }

    /// Appends a value to this builder.
    #[inline]
    pub fn append<T: ArrowPrimitiveType>(
        &mut self,
        type_name: &str,
        v: T::Native,
    ) -> Result<(), ArrowError> {
        self.append_option::<T>(type_name, Some(v))
    }

    fn append_option<T: ArrowPrimitiveType>(
        &mut self,
        type_name: &str,
        v: Option<T::Native>,
    ) -> Result<(), ArrowError> {
        let type_name = type_name.to_string();

        let mut field_data = match self.fields.remove(&type_name) {
            Some(data) => {
                if !data.builder.is_type(&T::DATA_TYPE) {
                    return Err(ArrowError::InvalidArgumentError(format!(
                        "Attempt to write col \"{}\" with type {} doesn't match existing type {}",
                        type_name,
                        T::DATA_TYPE,
                        data.builder.data_type()
                    )));
                }
                data
            }
            None => match self.value_offset_builder {
                Some(_) => FieldData::new::<T>(self.fields.len() as i8, self.initial_capacity),
                // In the case of a sparse union, we should pass the maximum of the currently length and the capacity.
                None => {
                    let mut fd = FieldData::new::<T>(
                        self.fields.len() as i8,
                        self.len.max(self.initial_capacity),
                    );
                    for _ in 0..self.len {
                        fd.append_null();
                    }
                    fd
                }
            },
        };
        self.type_id_builder.append(field_data.type_id);

        match &mut self.value_offset_builder {
            // Dense Union
            Some(offset_builder) => {
                offset_builder.append(field_data.builder.len() as i32);
            }
            // Sparse Union
            None => {
                for fd in self.fields.values_mut() {
                    // Append to all bar the FieldData currently being appended to
                    fd.append_null();
                }
            }
        }

        match v {
            Some(v) => field_data.append_value::<T>(v),
            None => {
                field_data.nullable = true;
                field_data.append_null();
            }
        }

        self.fields.insert(type_name, field_data);
        self.len += 1;
        Ok(())
    }

    /// Builds this builder creating a new `UnionArray`.
    pub fn build(self) -> Result<UnionArray, ArrowError> {
        let mut children = Vec::with_capacity(self.fields.len());
        let union_fields = self
            .fields
            .into_iter()
            .map(
                |(
                    name,
                    FieldData {
                        type_id,
                        nullable,
                        mut builder,
                    },
                )| {
                    let data_type = builder.data_type();
                    children.push(builder.finish());
                    (type_id, Arc::new(Field::new(name, data_type, nullable)))
                },
            )
            .collect();
        UnionArray::try_new(
            union_fields,
            self.type_id_builder.into(),
            self.value_offset_builder.map(Into::into),
            children,
        )
    }

    /// Builds this builder creating a new `UnionArray` without consuming the builder.
    ///
    /// This is used for the `finish_cloned` implementation in `ArrayBuilder`.
    fn build_cloned(&self) -> Result<UnionArray, ArrowError> {
        let mut children = Vec::with_capacity(self.fields.len());
        let union_fields: Vec<_> = self
            .fields
            .iter()
            .map(|(name, data)| {
                let data_type = data.builder.data_type();
                children.push(data.builder.finish_cloned());
                (
                    data.type_id,
                    Arc::new(Field::new(name.clone(), data_type, data.nullable)),
                )
            })
            .collect();
        UnionArray::try_new(
            union_fields.into_iter().collect(),
            ScalarBuffer::from(self.type_id_builder.as_slice().to_vec()),
            self.value_offset_builder
                .as_ref()
                .map(|builder| ScalarBuffer::from(builder.as_slice().to_vec())),
            children,
        )
    }
}

impl ArrayBuilder for UnionBuilder {
    /// Returns the number of array slots in the builder
    fn len(&self) -> usize {
        self.len
    }

    /// Builds the array
    fn finish(&mut self) -> ArrayRef {
        let empty = match self.value_offset_builder {
            Some(_) => Self::with_capacity_dense(self.initial_capacity),
            None => Self::with_capacity_sparse(self.initial_capacity),
        };
        let builder = std::mem::replace(self, empty);

        // Since UnionBuilder controls all invariants, this should never fail
        Arc::new(builder.build().unwrap())
    }

    /// Builds the array without resetting the underlying builder
    fn finish_cloned(&self) -> ArrayRef {
        // We construct the UnionArray carefully to ensure try_new cannot fail.
        // Since UnionBuilder controls all the invariants, this should never panic.
        Arc::new(
            self.build_cloned().unwrap_or_else(|err| {
                panic!("UnionBuilder::build_cloned failed unexpectedly: {err}")
            }),
        )
    }

    /// Returns the builder as a non-mutable `Any` reference
    fn as_any(&self) -> &dyn Any {
        self
    }

    /// Returns the builder as a mutable `Any` reference
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    /// Returns the boxed builder as a box of `Any`
    fn into_box_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::array::Array;
    use crate::cast::AsArray;
    use crate::types::{Decimal128Type, TimestampMicrosecondType};
    use crate::types::{Float64Type, Int32Type};

    #[test]
    fn test_union_builder_array_builder_trait() {
        // Test that UnionBuilder implements ArrayBuilder trait
        let mut builder = UnionBuilder::new_dense();

        // Add some data
        builder.append::<Int32Type>("a", 1).unwrap();
        builder.append::<Float64Type>("b", 3.0).unwrap();
        builder.append::<Int32Type>("a", 4).unwrap();

        assert_eq!(builder.len(), 3);

        // Test finish_cloned (non-destructive)
        let array1 = builder.finish_cloned();
        assert_eq!(array1.len(), 3);

        // Verify values in cloned array
        let union1 = array1.as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(union1.type_ids(), &[0, 1, 0]);
        assert_eq!(union1.offsets().unwrap().as_ref(), &[0, 0, 1]);
        let int_array1 = union1.child(0).as_primitive::<Int32Type>();
        let float_array1 = union1.child(1).as_primitive::<Float64Type>();
        assert_eq!(int_array1.value(0), 1);
        assert_eq!(int_array1.value(1), 4);
        assert_eq!(float_array1.value(0), 3.0);

        // Builder should still be usable after finish_cloned
        builder.append::<Float64Type>("b", 5.0).unwrap();
        assert_eq!(builder.len(), 4);

        // Test finish (destructive)
        let array2 = builder.finish();
        assert_eq!(array2.len(), 4);

        // Verify values in final array
        let union2 = array2.as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(union2.type_ids(), &[0, 1, 0, 1]);
        assert_eq!(union2.offsets().unwrap().as_ref(), &[0, 0, 1, 1]);
        let int_array2 = union2.child(0).as_primitive::<Int32Type>();
        let float_array2 = union2.child(1).as_primitive::<Float64Type>();
        assert_eq!(int_array2.value(0), 1);
        assert_eq!(int_array2.value(1), 4);
        assert_eq!(float_array2.value(0), 3.0);
        assert_eq!(float_array2.value(1), 5.0);
    }

    #[test]
    fn test_union_builder_finish_preserves_mode() {
        for mut builder in [UnionBuilder::new_dense(), UnionBuilder::new_sparse()] {
            builder.append::<Int32Type>("a", 1).unwrap();
            let first = builder.finish();
            builder.append::<Int32Type>("a", 2).unwrap();
            let second = builder.finish();
            assert_eq!(first.data_type(), second.data_type());
        }
    }

    #[test]
    fn test_union_builder_child_data_types() {
        let mut builder = UnionBuilder::new_dense();
        builder.append::<Int32Type>("i", 1).unwrap();
        builder
            .append::<TimestampMicrosecondType>("ts", 1_000_000)
            .unwrap();
        builder.append_null::<Decimal128Type>("d").unwrap();
        builder.append::<Decimal128Type>("d", 123).unwrap();
        builder.append_null::<Int32Type>("i").unwrap();

        let union = builder.build().unwrap();
        assert_eq!(union.len(), 5);

        let int_array = union.child(0).as_primitive::<Int32Type>();
        assert_eq!(int_array.data_type(), &DataType::Int32);
        assert_eq!(int_array.len(), 2);
        assert!(int_array.is_null(1));

        let ts_array = union.child(1).as_primitive::<TimestampMicrosecondType>();
        assert_eq!(
            ts_array.data_type(),
            &DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None)
        );
        assert_eq!(ts_array.value(0), 1_000_000);

        let decimal_array = union.child(2).as_primitive::<Decimal128Type>();
        assert_eq!(decimal_array.data_type(), &DataType::Decimal128(38, 10));
        assert!(decimal_array.is_null(0));
        assert_eq!(decimal_array.value(1), 123);
    }

    #[test]
    fn test_union_builder_child_nullability() {
        for mut builder in [UnionBuilder::new_dense(), UnionBuilder::new_sparse()] {
            builder.append::<Int32Type>("a", 1).unwrap();
            builder.append::<Float64Type>("b", 3.0).unwrap();
            // The placeholders of a sparse union are not values of the child
            let without_nulls = builder.finish_cloned();
            assert_eq!(child_nullability(&without_nulls), [false, false]);

            builder.append_null::<Float64Type>("b").unwrap();
            for array in [builder.finish_cloned(), builder.finish()] {
                assert_eq!(child_nullability(&array), [false, true]);
                assert_eq!(array.logical_null_count(), 1);
            }

            builder.append::<Float64Type>("b", 3.0).unwrap();
            assert_eq!(child_nullability(&builder.finish()), [false]);
        }
    }

    fn child_nullability(array: &dyn Array) -> Vec<bool> {
        let DataType::Union(fields, _) = array.data_type() else {
            unreachable!()
        };
        fields.iter().map(|(_, f)| f.is_nullable()).collect()
    }

    #[test]
    fn test_union_builder_type_erased() {
        // Test type-erased usage with Box<dyn ArrayBuilder>
        let mut builders: Vec<Box<dyn ArrayBuilder>> = vec![Box::new(UnionBuilder::new_sparse())];

        // Downcast and use
        let union_builder = builders[0]
            .as_any_mut()
            .downcast_mut::<UnionBuilder>()
            .unwrap();
        union_builder.append::<Int32Type>("x", 10).unwrap();
        union_builder.append::<Float64Type>("y", 20.0).unwrap();

        assert_eq!(builders[0].len(), 2);

        let result = builders
            .into_iter()
            .map(|mut b| b.finish())
            .collect::<Vec<_>>();
        assert_eq!(result[0].len(), 2);

        // Verify sparse union values
        let union = result[0].as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(union.type_ids(), &[0, 1]);
        assert!(union.offsets().is_none()); // Sparse union has no offsets
        let int_array = union.child(0).as_primitive::<Int32Type>();
        let float_array = union.child(1).as_primitive::<Float64Type>();
        assert_eq!(int_array.value(0), 10);
        assert!(int_array.is_null(1)); // Null in sparse layout
        assert!(float_array.is_null(0)); // Null in sparse layout
        assert_eq!(float_array.value(1), 20.0);
    }
}
