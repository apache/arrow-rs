// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! FixedShapeTensor
//!
//! <https://arrow.apache.org/docs/format/CanonicalExtensions.html#fixed-shape-tensor>

use serde_core::de::{self, MapAccess, Visitor};
use serde_core::ser::SerializeStruct;
use serde_core::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;

use crate::{ArrowError, DataType, extension::ExtensionType};

/// The extension type for fixed shape tensor.
///
/// Extension name: `arrow.fixed_shape_tensor`.
///
/// The storage type of the extension: `FixedSizeList` where:
/// - `value_type` is the data type of individual tensor elements.
/// - `list_size` is the product of all the elements in tensor shape.
///
/// Extension type parameters:
/// - `value_type`: the Arrow data type of individual tensor elements.
/// - `shape`: the physical shape of the contained tensors as an array.
///
/// Optional parameters describing the logical layout:
/// - `dim_names`: explicit names to tensor dimensions as an array. The
///   length of it should be equal to the shape length and equal to the
///   number of dimensions.
///   `dim_names` can be used if the dimensions have
///   well-known names and they map to the physical layout (row-major).
/// - `permutation`: indices of the desired ordering of the original
///   dimensions, defined as an array.
///   The indices contain a permutation of the values `[0, 1, .., N-1]`
///   where `N` is the number of dimensions. The permutation indicates
///   which dimension of the logical layout corresponds to which dimension
///   of the physical tensor (the i-th dimension of the logical view
///   corresponds to the dimension with number `permutations[i]` of the
///   physical tensor).
///   Permutation can be useful in case the logical order of the tensor is
///   a permutation of the physical order (row-major).
///   When logical and physical layout are equal, the permutation will
///   always be `([0, 1, .., N-1])` and can therefore be left out.
///
/// Description of the serialization:
/// The metadata must be a valid JSON object including shape of the
/// contained tensors as an array with key `shape` plus optional
/// dimension names with keys `dim_names` and ordering of the
/// dimensions with key `permutation`.
/// Example: `{ "shape": [2, 5]}`
/// Example with `dim_names` metadata for NCHW ordered data:
/// `{ "shape": [100, 200, 500], "dim_names": ["C", "H", "W"]}`
/// Example of permuted 3-dimensional tensor:
/// `{ "shape": [100, 200, 500], "permutation": [2, 0, 1]}`
///
/// This is the physical layout shape and the shape of the logical layout
/// would in this case be `[500, 100, 200]`.
///
/// <https://arrow.apache.org/docs/format/CanonicalExtensions.html#fixed-shape-tensor>
#[derive(Debug, Clone, PartialEq)]
pub struct FixedShapeTensor {
    /// The data type of individual tensor elements.
    value_type: DataType,

    /// The metadata of this extension type.
    metadata: FixedShapeTensorMetadata,
}

impl FixedShapeTensor {
    /// Returns a new fixed shape tensor extension type.
    ///
    /// # Error
    ///
    /// Return an error if the shape product exceeds [`i32::MAX`], or if the
    /// provided dimension names or permutations are invalid.
    pub fn try_new(
        value_type: DataType,
        shape: impl IntoIterator<Item = usize>,
        dimension_names: Option<Vec<String>>,
        permutations: Option<Vec<usize>>,
    ) -> Result<Self, ArrowError> {
        // TODO: are all data types are suitable as value type?
        FixedShapeTensorMetadata::try_new(shape, dimension_names, permutations).map(|metadata| {
            Self {
                value_type,
                metadata,
            }
        })
    }

    // Unlike `supports_data_type`, this needs no tensor instance. Borrowing metadata
    // and returning the element type lets `try_new` reuse validation without cloning
    // metadata, while `validate` can check it without constructing a tensor.
    fn validate_impl<'a>(
        data_type: &'a DataType,
        metadata: &FixedShapeTensorMetadata,
    ) -> Result<&'a DataType, ArrowError> {
        match data_type {
            DataType::FixedSizeList(field, list_size) if !field.is_nullable() => {
                metadata.validate()?;
                let expected_size = i32::try_from(metadata.list_size()).expect("overflow");
                if *list_size != expected_size {
                    Err(ArrowError::InvalidArgumentError(format!(
                        "FixedShapeTensor list size mismatch, expected {expected_size} (metadata), found {list_size} (data type)"
                    )))
                } else {
                    Ok(field.data_type())
                }
            }
            data_type => Err(ArrowError::InvalidArgumentError(format!(
                "FixedShapeTensor data type mismatch, expected FixedSizeList with non-nullable field, found {data_type}"
            ))),
        }
    }

    /// Returns the value type of the individual tensor elements.
    pub fn value_type(&self) -> &DataType {
        &self.value_type
    }

    /// Returns the product of all the elements in tensor shape.
    pub fn list_size(&self) -> usize {
        self.metadata.list_size()
    }

    /// Returns the physical shape of the contained tensors.
    ///
    /// [`Self::dimensions`] and [`Self::list_size`] do not identify this
    /// shape. `[2, 6]` and `[3, 4]` are both 2-dimensional and both have
    /// 12 elements.
    ///
    /// ```
    /// # use arrow_schema::extension::FixedShapeTensor;
    /// # use arrow_schema::DataType;
    /// let tensor = FixedShapeTensor::try_new(DataType::Float32, [2, 6], None, None).unwrap();
    /// assert_eq!(tensor.shape(), &[2, 6]);
    /// assert_eq!(tensor.list_size(), 12);
    /// ```
    pub fn shape(&self) -> &[usize] {
        self.metadata.shape()
    }

    /// Returns the number of dimensions in this fixed shape tensor.
    pub fn dimensions(&self) -> usize {
        self.metadata.dimensions()
    }

    /// Returns the names of the dimensions in this fixed shape tensor, if
    /// set.
    pub fn dimension_names(&self) -> Option<&[String]> {
        self.metadata.dimension_names()
    }

    /// Returns the indices of the desired ordering of the original
    /// dimensions, if set.
    pub fn permutations(&self) -> Option<&[usize]> {
        self.metadata.permutations()
    }

    /// Returns the logical shape.
    ///
    /// Logical dimension `i` has the size of physical dimension
    /// `permutations[i]`. Without a permutation, this is the physical shape.
    ///
    /// Physical shape `[100, 200, 500]` and permutation `[2, 0, 1]` have
    /// logical shape `[500, 100, 200]`.
    ///
    /// ```
    /// # use arrow_schema::extension::FixedShapeTensor;
    /// # use arrow_schema::DataType;
    /// let tensor = FixedShapeTensor::try_new(
    ///     DataType::Float32,
    ///     [100, 200, 500],
    ///     None,
    ///     Some(vec![2, 0, 1]),
    /// )
    /// .unwrap();
    /// assert_eq!(tensor.logical_shape(), vec![500, 100, 200]);
    /// ```
    pub fn logical_shape(&self) -> Vec<usize> {
        self.metadata.logical_shape()
    }
}

/// Extension type metadata for [`FixedShapeTensor`].
#[derive(Debug, Clone, PartialEq)]
pub struct FixedShapeTensorMetadata {
    /// The physical shape of the contained tensors.
    shape: Vec<usize>,

    /// Explicit names to tensor dimensions.
    dim_names: Option<Vec<String>>,

    /// Indices of the desired ordering of the original dimensions.
    permutations: Option<Vec<usize>>,
}

impl Serialize for FixedShapeTensorMetadata {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut state = serializer.serialize_struct("FixedShapeTensorMetadata", 3)?;
        state.serialize_field("shape", &self.shape)?;
        state.serialize_field("dim_names", &self.dim_names)?;
        state.serialize_field("permutations", &self.permutations)?;
        state.end()
    }
}

#[derive(Debug)]
enum MetadataField {
    Shape,
    DimNames,
    Permutations,
}

struct MetadataFieldVisitor;

impl Visitor<'_> for MetadataFieldVisitor {
    type Value = MetadataField;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("`shape`, `dim_names`, or `permutations`")
    }

    fn visit_str<E>(self, value: &str) -> Result<MetadataField, E>
    where
        E: de::Error,
    {
        match value {
            "shape" => Ok(MetadataField::Shape),
            "dim_names" => Ok(MetadataField::DimNames),
            "permutations" => Ok(MetadataField::Permutations),
            _ => Err(de::Error::unknown_field(
                value,
                &["shape", "dim_names", "permutations"],
            )),
        }
    }
}

impl<'de> Deserialize<'de> for MetadataField {
    fn deserialize<D>(deserializer: D) -> Result<MetadataField, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_identifier(MetadataFieldVisitor)
    }
}

struct FixedShapeTensorMetadataVisitor;

impl<'de> Visitor<'de> for FixedShapeTensorMetadataVisitor {
    type Value = FixedShapeTensorMetadata;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("struct FixedShapeTensorMetadata")
    }

    fn visit_seq<V>(self, mut seq: V) -> Result<FixedShapeTensorMetadata, V::Error>
    where
        V: de::SeqAccess<'de>,
    {
        let shape = seq
            .next_element()?
            .ok_or_else(|| de::Error::invalid_length(0, &self))?;
        let dim_names = seq
            .next_element()?
            .ok_or_else(|| de::Error::invalid_length(1, &self))?;
        let permutations = seq
            .next_element()?
            .ok_or_else(|| de::Error::invalid_length(2, &self))?;
        Ok(FixedShapeTensorMetadata {
            shape,
            dim_names,
            permutations,
        })
    }

    fn visit_map<V>(self, mut map: V) -> Result<FixedShapeTensorMetadata, V::Error>
    where
        V: MapAccess<'de>,
    {
        let mut shape = None;
        let mut dim_names = None;
        let mut permutations = None;

        while let Some(key) = map.next_key()? {
            match key {
                MetadataField::Shape => {
                    if shape.is_some() {
                        return Err(de::Error::duplicate_field("shape"));
                    }
                    shape = Some(map.next_value()?);
                }
                MetadataField::DimNames => {
                    if dim_names.is_some() {
                        return Err(de::Error::duplicate_field("dim_names"));
                    }
                    dim_names = Some(map.next_value()?);
                }
                MetadataField::Permutations => {
                    if permutations.is_some() {
                        return Err(de::Error::duplicate_field("permutations"));
                    }
                    permutations = Some(map.next_value()?);
                }
            }
        }

        let shape = shape.ok_or_else(|| de::Error::missing_field("shape"))?;

        Ok(FixedShapeTensorMetadata {
            shape,
            dim_names,
            permutations,
        })
    }
}

impl<'de> Deserialize<'de> for FixedShapeTensorMetadata {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_struct(
            "FixedShapeTensorMetadata",
            &["shape", "dim_names", "permutations"],
            FixedShapeTensorMetadataVisitor,
        )
    }
}

impl FixedShapeTensorMetadata {
    /// Returns metadata for a fixed shape tensor extension type.
    ///
    /// # Error
    ///
    /// Return an error if the shape product exceeds [`i32::MAX`], or if the
    /// provided dimension names or permutations are invalid.
    pub fn try_new(
        shape: impl IntoIterator<Item = usize>,
        dimension_names: Option<Vec<String>>,
        permutations: Option<Vec<usize>>,
    ) -> Result<Self, ArrowError> {
        let metadata = Self {
            shape: shape.into_iter().collect(),
            dim_names: dimension_names,
            permutations,
        };
        metadata.validate()?;
        Ok(metadata)
    }

    fn validate(&self) -> Result<(), ArrowError> {
        let dimensions = self.dimensions();

        if !self.shape.contains(&0)
            && self
                .shape
                .iter()
                .try_fold(1_i32, |size, &dimension| {
                    let dimension = i32::try_from(dimension).ok()?;
                    size.checked_mul(dimension)
                })
                .is_none()
        {
            return Err(ArrowError::InvalidArgumentError(
                "FixedShapeTensor shape product exceeds i32::MAX".to_owned(),
            ));
        }

        if let Some(dimension_names) = &self.dim_names
            && dimension_names.len() != dimensions
        {
            return Err(ArrowError::InvalidArgumentError(format!(
                "FixedShapeTensor dimension names size mismatch, expected {dimensions}, found {}",
                dimension_names.len()
            )));
        }

        if let Some(permutations) = &self.permutations {
            if permutations.len() != dimensions {
                return Err(ArrowError::InvalidArgumentError(format!(
                    "FixedShapeTensor permutations size mismatch, expected {dimensions}, found {}",
                    permutations.len()
                )));
            }
            let mut sorted_permutations = permutations.clone();
            sorted_permutations.sort_unstable();
            if (0..dimensions)
                .zip(sorted_permutations)
                .any(|(a, b)| a != b)
            {
                return Err(ArrowError::InvalidArgumentError(format!(
                    "FixedShapeTensor permutations invalid, expected a permutation of [0, 1, .., N-1], where N is the number of dimensions: {dimensions}"
                )));
            }
        }

        Ok(())
    }

    /// Returns the physical shape of the contained tensors.
    pub fn shape(&self) -> &[usize] {
        &self.shape
    }

    /// Returns the product of all the elements in tensor shape.
    pub fn list_size(&self) -> usize {
        if self.shape.contains(&0) {
            0
        } else {
            self.shape.iter().product()
        }
    }

    /// Returns the number of dimensions in this fixed shape tensor.
    pub fn dimensions(&self) -> usize {
        self.shape.len()
    }

    /// Returns the names of the dimensions in this fixed shape tensor, if
    /// set.
    pub fn dimension_names(&self) -> Option<&[String]> {
        self.dim_names.as_ref().map(AsRef::as_ref)
    }

    /// Returns the indices of the desired ordering of the original
    /// dimensions, if set.
    pub fn permutations(&self) -> Option<&[usize]> {
        self.permutations.as_ref().map(AsRef::as_ref)
    }

    /// Returns the logical shape.
    ///
    /// See [`FixedShapeTensor::logical_shape`].
    pub fn logical_shape(&self) -> Vec<usize> {
        match &self.permutations {
            Some(permutation) => permutation.iter().map(|&index| self.shape[index]).collect(),
            None => self.shape.clone(),
        }
    }
}

impl ExtensionType for FixedShapeTensor {
    const NAME: &'static str = "arrow.fixed_shape_tensor";

    type Metadata = FixedShapeTensorMetadata;

    fn metadata(&self) -> &Self::Metadata {
        &self.metadata
    }

    fn serialize_metadata(&self) -> Option<String> {
        Some(serde_json::to_string(&self.metadata).expect("metadata serialization"))
    }

    fn deserialize_metadata(metadata: Option<&str>) -> Result<Self::Metadata, ArrowError> {
        metadata.map_or_else(
            || {
                Err(ArrowError::InvalidArgumentError(
                    "FixedShapeTensor extension types requires metadata".to_owned(),
                ))
            },
            |value| {
                serde_json::from_str(value).map_err(|e| {
                    ArrowError::InvalidArgumentError(format!(
                        "FixedShapeTensor metadata deserialization failed: {e}"
                    ))
                })
            },
        )
    }

    fn supports_data_type(&self, data_type: &DataType) -> Result<(), ArrowError> {
        let expected = DataType::new_fixed_size_list(
            self.value_type.clone(),
            i32::try_from(self.list_size()).expect("overflow"),
            false,
        );
        data_type
            .equals_datatype(&expected)
            .then_some(())
            .ok_or_else(|| {
                ArrowError::InvalidArgumentError(format!(
                    "FixedShapeTensor data type mismatch, expected {expected}, found {data_type}"
                ))
            })
    }

    fn try_new(data_type: &DataType, metadata: Self::Metadata) -> Result<Self, ArrowError> {
        let value_type = Self::validate_impl(data_type, &metadata)?;
        Ok(Self {
            value_type: value_type.clone(),
            metadata,
        })
    }

    fn validate(data_type: &DataType, metadata: Self::Metadata) -> Result<(), ArrowError> {
        Self::validate_impl(data_type, &metadata).map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "canonical_extension_types")]
    use crate::extension::CanonicalExtensionType;
    use crate::{
        Field,
        extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY, ExtensionType},
    };

    use super::*;

    #[test]
    fn valid() -> Result<(), ArrowError> {
        let fixed_shape_tensor = FixedShapeTensor::try_new(
            DataType::Float32,
            [100, 200, 500],
            Some(vec!["C".to_owned(), "H".to_owned(), "W".to_owned()]),
            Some(vec![2, 0, 1]),
        )?;
        let mut field = Field::new_fixed_size_list(
            "",
            Field::new("", DataType::Float32, false),
            i32::try_from(fixed_shape_tensor.list_size()).expect("overflow"),
            false,
        );
        field.try_with_extension_type(fixed_shape_tensor.clone())?;
        assert!(field.has_valid_extension_type::<FixedShapeTensor>());
        assert_eq!(
            field.try_extension_type::<FixedShapeTensor>()?,
            fixed_shape_tensor
        );
        assert_eq!(fixed_shape_tensor.shape(), &[100, 200, 500]);
        assert_eq!(fixed_shape_tensor.metadata().shape(), &[100, 200, 500]);
        #[cfg(feature = "canonical_extension_types")]
        assert_eq!(
            field.try_canonical_extension_type()?,
            CanonicalExtensionType::FixedShapeTensor(fixed_shape_tensor)
        );
        Ok(())
    }

    #[test]
    fn logical_shape_follows_permutation() -> Result<(), ArrowError> {
        let physical = FixedShapeTensor::try_new(DataType::Float32, [100, 200, 500], None, None)?;
        assert_eq!(physical.logical_shape(), vec![100, 200, 500]);
        assert_eq!(physical.metadata().logical_shape(), vec![100, 200, 500]);

        let permuted = FixedShapeTensor::try_new(
            DataType::Float32,
            [100, 200, 500],
            Some(vec!["C".to_owned(), "H".to_owned(), "W".to_owned()]),
            Some(vec![2, 0, 1]),
        )?;
        assert_eq!(permuted.logical_shape(), vec![500, 100, 200]);
        assert_eq!(permuted.metadata().logical_shape(), vec![500, 100, 200]);

        let identity =
            FixedShapeTensor::try_new(DataType::Float32, [2, 6], None, Some(vec![0, 1]))?;
        assert_eq!(identity.logical_shape(), vec![2, 6]);
        Ok(())
    }

    #[test]
    fn shape_distinguishes_equal_sizes() -> Result<(), ArrowError> {
        let wide = FixedShapeTensor::try_new(DataType::Float32, [2, 6], None, None)?;
        let tall = FixedShapeTensor::try_new(DataType::Float32, [3, 4], None, None)?;
        assert_eq!(wide.dimensions(), tall.dimensions());
        assert_eq!(wide.list_size(), tall.list_size());
        assert_eq!(wide.shape(), &[2, 6]);
        assert_eq!(tall.shape(), &[3, 4]);
        assert_ne!(wide.shape(), tall.shape());
        Ok(())
    }

    #[test]
    fn shape_product_must_fit_fixed_size_list() {
        let max =
            FixedShapeTensor::try_new(DataType::Float32, [i32::MAX as usize], None, None).unwrap();
        assert_eq!(max.list_size(), i32::MAX as usize);

        let error =
            FixedShapeTensor::try_new(DataType::Float32, [i32::MAX as usize, 2], None, None)
                .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Invalid argument error: FixedShapeTensor shape product exceeds i32::MAX"
        );

        let field =
            Field::new_fixed_size_list("", Field::new("", DataType::Float32, false), 1, false)
                .with_metadata([
                    (EXTENSION_TYPE_NAME_KEY, FixedShapeTensor::NAME),
                    (EXTENSION_TYPE_METADATA_KEY, r#"{"shape":[2147483647,2]}"#),
                ]);
        assert!(field.try_extension_type::<FixedShapeTensor>().is_err());

        let empty =
            FixedShapeTensor::try_new(DataType::Float32, [usize::MAX, 2, 0], None, None).unwrap();
        assert_eq!(empty.list_size(), 0);
    }

    #[test]
    #[should_panic(expected = "Extension type name missing")]
    fn missing_name() {
        let field =
            Field::new_fixed_size_list("", Field::new("", DataType::Float32, false), 3, false)
                .with_metadata([(
                    EXTENSION_TYPE_METADATA_KEY,
                    r#"{ "shape": [100, 200, 500], }"#,
                )]);
        field.extension_type::<FixedShapeTensor>();
    }

    #[test]
    #[should_panic(expected = "FixedShapeTensor data type mismatch, expected FixedSizeList")]
    fn invalid_type() {
        let fixed_shape_tensor =
            FixedShapeTensor::try_new(DataType::Int32, [100, 200, 500], None, None).unwrap();
        let field = Field::new_fixed_size_list(
            "",
            Field::new("", DataType::Float32, false),
            i32::try_from(fixed_shape_tensor.list_size()).expect("overflow"),
            false,
        );
        field.with_extension_type(fixed_shape_tensor);
    }

    #[test]
    #[should_panic(expected = "FixedShapeTensor extension types requires metadata")]
    fn missing_metadata() {
        let field =
            Field::new_fixed_size_list("", Field::new("", DataType::Float32, false), 3, false)
                .with_metadata([(EXTENSION_TYPE_NAME_KEY, FixedShapeTensor::NAME)]);
        field.extension_type::<FixedShapeTensor>();
    }

    #[test]
    #[should_panic(expected = "FixedShapeTensor metadata deserialization failed: \
        unknown field `not-shape`, expected one of `shape`, `dim_names`, `permutations`")]
    fn invalid_metadata() {
        let fixed_shape_tensor =
            FixedShapeTensor::try_new(DataType::Float32, [100, 200, 500], None, None).unwrap();
        let field = Field::new_fixed_size_list(
            "",
            Field::new("", DataType::Float32, false),
            i32::try_from(fixed_shape_tensor.list_size()).expect("overflow"),
            false,
        )
        .with_metadata([
            (EXTENSION_TYPE_NAME_KEY, FixedShapeTensor::NAME),
            (EXTENSION_TYPE_METADATA_KEY, r#"{ "not-shape": [] }"#),
        ]);
        field.extension_type::<FixedShapeTensor>();
    }

    #[test]
    fn invalid_deserialized_metadata() -> Result<(), ArrowError> {
        let data_type = DataType::new_fixed_size_list(DataType::Float32, 6, false);
        let metadata = FixedShapeTensor::deserialize_metadata(Some(
            r#"{"shape":[2,3],"dim_names":["height"]}"#,
        ))?;
        for result in [
            FixedShapeTensor::validate(&data_type, metadata.clone()),
            <FixedShapeTensor as ExtensionType>::try_new(&data_type, metadata).map(|_| ()),
        ] {
            assert!(
                matches!(&result, Err(ArrowError::InvalidArgumentError(message)) if message.contains("dimension names size mismatch")),
                "expected dimension names size mismatch, got {result:?}"
            );
        }
        Ok(())
    }

    #[test]
    #[should_panic(
        expected = "FixedShapeTensor dimension names size mismatch, expected 3, found 2"
    )]
    fn invalid_metadata_dimension_names() {
        FixedShapeTensor::try_new(
            DataType::Float32,
            [100, 200, 500],
            Some(vec!["a".to_owned(), "b".to_owned()]),
            None,
        )
        .unwrap();
    }

    #[test]
    #[should_panic(expected = "FixedShapeTensor permutations size mismatch, expected 3, found 2")]
    fn invalid_metadata_permutations_len() {
        FixedShapeTensor::try_new(DataType::Float32, [100, 200, 500], None, Some(vec![1, 0]))
            .unwrap();
    }

    #[test]
    #[should_panic(
        expected = "FixedShapeTensor permutations invalid, expected a permutation of [0, 1, .., N-1], where N is the number of dimensions: 3"
    )]
    fn invalid_metadata_permutations_values() {
        FixedShapeTensor::try_new(
            DataType::Float32,
            [100, 200, 500],
            None,
            Some(vec![4, 3, 2]),
        )
        .unwrap();
    }
}
