// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::marker::PhantomData;
use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_array::types::ArrowDictionaryKeyType;
use arrow_cast::cast;
use arrow_schema::{ArrowError, DataType, Field, FieldRef};

use crate::reader::tape::Tape;
use crate::reader::{ArrayDecoder, DecoderContext};

pub struct DictionaryArrayDecoder<K> {
    data_type: DataType,
    decoder: Box<dyn ArrayDecoder>,
    phantom: PhantomData<K>,
}

impl<K: ArrowDictionaryKeyType> DictionaryArrayDecoder<K> {
    pub fn new(
        ctx: &DecoderContext,
        field: &FieldRef,
        is_nullable: bool,
    ) -> Result<Self, ArrowError> {
        let DataType::Dictionary(_, value_type) = field.data_type() else {
            unreachable!()
        };
        if !is_supported_value_type(value_type) {
            return Err(ArrowError::NotYetImplemented(format!(
                "Support for {} in JSON reader",
                field.data_type()
            )));
        }
        let values_field = Arc::new(Field::new("", value_type.as_ref().clone(), is_nullable));
        let decoder = ctx.make_decoder(&values_field, is_nullable)?;

        Ok(Self {
            data_type: field.data_type().clone(),
            decoder,
            phantom: Default::default(),
        })
    }
}

/// Value types that `cast` packs into a dictionary with deduplicated values.
///
/// `cast` also packs `Struct`, but gives every row its own key.
fn is_supported_value_type(data_type: &DataType) -> bool {
    use DataType::*;
    matches!(
        data_type,
        Int8 | Int16
            | Int32
            | Int64
            | UInt8
            | UInt16
            | UInt32
            | UInt64
            | Float16
            | Float32
            | Float64
            | Decimal32(_, _)
            | Decimal64(_, _)
            | Decimal128(_, _)
            | Decimal256(_, _)
            | Date32
            | Date64
            | Time32(_)
            | Time64(_)
            | Timestamp(_, _)
            | Utf8
            | LargeUtf8
            | Utf8View
            | Binary
            | LargeBinary
            | BinaryView
            | FixedSizeBinary(_)
    )
}

impl<K: ArrowDictionaryKeyType + Send> ArrayDecoder for DictionaryArrayDecoder<K> {
    fn decode(&mut self, tape: &Tape<'_>, pos: &[u32]) -> Result<ArrayRef, ArrowError> {
        let values = self.decoder.decode(tape, pos)?;
        cast(values.as_ref(), &self.data_type)
    }
}
