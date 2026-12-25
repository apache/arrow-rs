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
        let values_field = Arc::new(Field::new("", value_type.as_ref().clone(), is_nullable));
        let decoder = ctx.make_decoder(&values_field, is_nullable)?;

        Ok(Self {
            data_type: field.data_type().clone(),
            decoder,
            phantom: Default::default(),
        })
    }
}

impl<K: ArrowDictionaryKeyType + Send> ArrayDecoder for DictionaryArrayDecoder<K> {
    fn decode(&mut self, tape: &Tape<'_>, pos: &[u32]) -> Result<ArrayRef, ArrowError> {
        let values = self.decoder.decode(tape, pos)?;
        cast(values.as_ref(), &self.data_type)
    }
}
