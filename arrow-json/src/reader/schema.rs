// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::borrow::Borrow;
use std::io::{BufRead, Seek};

use arrow_schema::{ArrowError, Schema};
use serde_json::Value;

use crate::reader::tape::TapeDecoderOptions;

use self::infer::{InferTy, infer_json_type};
use self::json_type::{JsonType, JsonValue, TapeValue};
use super::tape::TapeDecoder;

mod infer;
mod json_type;

/// Infer the fields of a JSON file by reading the first n records of the file, with
/// `max_read_records` controlling the maximum number of records to read.
///
/// If `max_read_records` is not set, the whole file is read to infer its field types.
///
/// Returns the inferred schema and the number of records used to infer it.
///
/// Records are parsed in batches of up to 1024, so if `max_read_records` is above 1024 and
/// not a multiple of it, up to 1023 records past the limit are parsed too. They don't affect
/// the schema or the returned count, but invalid JSON among them is still an error.
///
/// Contrary to [`infer_json_schema`], this function will seek back to the start of the `reader`.
/// That way, the `reader` can be used immediately afterwards to create a [`Reader`].
///
/// # Examples
/// ```
/// use std::fs::File;
/// use std::io::BufReader;
/// use arrow_json::reader::infer_json_schema_from_seekable;
///
/// let file = File::open("test/data/mixed_arrays.json").unwrap();
/// // file's cursor's offset at 0
/// let mut reader = BufReader::new(file);
/// let inferred_schema = infer_json_schema_from_seekable(&mut reader, None).unwrap();
/// // file's cursor's offset automatically set at 0
/// ```
///
/// [`Reader`]: super::Reader
pub fn infer_json_schema_from_seekable<R: BufRead + Seek>(
    mut reader: R,
    max_read_records: Option<usize>,
) -> Result<(Schema, usize), ArrowError> {
    let schema = infer_json_schema(&mut reader, max_read_records);
    // return the reader seek back to the start
    reader.rewind()?;

    schema
}

/// Infer the fields of a JSON file by reading the first n records of the buffer, with
/// `max_read_records` controlling the maximum number of records to read.
///
/// If `max_read_records` is not set, the whole file is read to infer its field types.
///
/// Returns the inferred schema and the number of records used to infer it.
///
/// Records are parsed in batches of up to 1024, so if `max_read_records` is above 1024 and
/// not a multiple of it, up to 1023 records past the limit are parsed too. They don't affect
/// the schema or the returned count, but invalid JSON among them is still an error,
/// and `reader` is left positioned after them.
///
/// This function will not seek back to the start of the `reader`. The user has to manage the
/// original file's cursor. This function is useful when the `reader`'s cursor is not available
/// (does not implement [`Seek`]), such is the case for compressed streams decoders.
///
///
/// Note that JSON is not able to represent all Arrow data types exactly. So the inferred schema
/// might be different from the schema of the original data that was encoded as JSON. For example,
/// JSON does not have different integer types, so all integers are inferred as `Int64`. Another
/// example is binary data, which is encoded as a [Base16] string in JSON and therefore inferred
/// as String type by this function.
///
/// [Base16]: https://en.wikipedia.org/wiki/Base16#Base16
///
/// # Examples
/// ```
/// use std::fs::File;
/// use std::io::{BufReader, SeekFrom, Seek};
/// use flate2::read::GzDecoder;
/// use arrow_json::reader::infer_json_schema;
///
/// let mut file = File::open("test/data/mixed_arrays.json.gz").unwrap();
///
/// // file's cursor's offset at 0
/// let mut reader = BufReader::new(GzDecoder::new(&file));
/// let inferred_schema = infer_json_schema(&mut reader, None).unwrap();
/// // cursor's offset at end of file
///
/// // seek back to start so that the original file is usable again
/// file.seek(SeekFrom::Start(0)).unwrap();
/// ```
pub fn infer_json_schema<R: BufRead>(
    mut reader: R,
    max_read_records: Option<usize>,
) -> Result<(Schema, usize), ArrowError> {
    let mut decoder = SchemaDecoder::new(max_read_records)?;

    loop {
        let buf = reader.fill_buf()?;
        let read = buf.len();

        if read == 0 {
            break;
        }

        let decoded = decoder.decode(buf)?;
        reader.consume(decoded);

        if decoder.has_read_max_records() {
            break;
        }
    }

    decoder.finish()
}

/// Infer the fields of a JSON file by reading all items from the JSON Value Iterator.
///
/// The following type coercion logic is implemented:
/// * `Int64` and `Float64` are converted to `Float64`
/// * Lists and scalars are coerced to a list of a compatible scalar
/// * All other cases are coerced to `Utf8` (String)
///
/// Note that the above coercion logic is different from what Spark has, where it would default to
/// String type in case of List and Scalar values appeared in the same field.
///
/// The reason we diverge here is because we don't have utilities to deal with JSON data once it's
/// interpreted as Strings. We should match Spark's behavior once we added more JSON parsing
/// kernels in the future.
pub fn infer_json_schema_from_iterator<I, V>(value_iter: I) -> Result<Schema, ArrowError>
where
    I: Iterator<Item = Result<V, ArrowError>>,
    V: Borrow<Value>,
{
    value_iter
        .into_iter()
        .try_fold(InferTy::empty_object(), |ty, record| {
            let record = record?;
            if matches!(record.borrow(), Value::Null) {
                return Err(ArrowError::JsonError(
                    "expected an object, found null".into(),
                ));
            }
            infer_json_type(record.borrow(), ty)
        })?
        .into_schema()
}

struct SchemaDecoder {
    decoder: TapeDecoder,
    max_read_records: Option<usize>,
    record_count: usize,
    schema: InferTy,
}

impl SchemaDecoder {
    pub fn new(max_read_records: Option<usize>) -> Result<Self, ArrowError> {
        let decoder = TapeDecoder::new(TapeDecoderOptions {
            // Capped to `max_read_records` so that small limits are exact. The batch size
            // isn't reduced for the final batch, so larger limits can parse extra records,
            // which `infer_batch` then ignores.
            batch_size: 1024.min(max_read_records.unwrap_or(usize::MAX)),
            num_fields: 8,
            flatten_top_level_arrays: false,
            allow_non_finite_floats: false,
        })?;

        Ok(Self {
            decoder,
            max_read_records,
            record_count: 0,
            schema: InferTy::empty_object(),
        })
    }

    pub fn decode(&mut self, buf: &[u8]) -> Result<usize, ArrowError> {
        let read = self.decoder.decode(buf)?;
        if read != buf.len() {
            self.infer_batch()?;
        }
        Ok(read)
    }

    pub fn has_read_max_records(&self) -> bool {
        self.max_read_records
            .is_some_and(|max| self.record_count >= max)
    }

    pub fn finish(mut self) -> Result<(Schema, usize), ArrowError> {
        self.infer_batch()?;
        Ok((self.schema.into_schema()?, self.record_count))
    }

    fn infer_batch(&mut self) -> Result<(), ArrowError> {
        let tape = self.decoder.finish()?;

        let remaining_records = self
            .max_read_records
            .map_or(usize::MAX, |max| max - self.record_count);

        let records = tape
            .iter_rows()
            .map(|idx| TapeValue::new(&tape, idx))
            .take(remaining_records);

        for record in records {
            if record.get() == JsonType::Null {
                Err(ArrowError::JsonError(
                    "expected an object, found null".into(),
                ))?
            }
            self.schema = infer_json_type(record, self.schema.clone())?;
            self.record_count += 1;
        }

        self.decoder.clear();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::fs::File;
    use std::io::{BufReader, Cursor};
    use std::sync::Arc;

    use arrow_schema::{DataType, Field, Fields};
    use flate2::read::GzDecoder;

    #[test]
    fn test_json_infer_schema() {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", list_type_of(DataType::Float64), true),
            Field::new("c", list_type_of(DataType::Boolean), true),
            Field::new("d", list_type_of(DataType::Utf8), true),
        ]);

        let mut reader = BufReader::new(File::open("test/data/mixed_arrays.json").unwrap());
        let (inferred_schema, n_rows) = infer_json_schema_from_seekable(&mut reader, None).unwrap();

        assert_eq!(inferred_schema, schema);
        assert_eq!(n_rows, 4);

        let file = File::open("test/data/mixed_arrays.json.gz").unwrap();
        let mut reader = BufReader::new(GzDecoder::new(&file));
        let (inferred_schema, n_rows) = infer_json_schema(&mut reader, None).unwrap();

        assert_eq!(inferred_schema, schema);
        assert_eq!(n_rows, 4);
    }

    #[test]
    fn test_row_limit() {
        let mut reader = BufReader::new(File::open("test/data/basic.json").unwrap());

        let (_, n_rows) = infer_json_schema_from_seekable(&mut reader, None).unwrap();
        assert_eq!(n_rows, 12);

        let (_, n_rows) = infer_json_schema_from_seekable(&mut reader, Some(5)).unwrap();
        assert_eq!(n_rows, 5);
    }

    #[test]
    fn test_json_infer_schema_nested_structs() {
        let schema = Schema::new(vec![
            Field::new(
                "c1",
                DataType::Struct(Fields::from(vec![
                    Field::new("a", DataType::Boolean, true),
                    Field::new(
                        "b",
                        DataType::Struct(vec![Field::new("c", DataType::Utf8, true)].into()),
                        true,
                    ),
                ])),
                true,
            ),
            Field::new("c2", DataType::Int64, true),
            Field::new("c3", DataType::Utf8, true),
        ]);

        let inferred_schema = infer_json_schema_from_iterator(
            vec![
                Ok(serde_json::json!({"c1": {"a": true, "b": {"c": "text"}}, "c2": 1})),
                Ok(serde_json::json!({"c1": {"a": false, "b": null}, "c2": 0})),
                Ok(serde_json::json!({"c1": {"a": true, "b": {"c": "text"}}, "c3": "ok"})),
            ]
            .into_iter(),
        )
        .unwrap();

        assert_eq!(inferred_schema, schema);
    }

    #[test]
    fn test_json_infer_schema_struct_in_list() {
        let schema = Schema::new(vec![
            Field::new(
                "c1",
                list_type_of(DataType::Struct(Fields::from(vec![
                    Field::new("a", DataType::Utf8, true),
                    Field::new("b", DataType::Int64, true),
                    Field::new("c", DataType::Boolean, true),
                ]))),
                true,
            ),
            Field::new("c2", DataType::Float64, true),
            Field::new(
                "c3",
                // empty json array's inner types are inferred as null
                list_type_of(DataType::Null),
                true,
            ),
        ]);

        let inferred_schema = infer_json_schema_from_iterator(
            vec![
                Ok(serde_json::json!({
                    "c1": [{"a": "foo", "b": 100}], "c2": 1, "c3": [],
                })),
                Ok(serde_json::json!({
                    "c1": [{"a": "bar", "b": 2}, {"a": "foo", "c": true}], "c2": 0, "c3": [],
                })),
                Ok(serde_json::json!({"c1": [], "c2": 0.5, "c3": []})),
            ]
            .into_iter(),
        )
        .unwrap();

        assert_eq!(inferred_schema, schema);
    }

    #[test]
    fn test_json_infer_schema_nested_list() {
        let schema = Schema::new(vec![
            Field::new("c1", list_type_of(list_type_of(DataType::Utf8)), true),
            Field::new("c2", DataType::Float64, true),
        ]);

        let inferred_schema = infer_json_schema_from_iterator(
            vec![
                Ok(serde_json::json!({
                    "c1": [],
                    "c2": 12,
                })),
                Ok(serde_json::json!({
                    "c1": [["a", "b"], ["c"]],
                })),
                Ok(serde_json::json!({
                    "c1": [["foo"]],
                    "c2": 0.11,
                })),
            ]
            .into_iter(),
        )
        .unwrap();

        assert_eq!(inferred_schema, schema);
    }

    #[test]
    fn test_infer_json_schema_bigger_than_i64_max() {
        let bigger_than_i64_max = (i64::MAX as i128) + 1;
        let smaller_than_i64_min = (i64::MIN as i128) - 1;
        let json = format!(
            "{{ \"bigger_than_i64_max\": {bigger_than_i64_max}, \"smaller_than_i64_min\": {smaller_than_i64_min} }}",
        );
        let mut buf_reader = BufReader::new(json.as_bytes());
        let (inferred_schema, _) = infer_json_schema(&mut buf_reader, Some(1)).unwrap();
        let fields = inferred_schema.fields();

        let (_, big_field) = fields.find("bigger_than_i64_max").unwrap();
        assert_eq!(big_field.data_type(), &DataType::Float64);
        let (_, small_field) = fields.find("smaller_than_i64_min").unwrap();
        assert_eq!(small_field.data_type(), &DataType::Float64);
    }

    #[test]
    fn test_invalid_json_infer_schema() {
        let re = infer_json_schema_from_seekable(Cursor::new(b"}"), None);
        assert!(re.err().unwrap().to_string().contains("Json error:"));
    }

    #[test]
    fn test_null_field_inferred_as_null() {
        let data = r#"
            {"in":1,    "ni":null, "ns":null, "sn":"4",  "n":null, "an":[],   "na": null, "nas":null}
            {"in":null, "ni":2,    "ns":"3",  "sn":null, "n":null, "an":null, "na": [],   "nas":["8"]}
            {"in":1,    "ni":null, "ns":null, "sn":"4",  "n":null, "an":[],   "na": null, "nas":[]}
        "#;
        let (inferred_schema, _) =
            infer_json_schema_from_seekable(Cursor::new(data), None).expect("infer");
        let schema = Schema::new(vec![
            Field::new("in", DataType::Int64, true),
            Field::new("ni", DataType::Int64, true),
            Field::new("ns", DataType::Utf8, true),
            Field::new("sn", DataType::Utf8, true),
            Field::new("n", DataType::Null, true),
            Field::new("an", list_type_of(DataType::Null), true),
            Field::new("na", list_type_of(DataType::Null), true),
            Field::new("nas", list_type_of(DataType::Utf8), true),
        ]);
        assert_eq!(inferred_schema, schema);
    }

    #[test]
    fn test_infer_from_null_then_object() {
        let data = r#"
            {"obj":null}
            {"obj":{"foo":1}}
        "#;
        let (inferred_schema, _) =
            infer_json_schema_from_seekable(Cursor::new(data), None).expect("infer");
        let schema = Schema::new(vec![Field::new(
            "obj",
            DataType::Struct(std::iter::once(Field::new("foo", DataType::Int64, true)).collect()),
            true,
        )]);
        assert_eq!(inferred_schema, schema);
    }

    #[test]
    fn test_read_all_rows() {
        let mut data = "{}\n".repeat(2048);
        data.push_str("{\"late\":true}\n");
        let (schema, _) = infer_json_schema(Cursor::new(data), None).unwrap();
        assert_eq!(
            schema.field(0),
            &Field::new("late", DataType::Boolean, true)
        );
    }

    #[test]
    fn test_read_all_rows_chunk_boundary() {
        let mut data = "{\"a\":1}\n".repeat(1024);
        data.push_str("{\"late\":true}\n");
        let reader = BufReader::with_capacity(8192, Cursor::new(data));
        let (_schema, record_count) = infer_json_schema(reader, None).unwrap();
        assert_eq!(record_count, 1025); // Fail: only reads 1024, should read entire input
    }

    #[test]
    fn test_nested_list_and_scalar_coercion() {
        fn list_type_of(ty: DataType) -> DataType {
            DataType::List(Arc::new(Field::new_list_field(ty, true)))
        }
        let data = b"{\"a\": [[1]]}\n{\"a\": 2}\n";
        let (schema, _) = infer_json_schema(Cursor::new(data), None).unwrap();
        // Inferred as just Int64; interesting case, not sure whats correct
        assert_eq!(
            schema,
            Schema::new(vec![Field::new(
                "a",
                list_type_of(list_type_of(DataType::Int64)),
                true,
            )])
        );
    }

    #[test]
    fn test_empty_input() {
        let values = std::iter::empty::<Result<Value, ArrowError>>();
        let schema = infer_json_schema_from_iterator(values).unwrap();
        assert_eq!(schema, Schema::empty());
    }

    #[test]
    fn test_iterator_top_level_null_rejected() {
        let values = vec![Ok(Value::Null)];
        let err = infer_json_schema_from_iterator(values.into_iter()).unwrap_err();
        assert!(err.to_string().contains("Json error:"));
    }

    #[test]
    fn test_duplicate_fields() {
        let data = r#"{"a":1,"a":"value"}"#;
        let (schema, _) = infer_json_schema(Cursor::new(data), None).unwrap();
        assert_eq!(
            schema,
            Schema::new(vec![Field::new("a", DataType::Utf8, true)])
        );
    }

    #[test]
    fn test_duplicate_fields_overridden_conflict() {
        // Only the last occurrence of a key has to be compatible with previous records
        for (data, expected) in [
            ("{\"a\":1}\n{\"a\":{},\"a\":2}", Some(DataType::Int64)),
            ("{\"a\":1}\n{\"a\":\"x\",\"a\":2}", Some(DataType::Int64)),
            ("{\"a\":\"value\",\"a\":1}", Some(DataType::Int64)),
            ("{\"a\":1}\n{\"a\":2,\"a\":{}}", None),
        ] {
            let schema = infer_json_schema(Cursor::new(data), None).ok();
            let expected = expected.map(|ty| Schema::new(vec![Field::new("a", ty, true)]));
            assert_eq!(schema.map(|(schema, _)| schema), expected, "{data}");
        }
    }

    #[test]
    fn test_ignore_trailing_invalid() {
        let data = b"{\"a\":1}\nthis is not JSON\n";
        let (schema, record_count) = infer_json_schema(Cursor::new(data), Some(1)).unwrap();
        assert_eq!(record_count, 1);
        assert_eq!(schema.field(0), &Field::new("a", DataType::Int64, true));
    }

    /// Shorthand for building list data type of `ty`
    fn list_type_of(ty: DataType) -> DataType {
        DataType::List(Arc::new(Field::new_list_field(ty, true)))
    }
}
