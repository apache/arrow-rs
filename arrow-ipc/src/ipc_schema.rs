// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`IpcSchema`]: an Arrow [`Schema`](arrow_schema::Schema) together with the IPC dictionary IDs of its fields

use std::sync::Arc;

use arrow_schema::{ArrowError, DataType, Field, Fields, SchemaRef};

/// An Arrow [`Schema`](arrow_schema::Schema) together with the dictionary IDs assigned to its
/// dictionary-encoded fields by an IPC schema message.
///
/// In the Arrow IPC format, every dictionary-encoded field carries a
/// dictionary ID, and dictionary batches refer to their field by that ID.
/// The IDs are a property of the IPC encoding, not of the logical schema, so
/// they are kept here instead of on [`Field`].
///
/// The IDs are stored in a tree with the same shape as the schema, so nested
/// fields (for example a dictionary inside a struct, or inside the values of
/// another dictionary) get their own ID, and several fields can share one ID.
#[derive(Debug, Clone, PartialEq)]
pub struct IpcSchema {
    pub(crate) schema: SchemaRef,
    pub(crate) dict_ids: Arc<[DictIdNode]>,
}

impl IpcSchema {
    /// Reads the schema and its dictionary IDs from an IPC schema message.
    pub fn try_from_fb(fb: crate::Schema) -> Result<Self, ArrowError> {
        let schema = crate::convert::try_fb_to_schema(fb)?;
        let dict_ids = match fb.fields() {
            Some(fields) => fields.iter().map(DictIdNode::from_fb).collect(),
            None => Arc::from([]),
        };
        Ok(Self {
            schema: Arc::new(schema),
            dict_ids,
        })
    }

    /// Builds an [`IpcSchema`] from the deprecated [`Field::dict_id`] values
    /// stored on `schema`.
    ///
    /// This is how the APIs that only take a [`Schema`](arrow_schema::Schema) find dictionary IDs.
    pub(crate) fn from_schema_dict_ids(schema: SchemaRef) -> Self {
        let dict_ids = DictIdNode::from_fields(schema.fields());
        Self { schema, dict_ids }
    }

    /// The Arrow schema
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Dictionary ID trees, one per top-level field
    pub(crate) fn dict_ids(&self) -> &Arc<[DictIdNode]> {
        &self.dict_ids
    }

    /// Returns the first field, in depth-first order, that uses dictionary
    /// `id`, together with its node in the ID tree.
    pub(crate) fn field_with_dict_id(&self, id: i64) -> Option<(&Field, &DictIdNode)> {
        find_in_fields(self.schema.fields(), &self.dict_ids, id)
    }
}

/// The dictionary ID of one field and the IDs of its children.
///
/// `children` follow [`child_fields`]: for a dictionary field they are the
/// children of its value type, matching the IPC flatbuffer layout.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct DictIdNode {
    pub(crate) dict_id: Option<i64>,
    pub(crate) children: Vec<DictIdNode>,
}

static EMPTY_NODE: DictIdNode = DictIdNode {
    dict_id: None,
    children: Vec::new(),
};

impl DictIdNode {
    /// The node at index `i` of `nodes`, or an empty node when there is none
    pub(crate) fn nth(nodes: &[DictIdNode], i: usize) -> &DictIdNode {
        nodes.get(i).unwrap_or(&EMPTY_NODE)
    }

    /// The node for child `i`, or an empty node when there is none
    pub(crate) fn child(&self, i: usize) -> &DictIdNode {
        self.children.get(i).unwrap_or(&EMPTY_NODE)
    }

    fn from_fb(field: crate::Field) -> Self {
        Self {
            dict_id: field.dictionary().map(|d| d.id()),
            children: field
                .children()
                .map(|c| c.iter().map(Self::from_fb).collect())
                .unwrap_or_default(),
        }
    }

    fn from_fields(fields: &Fields) -> Arc<[Self]> {
        fields.iter().map(|f| Self::from_field(f)).collect()
    }

    fn from_field(field: &Field) -> Self {
        let dict_id = match field.data_type() {
            #[expect(deprecated)]
            DataType::Dictionary(_, _) => field.dict_id(),
            _ => None,
        };
        Self {
            dict_id,
            children: child_fields(field.data_type())
                .into_iter()
                .map(Self::from_field)
                .collect(),
        }
    }
}

/// The child fields of `data_type`, in IPC order.
///
/// For a dictionary these are the children of its value type, because the
/// IPC format describes a dictionary field by its value type.
pub(crate) fn child_fields(data_type: &DataType) -> Vec<&Field> {
    match data_type {
        DataType::Struct(fields) => fields.iter().map(|f| f.as_ref()).collect(),
        DataType::Union(fields, _) => fields.iter().map(|(_, f)| f.as_ref()).collect(),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => vec![f.as_ref()],
        DataType::RunEndEncoded(run_ends, values) => vec![run_ends.as_ref(), values.as_ref()],
        DataType::Dictionary(_, value_type) => child_fields(value_type),
        _ => vec![],
    }
}

fn find_in_fields<'a>(
    fields: &'a Fields,
    nodes: &'a [DictIdNode],
    id: i64,
) -> Option<(&'a Field, &'a DictIdNode)> {
    fields
        .iter()
        .enumerate()
        .find_map(|(i, f)| find_in_field(f, nodes.get(i).unwrap_or(&EMPTY_NODE), id))
}

fn find_in_field<'a>(
    field: &'a Field,
    node: &'a DictIdNode,
    id: i64,
) -> Option<(&'a Field, &'a DictIdNode)> {
    if node.dict_id == Some(id) && matches!(field.data_type(), DataType::Dictionary(_, _)) {
        return Some((field, node));
    }
    child_fields(field.data_type())
        .into_iter()
        .enumerate()
        .find_map(|(i, f)| find_in_field(f, node.child(i), id))
}

#[cfg(test)]
mod tests {
    use arrow_schema::{Schema, UnionFields, UnionMode};

    use super::*;
    use crate::convert::IpcSchemaEncoder;
    use crate::root_as_schema;
    use crate::writer::DictionaryTracker;

    fn node(dict_id: Option<i64>, children: Vec<DictIdNode>) -> DictIdNode {
        DictIdNode { dict_id, children }
    }

    /// Encodes `schema` as an IPC schema message and reads it back
    fn roundtrip(schema: &Schema) -> IpcSchema {
        let mut tracker = DictionaryTracker::new(false);
        let fbb = IpcSchemaEncoder::new()
            .with_dictionary_tracker(&mut tracker)
            .schema_to_fb(schema);
        IpcSchema::try_from_fb(root_as_schema(fbb.finished_data()).unwrap()).unwrap()
    }

    #[test]
    fn test_try_from_fb_nested_dict_ids() {
        let item = |name: &str| {
            Arc::new(Field::new_dictionary(
                name,
                DataType::Int32,
                DataType::Utf8,
                true,
            ))
        };
        let schema = Schema::new(vec![
            Field::new("plain", DataType::Int32, true),
            Field::new_struct("struct", vec![item("struct.a"), item("struct.b")], true),
            Field::new(
                "union",
                DataType::Union(
                    UnionFields::try_new(vec![3, 7], vec![item("union.a"), item("union.b")])
                        .unwrap(),
                    UnionMode::Sparse,
                ),
                true,
            ),
            Field::new("list", DataType::List(item("list.item")), true),
            Field::new("large", DataType::LargeList(item("large.item")), true),
            Field::new("view", DataType::ListView(item("view.item")), true),
            Field::new(
                "large_view",
                DataType::LargeListView(item("large_view.item")),
                true,
            ),
            Field::new(
                "fixed",
                DataType::FixedSizeList(item("fixed.item"), 2),
                true,
            ),
            Field::new_map("map", "entries", item("key"), item("value"), false, true),
            Field::new(
                "ree",
                DataType::RunEndEncoded(
                    Arc::new(Field::new("run_ends", DataType::Int32, false)),
                    item("ree.values"),
                ),
                true,
            ),
            Field::new_dictionary(
                "outer",
                DataType::Int32,
                DataType::List(item("inner")),
                true,
            ),
        ]);

        let ipc_schema = roundtrip(&schema);
        assert_eq!(ipc_schema.schema().as_ref(), &schema);

        // The writer numbers dictionaries in depth-first order, children first
        let leaf = |id: i64| node(Some(id), vec![]);
        let expected = [
            node(None, vec![]),
            node(None, vec![leaf(0), leaf(1)]),
            node(None, vec![leaf(2), leaf(3)]),
            node(None, vec![leaf(4)]),
            node(None, vec![leaf(5)]),
            node(None, vec![leaf(6)]),
            node(None, vec![leaf(7)]),
            node(None, vec![leaf(8)]),
            node(None, vec![node(None, vec![leaf(9), leaf(10)])]),
            node(None, vec![node(None, vec![]), leaf(11)]),
            node(Some(13), vec![leaf(12)]),
        ];
        assert_eq!(ipc_schema.dict_ids().as_ref(), &expected);

        let names = [
            "struct.a",
            "struct.b",
            "union.a",
            "union.b",
            "list.item",
            "large.item",
            "view.item",
            "large_view.item",
            "fixed.item",
            "key",
            "value",
            "ree.values",
            "inner",
            "outer",
        ];
        for (id, name) in names.iter().enumerate() {
            let (field, found) = ipc_schema.field_with_dict_id(id as i64).unwrap();
            assert_eq!(field.name(), name);
            assert_eq!(found.dict_id, Some(id as i64));
        }
    }

    #[test]
    fn test_missing_dict_ids() {
        let dict = Field::new_dictionary("dict", DataType::Int32, DataType::Utf8, true);
        let schema = Schema::new(vec![Field::new_struct("struct", vec![dict], true)]);
        let ipc_schema = roundtrip(&schema);
        assert!(ipc_schema.field_with_dict_id(0).is_some());
        assert!(ipc_schema.field_with_dict_id(1).is_none());

        // Fields without a node have no id, at the top level and when nested
        for dict_ids in [vec![], vec![node(None, vec![])]] {
            let ipc_schema = IpcSchema {
                dict_ids: Arc::from(dict_ids),
                ..ipc_schema.clone()
            };
            assert!(ipc_schema.field_with_dict_id(0).is_none());
        }
        assert_eq!(DictIdNode::nth(&[], 0), &EMPTY_NODE);
    }

    #[test]
    #[expect(deprecated)]
    fn test_field_with_dict_id_matches_fields_with_dict_id() {
        let dict = |name: &str, id: i64| {
            let data_type =
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
            Arc::new(Field::new_dict(name, data_type, true, id, false))
        };
        let dict_of_list_of_dict = |name: &str, outer_id: i64, inner_id: i64| {
            let inner = DataType::List(dict("inner", inner_id));
            let data_type = DataType::Dictionary(Box::new(DataType::Int32), Box::new(inner));
            Field::new_dict(name, data_type, true, outer_id, false)
        };
        // Duplicate IDs check that the first match in pre-order wins.
        let schema = Schema::new(vec![
            // dict_id is ignored on non-dictionary fields.
            Field::new_dict("not_a_dictionary", DataType::Utf8, true, 3, false),
            Field::new_struct(
                "struct",
                vec![dict("struct.a", 1), dict("struct.b", 2)],
                true,
            ),
            Field::new(
                "union",
                DataType::Union(
                    UnionFields::try_new(vec![0, 1], vec![dict("union.a", 3), dict("union.b", 1)])
                        .unwrap(),
                    UnionMode::Dense,
                ),
                true,
            ),
            Field::new("list", DataType::List(dict("list.item", 4)), true),
            Field::new_map(
                "map",
                "entries",
                dict("key", 5),
                dict("value", 2),
                false,
                true,
            ),
            Field::new(
                "ree",
                DataType::RunEndEncoded(
                    Arc::new(Field::new("run_ends", DataType::Int32, false)),
                    dict("ree.values", 6),
                ),
                true,
            ),
            dict_of_list_of_dict("dict_of_list_of_dict", 7, 8),
            dict_of_list_of_dict("same_outer_and_inner_id", 9, 9),
        ]);

        let ipc_schema = IpcSchema::from_schema_dict_ids(Arc::new(schema.clone()));
        for id in -1..=10 {
            let expected = schema.fields_with_dict_id(id).first().map(|f| f.name());
            let actual = ipc_schema.field_with_dict_id(id).map(|(f, _)| f.name());
            assert_eq!(actual, expected, "dictionary id {id}");
        }
    }
}
