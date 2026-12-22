// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use criterion::*;

use parquet_variant::{
    MetadataBuilder, ReadOnlyMetadataBuilder, Variant, VariantBuilder, VariantMetadata,
    WritableMetadataBuilder,
};
use rand::{
    RngExt, SeedableRng,
    distr::{Alphanumeric, uniform::SampleUniform},
    rngs::StdRng,
    seq::SliceRandom,
};
use std::{hint, ops::Range};

fn random<T: SampleUniform + PartialEq + PartialOrd>(rng: &mut StdRng, range: Range<T>) -> T {
    rng.random_range::<T, _>(range)
}

// generates a string with a 50/50 chance whether it's a short or a long string
fn random_string(rng: &mut StdRng) -> String {
    let len = rng.random_range::<usize, _>(1..128);

    rng.sample_iter(&Alphanumeric)
        .take(len)
        .map(char::from)
        .collect()
}

struct RandomStringGenerator {
    cursor: usize,
    table: Vec<String>,
}

impl RandomStringGenerator {
    pub fn new(rng: &mut StdRng, capacity: usize) -> Self {
        let table = (0..capacity)
            .map(|_| random_string(rng))
            .collect::<Vec<_>>();

        Self { cursor: 0, table }
    }

    pub fn next(&mut self) -> &str {
        let this = &self.table[self.cursor];

        self.cursor = (self.cursor + 1) % self.table.len();

        this
    }
}

// Creates an object with field names inserted in reverse lexicographical order
fn bench_object_field_names_reverse_order(c: &mut Criterion) {
    c.bench_function("bench_object_field_names_reverse_order", |b| {
        let mut rng = StdRng::seed_from_u64(42);
        let mut string_table = RandomStringGenerator::new(&mut rng, 117);
        b.iter(|| {
            let mut variant = VariantBuilder::new();
            let mut object_builder = variant.new_object();

            for i in 0..50_000 {
                object_builder.insert(format!("{}", 1000 - i).as_str(), string_table.next());
            }

            object_builder.finish();
            hint::black_box(variant.finish());
        })
    });
}

// Creates objects with a homogenous schema (same field names)
/*
    {
        name: String,
        age: i32,
        likes_cilantro: bool,
        comments: Long string
        dishes: Vec<String>
    }
*/
fn bench_object_same_schema(c: &mut Criterion) {
    let mut rng = StdRng::seed_from_u64(42);
    let mut string_table = RandomStringGenerator::new(&mut rng, 117);

    c.bench_function("bench_object_same_schema", |b| {
        b.iter(|| {
            for _ in 0..25_000 {
                let mut variant = VariantBuilder::new();
                let mut object_builder = variant.new_object();
                object_builder.insert("name", string_table.next());
                object_builder.insert("age", random::<u32>(&mut rng, 18..100) as i32);
                object_builder.insert("likes_cilantro", rng.random_bool(0.5));
                object_builder.insert("comments", string_table.next());

                let mut inner_list_builder = object_builder.new_list("dishes");
                inner_list_builder.append_value(string_table.next());
                inner_list_builder.append_value(string_table.next());
                inner_list_builder.append_value(string_table.next());

                inner_list_builder.finish();
                object_builder.finish();

                hint::black_box(variant.finish());
            }
        })
    });
}

// Creates a list of objects with the same schema (same field names)
/*
    {
        name: String,
        age: i32,
        likes_cilantro: bool,
        comments: Long string
        dishes: Vec<String>
    }
*/
fn bench_object_list_same_schema(c: &mut Criterion) {
    c.bench_function("bench_object_list_same_schema", |b| {
        let mut rng = StdRng::seed_from_u64(42);
        let mut string_table = RandomStringGenerator::new(&mut rng, 101);

        b.iter(|| {
            let mut variant = VariantBuilder::new();

            let mut list_builder = variant.new_list();

            for _ in 0..25_000 {
                let mut object_builder = list_builder.new_object();
                object_builder.insert("name", string_table.next());
                object_builder.insert("age", random::<u32>(&mut rng, 18..100) as i32);
                object_builder.insert("likes_cilantro", rng.random_bool(0.5));
                object_builder.insert("comments", string_table.next());

                let mut list_builder = object_builder.new_list("dishes");
                list_builder.append_value(string_table.next());
                list_builder.append_value(string_table.next());
                list_builder.append_value(string_table.next());

                list_builder.finish();
                object_builder.finish();
            }

            list_builder.finish();
            hint::black_box(variant.finish());
        })
    });
}

// Creates variant objects with an undefined schema (random field names)
// values are randomly generated, with an equal distribution to whether it's a String, Object, or List
fn bench_object_unknown_schema(c: &mut Criterion) {
    c.bench_function("bench_object_unknown_schema", |b| {
        let mut rng = StdRng::seed_from_u64(42);
        let mut string_table = RandomStringGenerator::new(&mut rng, 1001);

        b.iter(|| {
            for _ in 0..200 {
                let mut variant = VariantBuilder::new();
                let mut object_builder = variant.new_object();

                for _num_fields in 0..random::<u8>(&mut rng, 0..100) {
                    if rng.random_bool(0.33) {
                        let key = string_table.next();
                        object_builder.insert(key, key);
                        continue;
                    }

                    if rng.random_bool(0.5) {
                        let mut inner_object_builder = object_builder.new_object("rand_object");

                        for _num_fields in 0..random::<u8>(&mut rng, 0..25) {
                            let key = string_table.next();
                            inner_object_builder.insert(key, key);
                        }
                        inner_object_builder.finish();

                        continue;
                    }

                    let mut inner_list_builder = object_builder.new_list("rand_list");

                    for _num_elements in 0..random::<u8>(&mut rng, 0..25) {
                        inner_list_builder.append_value(string_table.next());
                    }

                    inner_list_builder.finish();
                }
                object_builder.finish();
                hint::black_box(variant.finish());
            }
        })
    });
}

// Creates a list of variant objects with an undefined schema (random field names)
// values are randomly generated, with an equal distribution to whether it's a String, Object, or List
fn bench_object_list_unknown_schema(c: &mut Criterion) {
    c.bench_function("bench_object_list_unknown_schema", |b| {
        let mut rng = StdRng::seed_from_u64(42);
        let mut string_table = RandomStringGenerator::new(&mut rng, 1001);

        b.iter(|| {
            let mut rng = StdRng::seed_from_u64(42);

            let mut variant = VariantBuilder::new();

            let mut list_builder = variant.new_list();

            for _ in 0..200 {
                let mut object_builder = list_builder.new_object();

                for _num_fields in 0..random::<u8>(&mut rng, 0..100) {
                    let key = string_table.next();

                    if rng.random_bool(0.33) {
                        object_builder.insert(key, key);
                        continue;
                    }

                    if rng.random_bool(0.5) {
                        let mut inner_object_builder = object_builder.new_object("rand_object");

                        for _num_fields in 0..random::<u8>(&mut rng, 0..25) {
                            let key = string_table.next();
                            inner_object_builder.insert(key, key);
                        }
                        inner_object_builder.finish();

                        continue;
                    }

                    let mut inner_list_builder = object_builder.new_list("rand_list");

                    for _num_elements in 0..random::<u8>(&mut rng, 0..25) {
                        inner_list_builder.append_value(key);
                    }

                    inner_list_builder.finish();
                }
                object_builder.finish();
            }

            list_builder.finish();
            hint::black_box(variant.finish());
        })
    });
}

// Creates objects with a partially homogenous schema (same field names)
/*
    {
        "id": &[u8],        // Following are common across all objects
        "span_id: &[u8],
        "created": u32,
        "ended": u32,
        "span_name": String,

        "attributes": {
            // following fields are randomized
        }
    }
*/
fn bench_object_partially_same_schema(c: &mut Criterion) {
    c.bench_function("bench_object_partially_same_schema", |b| {
        let mut rng = StdRng::seed_from_u64(42);
        let mut string_table = RandomStringGenerator::new(&mut rng, 117);

        b.iter(|| {
            let mut rng = StdRng::seed_from_u64(42);

            for _ in 0..200 {
                let mut variant = VariantBuilder::new();
                let mut object_builder = variant.new_object();

                object_builder.insert(
                    "id",
                    random::<i128>(&mut rng, 0..i128::MAX)
                        .to_le_bytes()
                        .as_slice(),
                );

                object_builder.insert(
                    "span_id",
                    random::<i128>(&mut rng, 0..i128::MAX)
                        .to_le_bytes()
                        .as_slice(),
                );

                object_builder.insert("created", random::<u32>(&mut rng, 0..u32::MAX) as i32);
                object_builder.insert("ended", random::<u32>(&mut rng, 0..u32::MAX) as i32);
                object_builder.insert("span_name", string_table.next());

                {
                    let mut inner_object_builder = object_builder.new_object("attributes");

                    for _num_fields in 0..random::<u8>(&mut rng, 0..100) {
                        let key = string_table.next();
                        inner_object_builder.insert(key, key);
                    }
                    inner_object_builder.finish();
                }

                object_builder.finish();
                hint::black_box(variant.finish());
            }
        })
    });
}

// Creates a list of variant objects with a partially homogenous schema (similar field names)
/*
    {
        "id": &[u8],        // Following are common across all objects
        "span_id: &[u8],
        "created": u32,
        "ended": u32,
        "span_name": String,

        "attributees": {
            // following fields are randomized
        }
    }
*/
fn bench_object_list_partially_same_schema(c: &mut Criterion) {
    c.bench_function("bench_object_list_partially_same_schema", |b| {
        let mut rng = StdRng::seed_from_u64(42);
        let mut string_table = RandomStringGenerator::new(&mut rng, 117);

        b.iter(|| {
            let mut variant = VariantBuilder::new();

            let mut list_builder = variant.new_list();

            for _ in 0..100 {
                let mut object_builder = list_builder.new_object();

                object_builder.insert(
                    "id",
                    random::<i128>(&mut rng, 0..i128::MAX)
                        .to_le_bytes()
                        .as_slice(),
                );

                object_builder.insert(
                    "span_id",
                    random::<i128>(&mut rng, 0..i128::MAX)
                        .to_le_bytes()
                        .as_slice(),
                );

                object_builder.insert("created", random::<u32>(&mut rng, 0..u32::MAX) as i32);
                object_builder.insert("ended", random::<u32>(&mut rng, 0..u32::MAX) as i32);
                object_builder.insert("span_name", string_table.next());

                {
                    let mut inner_object_builder = object_builder.new_object("attributes");

                    for _num_fields in 0..random::<u8>(&mut rng, 0..100) {
                        let key = string_table.next();
                        inner_object_builder.insert(key, key);
                    }
                    inner_object_builder.finish();
                }

                object_builder.finish();
            }

            list_builder.finish();
            hint::black_box(variant.finish());
        })
    });
}

// Benchmark validation performance
fn bench_validation_validated_vs_unvalidated(c: &mut Criterion) {
    let mut rng = StdRng::seed_from_u64(42);
    let mut string_table = RandomStringGenerator::new(&mut rng, 117);

    // Pre-generate test data
    let mut test_data = Vec::new();
    for _ in 0..100 {
        let mut builder = VariantBuilder::new();
        let mut obj = builder.new_object();
        obj.insert("field1", string_table.next());
        obj.insert("field2", rng.random::<i32>());
        obj.insert("field3", rng.random::<bool>());

        let mut list = obj.new_list("field4");
        for _ in 0..10 {
            list.append_value(rng.random::<i32>());
        }
        list.finish();

        obj.finish();
        test_data.push(builder.finish());
    }

    let mut group = c.benchmark_group("validation");

    group.bench_function("validated_construction", |b| {
        b.iter(|| {
            for (metadata, value) in &test_data {
                let variant = Variant::try_new(metadata, value).unwrap();
                hint::black_box(variant);
            }
        })
    });

    group.bench_function("unvalidated_construction", |b| {
        b.iter(|| {
            for (metadata, value) in &test_data {
                let variant = Variant::new(metadata, value);
                hint::black_box(variant);
            }
        })
    });

    group.bench_function("validation_cost", |b| {
        // Create unvalidated variants first
        let unvalidated: Vec<_> = test_data
            .iter()
            .map(|(metadata, value)| Variant::new(metadata, value))
            .collect();

        b.iter(|| {
            for variant in &unvalidated {
                let validated = variant.clone().with_full_validation().unwrap();
                hint::black_box(validated);
            }
        })
    });

    group.finish();
}

// Benchmark iteration performance on validated vs unvalidated variants
fn bench_iteration_performance(c: &mut Criterion) {
    let mut rng = StdRng::seed_from_u64(42);

    // Create a complex nested structure
    let mut builder = VariantBuilder::new();
    let mut list = builder.new_list();

    for i in 0..1000 {
        let mut obj = list.new_object();
        obj.insert(&format!("field_{i}"), rng.random::<i32>());
        obj.insert("nested_data", format!("data_{i}").as_str());
        obj.finish();
    }
    list.finish();

    let (metadata, value) = builder.finish();
    let validated = Variant::try_new(&metadata, &value).unwrap();
    let unvalidated = Variant::new(&metadata, &value);

    let mut group = c.benchmark_group("iteration");

    group.bench_function("validated_iteration", |b| {
        b.iter(|| {
            if let Some(list) = validated.as_list() {
                for item in list.iter() {
                    hint::black_box(item);
                }
            }
        })
    });

    group.bench_function("unvalidated_fallible_iteration", |b| {
        b.iter(|| {
            if let Some(list) = unvalidated.as_list() {
                for item in list.iter_try().flatten() {
                    hint::black_box(item);
                }
            }
        })
    });

    group.finish();
}

fn bench_extend_metadata_builder(c: &mut Criterion) {
    let list = (0..400_000).map(|i| format!("id_{i}")).collect::<Vec<_>>();

    c.bench_function("bench_extend_metadata_builder", |b| {
        b.iter(|| {
            std::hint::black_box(
                VariantBuilder::new().with_field_names(list.iter().map(|s| s.as_str())),
            );
        })
    });
}

fn bench_writable_metadata(c: &mut Criterion) {
    let mut group = c.benchmark_group("writable_metadata");
    for n in [16, 1600] {
        let names: Vec<_> = (0..n).map(|i| format!("property_key_{i:04}")).collect();
        let mut existing = WritableMetadataBuilder::from_iter(&names);
        group.throughput(Throughput::Elements(n as u64));
        group.bench_function(BenchmarkId::new("existing", n), |b| {
            b.iter(|| {
                for name in &names {
                    hint::black_box(existing.upsert_field_name(hint::black_box(name)));
                }
            })
        });

        let unique: Vec<_> = names.iter().collect();
        let mixed: Vec<_> = names.iter().take(n / 2).cycle().take(n).collect();
        let mut shuffled = mixed.clone();
        shuffled.shuffle(&mut StdRng::seed_from_u64(42));
        for (case, keys, rows) in [
            ("mixed", &mixed, 1),
            ("shuffled", &shuffled, 1),
            ("unique", &unique, 1),
            ("finish_rows", &unique, 8),
        ] {
            group.throughput(Throughput::Elements((n * rows) as u64));
            group.bench_function(BenchmarkId::new(case, n), |b| {
                b.iter(|| {
                    let mut builder = WritableMetadataBuilder::default();
                    for _ in 0..rows {
                        for name in keys {
                            hint::black_box(builder.upsert_field_name(hint::black_box(name)));
                        }
                        hint::black_box(builder.finish());
                    }
                    hint::black_box(builder.into_inner())
                })
            });
        }
    }

    let wide: Vec<_> = (0..1600).map(|i| format!("property_key_{i:04}")).collect();
    group.throughput(Throughput::Elements(16 * 8));
    group.bench_function("after_wide_row", |b| {
        b.iter_batched(
            || {
                let mut builder = WritableMetadataBuilder::from_iter(&wide);
                builder.finish();
                builder
            },
            |mut builder| {
                for _ in 0..8 {
                    for name in &wide[..16] {
                        hint::black_box(builder.upsert_field_name(hint::black_box(name)));
                    }
                    hint::black_box(builder.finish());
                }
                hint::black_box(builder)
            },
            BatchSize::PerIteration,
        )
    });
    group.finish();
}

fn bench_read_only_metadata(c: &mut Criterion) {
    let mut group = c.benchmark_group("read_only_metadata");
    for n in [16, 64, 256, 1024] {
        let mut names: Vec<_> = (0..n).map(|i| format!("field_{i:04}")).collect();
        let mut dictionary = WritableMetadataBuilder::from_iter(names.iter().rev());
        dictionary.finish();
        let bytes = dictionary.into_inner();
        let metadata = VariantMetadata::try_new(&bytes).unwrap();

        let mut bench = |case: &str, keys: &[String]| {
            group.bench_function(BenchmarkId::new(case, n), |b| {
                b.iter(|| {
                    let mut builder = ReadOnlyMetadataBuilder::new(&metadata);
                    for name in keys {
                        hint::black_box(builder.try_upsert_field_name(name).unwrap());
                    }
                })
            });
        };
        bench("last", &names[..1]);
        bench("last_six", &names[..6]);
        bench("all", &names);
        names.shuffle(&mut StdRng::seed_from_u64(42));
        bench("shuffled", &names);
    }
    group.finish();
}

fn bench_object_insert_unique_fields(c: &mut Criterion) {
    let keys: Vec<_> = (0..128).map(|index| format!("field_{index}")).collect();
    let mut group = c.benchmark_group("object_insert_unique_fields");
    group.throughput(Throughput::Elements(keys.len() as u64));

    for validate_unique_fields in [false, true] {
        let name = if validate_unique_fields {
            "validated"
        } else {
            "unvalidated"
        };
        group.bench_function(name, |b| {
            b.iter(|| {
                let mut builder =
                    VariantBuilder::new().with_validate_unique_fields(validate_unique_fields);
                let mut object = builder.new_object();
                for key in &keys {
                    object.insert(hint::black_box(key), hint::black_box(42_i32));
                }
                object.finish();
                hint::black_box(builder.finish());
            });
        });
    }
    group.finish();
}

criterion_group!(
    benches,
    bench_object_field_names_reverse_order,
    bench_object_same_schema,
    bench_object_list_same_schema,
    bench_object_unknown_schema,
    bench_object_list_unknown_schema,
    bench_object_partially_same_schema,
    bench_object_list_partially_same_schema,
    bench_validation_validated_vs_unvalidated,
    bench_iteration_performance,
    bench_extend_metadata_builder,
    bench_writable_metadata,
    bench_read_only_metadata,
    bench_object_insert_unique_fields
);

criterion_main!(benches);
