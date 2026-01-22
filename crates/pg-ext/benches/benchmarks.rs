//! Benchmarks for pg-ext operations vs Redis.
//!
//! Run with: `cargo bench`
//!
//! Note: These benchmarks require running PostgreSQL and Redis instances.
//! Set DATABASE_URL and REDIS_URL environment variables if strict defaults don't match.

use std::{env, sync::Arc};

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use pg_ext::{PgExt, PgExtConfig, StorageMode};
use redis::AsyncCommands;
use tokio::runtime::Runtime;

async fn get_pg_client(unlogged: bool) -> Arc<PgExt> {
    let db_url = env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:postgres@localhost:5432/postgres".to_string());

    let config = PgExtConfig {
        database_url: db_url,
        storage_mode: if unlogged {
            StorageMode::Unlogged
        } else {
            StorageMode::Logged
        },
        ..Default::default()
    };

    let client = PgExt::new(config)
        .await
        .expect("Failed to create PgExt client");
    Arc::new(client)
}

async fn get_redis_client() -> redis::aio::MultiplexedConnection {
    let redis_url = env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379/".to_string());
    let client = redis::Client::open(redis_url).expect("Invalid Redis URL");
    client
        .get_multiplexed_async_connection()
        .await
        .expect("Failed to connect to Redis")
}

fn bench_kv_set(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let pg = rt.block_on(get_pg_client(true));
    let redis = rt.block_on(get_redis_client());

    let mut group = c.benchmark_group("kv_set");
    group.throughput(Throughput::Elements(1));

    group.bench_function("pg_ext(unlogged)", |b| {
        let pg = pg.clone();
        b.to_async(&rt).iter(|| {
            let pg = pg.clone();
            async move {
                pg.set("bench_set", "value").await.unwrap();
            }
        })
    });

    group.bench_function("redis", |b| {
        let redis = redis.clone();
        b.to_async(&rt).iter(|| {
            let mut redis = redis.clone();
            async move {
                let _: () = redis.set("bench_set", "value").await.unwrap();
            }
        })
    });

    group.finish();
}

fn bench_kv_get(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let pg = rt.block_on(get_pg_client(true));
    let mut redis = rt.block_on(get_redis_client());

    // Pre-populate
    rt.block_on(async {
        pg.set("bench_get", "value").await.unwrap();
        let _: () = redis.set("bench_get", "value").await.unwrap();
    });
    // Create new conn for bench to avoid shared mutable state issues if any
    let redis_bench = redis.clone();

    let mut group = c.benchmark_group("kv_get");
    group.throughput(Throughput::Elements(1));

    group.bench_function("pg_ext(unlogged)", |b| {
        let pg = pg.clone();
        b.to_async(&rt).iter(|| {
            let pg = pg.clone();
            async move {
                pg.get::<String>("bench_get").await.unwrap();
            }
        })
    });

    group.bench_function("redis", |b| {
        let redis = redis_bench.clone();
        b.to_async(&rt).iter(|| {
            let mut redis = redis.clone();
            async move {
                let _: String = redis.get("bench_get").await.unwrap();
            }
        })
    });

    group.finish();
}

fn bench_kv_incr(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let pg = rt.block_on(get_pg_client(true));
    let mut redis = rt.block_on(get_redis_client());

    // Pre-populate
    rt.block_on(async {
        pg.set("bench_incr", "0").await.unwrap();
        let _: () = redis.set("bench_incr", "0").await.unwrap();
    });
    let redis_bench = redis.clone();

    let mut group = c.benchmark_group("kv_incr");
    group.throughput(Throughput::Elements(1));

    group.bench_function("pg_ext(unlogged)", |b| {
        let pg = pg.clone();
        b.to_async(&rt).iter(|| {
            let pg = pg.clone();
            async move {
                pg.incr("bench_incr").await.unwrap();
            }
        })
    });

    group.bench_function("redis", |b| {
        let redis = redis_bench.clone();
        b.to_async(&rt).iter(|| {
            let mut redis = redis.clone();
            async move {
                let _: i64 = redis.incr("bench_incr", 1).await.unwrap();
            }
        })
    });

    group.finish();
}

fn bench_kv_mset(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let pg = rt.block_on(get_pg_client(true));
    let redis = rt.block_on(get_redis_client());

    let mut group = c.benchmark_group("kv_mset_10");
    group.throughput(Throughput::Elements(10));

    let keys: Vec<String> = (0..10).map(|i| format!("bench_mset_{}", i)).collect();
    let values: Vec<String> = (0..10).map(|i| format!("val_{}", i)).collect();
    let items: Vec<(String, String)> = keys.iter().cloned().zip(values.iter().cloned()).collect();

    // Prepare items for pg-ext: &[(&str, V)]
    // V is String which works. we need Vec<(&str, &str)> or Vec<(&str, String)>
    let pg_items: Vec<(&str, &str)> = items
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();

    let redis_items: Vec<(&str, &str)> = items
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();

    group.bench_function("pg_ext(unlogged)", |b| {
        let pg = pg.clone();
        let pg_items = pg_items.clone();
        b.to_async(&rt).iter(|| {
            let pg = pg.clone();
            let pg_items = pg_items.clone();
            async move {
                pg.mset(&pg_items).await.unwrap();
            }
        })
    });

    group.bench_function("redis", |b| {
        let redis = redis.clone();
        let redis_items = redis_items.clone();
        b.to_async(&rt).iter(|| {
            let mut redis = redis.clone();
            let redis_items = redis_items.clone();
            async move {
                let _: () = redis.mset(&redis_items).await.unwrap();
            }
        })
    });

    group.finish();
}

fn bench_kv_mget(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let pg = rt.block_on(get_pg_client(true));
    let mut redis = rt.block_on(get_redis_client());

    let keys: Vec<String> = (0..10).map(|i| format!("bench_mget_{}", i)).collect();
    // Pre-populate
    rt.block_on(async {
        let items: Vec<(String, String)> = keys
            .iter()
            .map(|k| (k.clone(), "val".to_string()))
            .collect();

        let pg_items: Vec<(&str, &str)> = items
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        pg.mset(&pg_items).await.unwrap();

        let redis_items: Vec<(&str, &str)> = items
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        let _: () = redis.mset(&redis_items).await.unwrap();
    });
    let redis_bench = redis.clone();

    let mut group = c.benchmark_group("kv_mget_10");
    group.throughput(Throughput::Elements(10));

    // pg-ext keys: &[K]
    let pg_keys: Vec<&str> = keys.iter().map(|s| s.as_str()).collect();

    group.bench_function("pg_ext(unlogged)", |b| {
        let pg = pg.clone();
        let pg_keys = pg_keys.clone();
        b.to_async(&rt).iter(|| {
            let pg = pg.clone();
            let pg_keys = pg_keys.clone();
            async move {
                pg.mget::<String>(&pg_keys).await.unwrap();
            }
        })
    });

    group.bench_function("redis", |b| {
        let redis = redis_bench.clone();
        let keys = keys.clone();
        b.to_async(&rt).iter(|| {
            let mut redis = redis.clone();
            let keys = keys.clone();
            async move {
                let _: Vec<String> = redis.mget(&keys).await.unwrap();
            }
        })
    });

    group.finish();
}

fn bench_queue_push(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let pg = rt.block_on(get_pg_client(true));
    let redis = rt.block_on(get_redis_client());

    let mut group = c.benchmark_group("queue_rpush");
    group.throughput(Throughput::Elements(1));

    group.bench_function("pg_ext(unlogged)", |b| {
        let pg = pg.clone();
        b.to_async(&rt).iter(|| {
            let pg = pg.clone();
            async move {
                pg.rpush("bench_push_q", "item").await.unwrap();
            }
        })
    });

    group.bench_function("redis", |b| {
        let redis = redis.clone();
        b.to_async(&rt).iter(|| {
            let mut redis = redis.clone();
            async move {
                let _: () = redis.rpush("bench_push_q", "item").await.unwrap();
            }
        })
    });

    group.finish();
}

fn bench_queue_push_pop(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let pg = rt.block_on(get_pg_client(true));
    let redis = rt.block_on(get_redis_client());

    let mut group = c.benchmark_group("queue_push_pop_roundtrip");
    group.throughput(Throughput::Elements(1));

    group.bench_function("pg_ext(unlogged)", |b| {
        let pg = pg.clone();
        b.to_async(&rt).iter(|| {
            let pg = pg.clone();
            async move {
                pg.rpush("bench_pp", "i").await.unwrap();
                pg.lpop::<String>("bench_pp").await.unwrap();
            }
        })
    });

    group.bench_function("redis", |b| {
        let redis = redis.clone();
        b.to_async(&rt).iter(|| {
            let mut redis = redis.clone();
            async move {
                let _: () = redis.rpush("bench_pp", "i").await.unwrap();
                // redis 1.0.2 lpop takes (key, count). Count=None means single pop.
                let _: Option<String> = redis.lpop("bench_pp", None).await.unwrap();
            }
        })
    });

    group.finish();
}

criterion_group!(
    benches,
    bench_kv_set,
    bench_kv_get,
    bench_kv_incr,
    bench_kv_mset,
    bench_kv_mget,
    bench_queue_push,
    bench_queue_push_pop
);
criterion_main!(benches);
