format:
  rumdl fmt .
  taplo fmt
  cargo +nightly fmt --all

fix:
  rumdl check --fix .

lint:
  typos
  rumdl check .
  taplo fmt --check
  cargo +nightly fmt --all -- --check
  cargo +nightly clippy --all -- -D warnings -A clippy::derive_partial_eq_without_eq -D clippy::unwrap_used -D clippy::uninlined_format_args
  cargo machete

test:
  cargo test --all-features

test-coverage:
  cargo tarpaulin --all-features --workspace --timeout 300

check-cn:
  rg --line-number --column "\p{Han}"

# Full CI check
ci: lint test

# Start PostgreSQL for development
pg-up:
  docker compose up -d postgres

# Stop PostgreSQL
pg-down:
  docker compose down

# Run development with hot reload
dev:
  @echo "Set DATABASE_URL and run your application"

# Run examples
example-basic:
  cargo run --example basic

example-queue:
  cargo run --example queue_worker

example-pubsub:
  cargo run --example pubsub

# Generate documentation
doc:
  cargo doc --no-deps --all-features --open