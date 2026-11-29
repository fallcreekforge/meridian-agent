set shell := ["nu", "-c"]

# Run all configured Git hooks across the working tree.
pre-commit:
   pre-commit run --all-files

# Check Rust formatting without changing files.
fmt:
   cargo fmt --all -- --check

# Lint all Rust targets and features, treating warnings as errors.
lint:
   cargo clippy --locked --workspace --all-targets --all-features -- -D warnings

# Check Nix formatting without changing files.
nix-fmt:
   nixfmt --check flake.nix

# Lint the Nix build and development configuration.
nix-lint:
   statix check flake.nix

# Run workspace tests with all features enabled.
test:
   cargo test --locked --workspace --all-features

# Check TOML formatting without changing files.
toml-fmt:
   taplo format --check --config taplo.toml

# Check standalone SQLite SQL without changing files.
sql-lint:
   sqlfluff lint crates

# Apply automatic fixes to standalone SQLite SQL.
sql-fix:
   sqlfluff fix crates

# Validate GitHub Actions workflows.
gha-lint:
   actionlint ...(glob .github/workflows/*.yml) ...(glob .github/workflows/*.yaml)

# Type-check all Rust targets and features without building executables.
check:
   cargo check --locked --workspace --all-targets --all-features

# Build the Linux release package.
build:
   nix build .#meridian-agent

# Cross-compile the Windows x86-64 GNU release package.
build-windows:
   nix build .#meridian-agent-windows-x86_64

# Validate a schema in memory and reject foreign-key violations.
db-schema-check $schema_path="crates/meridian-store/schema.sql":
   let missing_parents = "SELECT child.name, fk.[table] FROM sqlite_schema AS child, pragma_foreign_key_list(child.name) AS fk WHERE child.type = 'table' AND NOT EXISTS (SELECT 1 FROM sqlite_schema AS parent WHERE parent.type = 'table' AND parent.name = fk.[table] COLLATE NOCASE);"; \
   let result = (["PRAGMA foreign_keys = ON;" (open --raw $env.schema_path) $missing_parents "PRAGMA foreign_key_check;"] | str join (char newline) | sqlite3 -bail :memory: | complete); \
   if $result.exit_code != 0 { error make {msg: $"Schema validation failed:\n($result.stderr)"} }; \
   if ($result.stdout | str trim | is-not-empty) { error make {msg: $"Schema validation reported foreign-key violations:\n($result.stdout)"} }

# Create a scratch database from schema.sql without SQLx migration history; refuse overwrites.
db-init $database_path=".local/meridian.db":
   if ($env.database_path | path exists) { error make {msg: "Database already exists; use just db-apply to update it."} }
   mkdir ($env.database_path | path expand | path dirname)
   ["BEGIN;" (open --raw crates/meridian-store/schema.sql) "PRAGMA user_version = 0;" "COMMIT;"] | str join (char newline) | sqlite3 -bail ($env.database_path | path expand)

# Inspect a database schema.
db-inspect $database_path=".local/meridian.db":
   atlas schema inspect --url $"sqlite://file:($env.database_path | path expand | url encode)"

# Print SQL needed to match schema.sql without applying changes.
db-diff $database_path=".local/meridian.db":
   atlas schema diff --from $"sqlite://file:($env.database_path | path expand | url encode)" --to file://crates/meridian-store/schema.sql --dev-url "sqlite://dev?mode=memory"

# Preview and confirm changes to match schema.sql without updating migration history.
db-apply $database_path=".local/meridian.db":
   atlas schema apply --url $"sqlite://file:($env.database_path | path expand | url encode)" --to file://crates/meridian-store/schema.sql --dev-url "sqlite://dev?mode=memory"

# Validate the declarative schema before the first supported database release.
db-schema-bootstrap-check: db-schema-check
   let files = (glob crates/meridian-store/migrations/* | where {|path| ($path | path basename) != ".gitkeep" }); if ($files | is-not-empty) { error make {msg: "Keep the migrations directory empty until the first supported database release."} }

# Generate a migration from refreshed origin/main, independently of local database drift.
db-migration $name:
   nu scripts/database-migrations.nu generate $env.name

# Check the migration count, immutable history, and replay against a PR base revision.
db-migrations-check $base="origin/main":
   nu scripts/database-migrations.nu check $env.base

# Run workflow validation and all Nix CI checks.
ci:
   nix flake check --print-build-logs

# Run the CLI with the supplied arguments.
run *args:
   cargo run --locked --package meridian-cli -- {{args}}
