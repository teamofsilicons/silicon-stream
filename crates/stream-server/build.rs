//! `sqlx::migrate!` reads `migrations/` while compiling, which cargo does not see by itself:
//! without this line a cached build could miss a new migration.

fn main() {
    println!("cargo:rerun-if-changed=../../migrations");
}
