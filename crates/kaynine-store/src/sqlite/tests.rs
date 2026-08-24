use super::SqliteStore;
use std::path::PathBuf;

async fn fresh_store() -> (SqliteStore, PathBuf) {
    let path = std::env::temp_dir().join(format!("kaynine-test-{}.db", uuid::Uuid::new_v4()));
    let store = SqliteStore::open(&path).expect("open store");
    (store, path)
}

fn cleanup(path: &std::path::Path) {
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{}", path.display(), suffix));
    }
}

#[tokio::test]
async fn user_version_is_one_and_migrate_idempotent() {
    let (store, path) = fresh_store().await;
    store.migrate().await.expect("second migrate");
    assert_eq!(store.raw_scalar("PRAGMA user_version"), 1);
    assert_eq!(store.raw_scalar("SELECT COUNT(*) FROM sessions"), 0);
    cleanup(&path);
}

#[tokio::test]
async fn wal_mode_enabled() {
    let (store, path) = fresh_store().await;
    assert_eq!(store.raw_string("PRAGMA journal_mode"), "wal");
    assert_eq!(store.raw_scalar("PRAGMA busy_timeout"), 5000);
    cleanup(&path);
}
