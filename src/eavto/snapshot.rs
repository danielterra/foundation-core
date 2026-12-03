use rusqlite::Connection;

struct QueryOnlyGuard<'a> {
    conn: &'a Connection,
    original: bool,
    restored: bool,
}

impl QueryOnlyGuard<'_> {
    fn restore(&mut self) -> Result<(), String> {
        self.conn
            .execute_batch(if self.original {
                "PRAGMA query_only = ON"
            } else {
                "PRAGMA query_only = OFF"
            })
            .map_err(|e| e.to_string())?;
        let actual: bool = self
            .conn
            .query_row("PRAGMA query_only", [], |row| row.get(0))
            .map_err(|e| e.to_string())?;
        if actual != self.original {
            return Err("failed to restore read-only connection state".into());
        }
        self.restored = true;
        Ok(())
    }
}

impl Drop for QueryOnlyGuard<'_> {
    fn drop(&mut self) {
        if !self.restored {
            let _ = self.restore();
        }
    }
}

/// Execute reads and capture their tx in one deferred SQLite snapshot.
/// The callback must not control the transaction or change `query_only`.
/// An existing transaction is rejected. The transaction is always rolled back;
/// `query_only` is restored to its previous value even during unwinding.
pub fn with_read_snapshot<T>(
    conn: &Connection,
    operation: impl FnOnce(&Connection, i64) -> Result<T, String>,
) -> Result<T, String> {
    if !conn.is_autocommit() {
        return Err("read snapshot requires a connection outside a transaction".into());
    }
    let was_query_only: bool = conn
        .query_row("PRAGMA query_only", [], |row| row.get(0))
        .map_err(|e| e.to_string())?;
    if !was_query_only {
        conn.execute_batch("PRAGMA query_only = ON")
            .map_err(|e| e.to_string())?;
    }
    let mut guard = QueryOnlyGuard {
        conn,
        original: was_query_only,
        restored: false,
    };
    let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;
    let snapshot_tx = super::query::current_snapshot_tx(&tx).map_err(|e| e.to_string())?;
    let result = operation(&tx, snapshot_tx);
    let callback_query_only = conn
        .query_row("PRAGMA query_only", [], |row| row.get::<_, bool>(0))
        .map_err(|e| e.to_string());
    let callback_transaction_open = !conn.is_autocommit();
    let rollback = tx.rollback().map_err(|e| e.to_string());
    rollback?;
    if !conn.is_autocommit() {
        return Err("read snapshot transaction cleanup failed".into());
    }
    guard.restore()?;
    if !callback_transaction_open || !callback_query_only? {
        return Err("read snapshot callback changed transaction or query-only state".into());
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Barrier};

    fn fixture() -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("snapshot.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE triples(tx INTEGER NOT NULL, value TEXT NOT NULL); INSERT INTO triples VALUES(1,'old');").unwrap();
        (dir, path)
    }

    #[test]
    fn snapshot_is_coherent_while_another_connection_writes() {
        let (_dir, path) = fixture();
        let barrier = Arc::new(Barrier::new(2));
        let reader_barrier = barrier.clone();
        let reader_path = path.clone();
        let reader = std::thread::spawn(move || {
            let conn = Connection::open(reader_path).unwrap();
            let (tx, value, count) = with_read_snapshot(&conn, |conn, snapshot| {
                let before: String = conn
                    .query_row(
                        "SELECT value FROM triples ORDER BY tx DESC LIMIT 1",
                        [],
                        |r| r.get(0),
                    )
                    .map_err(|e| e.to_string())?;
                assert!(conn
                    .execute("INSERT INTO triples VALUES(10,'invalid')", [])
                    .is_err());
                reader_barrier.wait();
                reader_barrier.wait();
                let count: i64 = conn
                    .query_row("SELECT COUNT(*) FROM triples", [], |r| r.get(0))
                    .map_err(|e| e.to_string())?;
                Ok((snapshot, before, count))
            })
            .unwrap();
            assert_eq!((tx, value.as_str(), count), (1, "old", 1));
            assert!(conn.is_autocommit());
            with_read_snapshot(&conn, |conn, tx| {
                let value: String = conn
                    .query_row(
                        "SELECT value FROM triples ORDER BY tx DESC LIMIT 1",
                        [],
                        |r| r.get(0),
                    )
                    .map_err(|e| e.to_string())?;
                assert_eq!((tx, value.as_str()), (2, "new"));
                Ok(())
            })
            .unwrap();
        });
        barrier.wait();
        let writer = Connection::open(path).unwrap();
        writer
            .execute("INSERT INTO triples VALUES(2,'new')", [])
            .unwrap();
        barrier.wait();
        reader.join().unwrap();
    }

    #[test]
    fn restores_transaction_and_query_only_on_error_and_panic() {
        let (_dir, path) = fixture();
        let conn = Connection::open(path).unwrap();
        let query_only = || {
            conn.query_row("PRAGMA query_only", [], |r| r.get::<_, bool>(0))
                .unwrap()
        };
        assert!(with_read_snapshot::<()>(&conn, |_, _| Err("injected".into())).is_err());
        assert!(conn.is_autocommit());
        assert!(!query_only());
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = with_read_snapshot::<()>(&conn, |_, _| panic!("injected panic"));
        }));
        assert!(panic.is_err());
        assert!(conn.is_autocommit());
        assert!(!query_only());
        conn.execute_batch("PRAGMA query_only=ON").unwrap();
        with_read_snapshot(&conn, |_, _| Ok(())).unwrap();
        assert!(query_only());
        conn.execute_batch("PRAGMA query_only=OFF; BEGIN").unwrap();
        assert!(with_read_snapshot(&conn, |_, _| Ok(())).is_err());
        conn.execute_batch("ROLLBACK").unwrap();
    }

    #[test]
    fn rejects_callback_transaction_and_pragma_changes() {
        let (_dir, path) = fixture();
        let conn = Connection::open(path).unwrap();
        assert!(with_read_snapshot(&conn, |conn, _| {
            conn.execute_batch("PRAGMA query_only=OFF").unwrap();
            Ok(())
        })
        .is_err());
        assert!(conn.is_autocommit());
        assert!(!conn
            .query_row("PRAGMA query_only", [], |r| r.get::<_, bool>(0))
            .unwrap());
        assert!(with_read_snapshot(&conn, |conn, _| {
            conn.execute_batch("COMMIT").unwrap();
            Ok(())
        })
        .is_err());
        assert!(conn.is_autocommit());
        assert!(!conn
            .query_row("PRAGMA query_only", [], |r| r.get::<_, bool>(0))
            .unwrap());
    }

    #[test]
    fn two_snapshots_remain_consistent_during_concurrent_write() {
        let (_dir, path) = fixture();
        let barrier = Arc::new(Barrier::new(3));
        let mut readers = Vec::new();
        for _ in 0..2 {
            let barrier = barrier.clone();
            let path = path.clone();
            readers.push(std::thread::spawn(move || {
                let conn = Connection::open(path).unwrap();
                with_read_snapshot(&conn, |conn, tx| {
                    barrier.wait();
                    barrier.wait();
                    let latest: i64 = conn
                        .query_row("SELECT MAX(tx) FROM triples", [], |r| r.get(0))
                        .map_err(|e| e.to_string())?;
                    assert_eq!((tx, latest), (1, 1));
                    Ok(())
                })
                .unwrap();
            }));
        }
        barrier.wait();
        Connection::open(path)
            .unwrap()
            .execute("INSERT INTO triples VALUES(2,'new')", [])
            .unwrap();
        barrier.wait();
        for reader in readers {
            reader.join().unwrap();
        }
    }
}
