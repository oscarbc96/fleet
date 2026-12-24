//! A fake opencode db built from SQL: fake rows only.
#![allow(dead_code)]

use std::path::Path;
use turso::{Builder, Connection, Database};

pub struct Db {
    _db: Database,
    pub c: Connection,
}

impl Db {
    /// Flush the wal into the db file, so a plain file copy holds everything.
    pub async fn finish(self) {
        let _ = self.c.execute("PRAGMA wal_checkpoint(TRUNCATE)", ()).await;
        if let Ok(mut r) = self.c.query("PRAGMA wal_checkpoint(TRUNCATE)", ()).await {
            let _ = r.next().await;
        }
    }
}

pub const SCHEMA: &[&str] = &[
    "CREATE TABLE account (id text PRIMARY KEY, email text NOT NULL, url text NOT NULL, access_token text NOT NULL, refresh_token text NOT NULL, token_expiry integer, time_created integer NOT NULL, time_updated integer NOT NULL)",
    "CREATE TABLE account_state (id integer PRIMARY KEY, active_account_id text, active_org_id text)",
    "CREATE TABLE control_account (email text NOT NULL, url text NOT NULL, access_token text NOT NULL, refresh_token text NOT NULL, token_expiry integer, active integer NOT NULL, time_created integer NOT NULL, time_updated integer NOT NULL, PRIMARY KEY (email, url))",
    "CREATE TABLE credential (id text PRIMARY KEY, integration_id text, label text NOT NULL, value text NOT NULL, connector_id text, method_id text, active integer, time_created integer NOT NULL, time_updated integer NOT NULL)",
    "CREATE TABLE session_v2 (id text PRIMARY KEY, agent text, model text, tokens_input integer NOT NULL DEFAULT 0, tokens_output integer NOT NULL DEFAULT 0, tokens_reasoning integer NOT NULL DEFAULT 0, tokens_cache_read integer NOT NULL DEFAULT 0, tokens_cache_write integer NOT NULL DEFAULT 0)",
    "CREATE TABLE session (id text PRIMARY KEY, title text)",
    "CREATE TABLE session_message (id text PRIMARY KEY, session_id text NOT NULL, type text NOT NULL, data text NOT NULL)",
    "CREATE TABLE message (id text PRIMARY KEY, session_id text NOT NULL, time_created integer NOT NULL, time_updated integer NOT NULL, data text NOT NULL)",
];

pub async fn create(path: &Path) -> Db {
    let db = Builder::new_local(&path.to_string_lossy())
        .build()
        .await
        .unwrap();
    let c = db.connect().unwrap();
    let db = Db { _db: db, c };
    for s in SCHEMA {
        exec(&db, s).await;
    }
    db
}

pub async fn open(path: &Path) -> Db {
    let db = Builder::new_local(&path.to_string_lossy())
        .build()
        .await
        .unwrap();
    let c = db.connect().unwrap();
    Db { _db: db, c }
}

pub async fn exec(d: &Db, sql: &str) {
    d.c.execute(sql, ()).await.unwrap();
}

pub async fn count(path: &Path, table: &str) -> i64 {
    let db = Builder::new_local(&path.to_string_lossy())
        .build()
        .await
        .unwrap();
    let c = db.connect().unwrap();
    let mut rows = c
        .query(&format!("SELECT count(*) FROM {table}"), ())
        .await
        .unwrap();
    match rows.next().await.unwrap().unwrap().get_value(0).unwrap() {
        turso::Value::Integer(n) => n,
        v => panic!("{v:?}"),
    }
}
