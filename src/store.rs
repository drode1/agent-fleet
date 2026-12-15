//! Append-only SQLite log, idempotent on event id. Used by the hub and by every host replica.

use std::path::Path;

use anyhow::{Context, Result};
use rusqlite::{Connection, OptionalExtension, params};

use crate::event::{Body, Event};

pub struct Store {
    conn: Connection,
    /// The tail query. A read-only open migrates nothing, so it cannot name `standing`: it
    /// reads a hub log, which holds no refused rows.
    tail_sql: &'static str,
}

/// The cursor names an event this log does not have (e.g. the hub's log was replaced).
#[derive(Debug)]
pub struct UnknownCursor(pub String);

impl std::fmt::Display for UnknownCursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "unknown cursor {}", self.0)
    }
}

impl std::error::Error for UnknownCursor {}

/// Where an event in a host's replica stands with the hub. The hub's own log never leaves
/// `Accepted`. Stored in `events.standing`: NULL, `local` or `refused <status> <why>`.
#[derive(Debug, Clone, PartialEq)]
pub enum Standing {
    /// Written here and spooled: the hub has not judged it.
    Local,
    /// The hub has it.
    Accepted,
    /// The hub refused its replay: out of the log this host folds, for good.
    Refused { status: u16, why: String },
}

impl Standing {
    /// The transition table. `None` is a move it does not list.
    pub fn next(self, to: Standing) -> Option<Standing> {
        use Standing::*;
        match (self, &to) {
            (Local, Accepted | Refused { .. }) | (Accepted, Accepted) => Some(to),
            _ => None,
        }
    }

    fn column(&self) -> Option<String> {
        match self {
            Standing::Local => Some("local".into()),
            Standing::Accepted => None,
            Standing::Refused { status, why } => Some(format!("refused {status} {why}")),
        }
    }

    fn from_column(c: Option<&str>) -> Standing {
        let Some(c) = c else {
            return Standing::Accepted;
        };
        match c.strip_prefix("refused ") {
            Some(rest) => {
                let (status, why) = rest.split_once(' ').unwrap_or((rest, ""));
                Standing::Refused {
                    status: status.parse().unwrap_or(0),
                    why: why.into(),
                }
            }
            None if c == "local" => Standing::Local,
            // Unknown: not folded by the tail query either.
            None => Standing::Refused {
                status: 0,
                why: c.into(),
            },
        }
    }
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let conn = Connection::open(path).with_context(|| format!("open {}", path.display()))?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        Self::init(conn)
    }

    /// Opens an existing log for reading only: no file is created, no table touched.
    pub fn open_readonly(path: &Path) -> Result<Self> {
        let conn = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .with_context(|| format!("open {} read-only", path.display()))?;
        Ok(Self {
            conn,
            tail_sql: Self::HUB_TAIL_SQL,
        })
    }

    #[cfg(test)]
    pub fn memory() -> Result<Self> {
        Self::init(Connection::open_in_memory()?)
    }

    fn init(conn: Connection) -> Result<Self> {
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS events (
                seq  INTEGER PRIMARY KEY AUTOINCREMENT,
                id   TEXT NOT NULL UNIQUE,
                type TEXT NOT NULL,
                json TEXT NOT NULL,
                at   INTEGER,
                standing TEXT
            );
            CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);",
        )?;
        for (name, ty) in [("at", "INTEGER"), ("standing", "TEXT")] {
            let has: bool = conn.query_row(
                "SELECT COUNT(*) FROM pragma_table_info('events') WHERE name = ?1",
                [name],
                |r| r.get(0),
            )?;
            if !has {
                conn.execute_batch(&format!("ALTER TABLE events ADD COLUMN {name} {ty}"))?;
            }
        }
        Ok(Self {
            conn,
            tail_sql: Self::TAIL_SQL,
        })
    }

    /// Appends `e` unless an event with its id is already in the log. Returns whether it was new.
    pub fn append(&self, e: &Event) -> Result<bool> {
        self.insert(e, Standing::Accepted)
    }

    /// `append` for a write that only reached the spool.
    pub fn append_local(&self, e: &Event) -> Result<bool> {
        self.insert(e, Standing::Local)
    }

    /// Moves the event `id` to `to` if the table allows it from where the row stands. Returns
    /// whether the row changed. The write names the source state, so it cannot skip the table.
    pub fn advance(&self, id: &str, to: Standing) -> Result<bool> {
        let row: Option<Option<String>> = self
            .conn
            .query_row("SELECT standing FROM events WHERE id = ?1", [id], |r| {
                r.get(0)
            })
            .optional()?;
        let Some(old) = row else { return Ok(false) };
        let from = Standing::from_column(old.as_deref());
        let Some(new) = from.clone().next(to) else {
            return Ok(false);
        };
        if new == from {
            return Ok(false);
        }
        let n = self.conn.execute(
            "UPDATE events SET standing = ?3 WHERE id = ?1 AND standing IS ?2",
            params![id, old, new.column()],
        )?;
        Ok(n == 1)
    }

    fn insert(&self, e: &Event, standing: Standing) -> Result<bool> {
        let ty = match &e.body {
            Body::Known(k) => k.type_name().to_string(),
            Body::Unknown(v) => v["type"].as_str().unwrap_or("?").to_string(),
        };
        let n = self.conn.execute(
            "INSERT OR IGNORE INTO events (id, type, json, at, standing)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                e.id,
                ty,
                serde_json::to_string(e)?,
                chrono::Utc::now().timestamp_millis(),
                standing.column()
            ],
        )?;
        Ok(n == 1)
    }

    /// `after`'s tail and `seq_of`'s cursor lookup are the reads the host's per-tick loops
    /// poll for the log's whole life; a test pins their query plans to index searches.
    const HUB_TAIL_SQL: &str = "SELECT json FROM events WHERE seq > ?1 ORDER BY seq LIMIT ?2";
    const TAIL_SQL: &str = "SELECT json FROM events
        WHERE seq > ?1 AND (standing IS NULL OR standing = 'local') ORDER BY seq LIMIT ?2";
    const CURSOR_SQL: &str = "SELECT seq FROM events WHERE id = ?1";

    /// Every event with the time it reached this store (unix ms; `None` for rows older than
    /// the column).
    pub fn all_with_arrival(&self) -> Result<Vec<(Event, Option<i64>)>> {
        let mut stmt = self
            .conn
            .prepare_cached("SELECT json, at FROM events ORDER BY seq")?;
        let rows = stmt.query_map([], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, Option<i64>>(1)?))
        })?;
        rows.map(|row| {
            let (json, at) = row?;
            Ok((serde_json::from_str(&json)?, at))
        })
        .collect()
    }

    pub fn bytes(&self) -> Result<u64> {
        Ok(self.conn.query_row(
            "SELECT page_count * page_size FROM pragma_page_count(), pragma_page_size()",
            [],
            |r| r.get(0),
        )?)
    }

    pub fn contains(&self, id: &str) -> Result<bool> {
        Ok(self.seq_of(id)?.is_some())
    }

    /// Events in log order after the event `after` (from the start when `None`).
    /// The cursor is an id, but ordering is by arrival, so a late-replayed old ULID is not skipped.
    pub fn after(&self, after: Option<&str>, limit: usize) -> Result<Vec<Event>> {
        let from = match after {
            None => 0,
            Some(id) => match self.seq_of(id)? {
                Some(seq) => seq,
                None => return Err(UnknownCursor(id.to_string()).into()),
            },
        };
        let mut stmt = self.conn.prepare_cached(self.tail_sql)?;
        let rows = stmt.query_map(params![from, limit as i64], |r| r.get::<_, String>(0))?;
        rows.map(|json| Ok(serde_json::from_str(&json?)?)).collect()
    }

    pub fn all(&self) -> Result<Vec<Event>> {
        self.after(None, usize::MAX >> 1)
    }

    pub fn len(&self) -> Result<u64> {
        Ok(self
            .conn
            .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))?)
    }

    pub fn meta(&self, key: &str) -> Result<Option<String>> {
        Ok(self
            .conn
            .query_row("SELECT value FROM meta WHERE key = ?1", [key], |r| r.get(0))
            .optional()?)
    }

    pub fn set_meta(&self, key: &str, value: &str) -> Result<()> {
        self.conn.execute(
            "INSERT INTO meta (key, value) VALUES (?1, ?2) ON CONFLICT(key) DO UPDATE SET value = ?2",
            params![key, value],
        )?;
        Ok(())
    }

    fn seq_of(&self, id: &str) -> Result<Option<i64>> {
        Ok(self
            .conn
            .query_row(Self::CURSOR_SQL, [id], |r| r.get(0))
            .optional()?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::*;

    fn ev(n: u32) -> Event {
        Envelope::new(
            Actor {
                kind: ActorKind::Agent,
                id: "agent:h/s/a".into(),
            },
            "p",
            Known::TaskCreated(TaskCreated {
                title: format!("t{n}"),
                url: None,
            }),
        )
        .task(format!("task:p/{n}"))
        .into_event()
    }

    fn refused() -> Standing {
        Standing::Refused {
            status: 409,
            why: "a tightened rule".into(),
        }
    }

    #[test]
    fn standing_moves_only_as_the_table_says() {
        use Standing::{Accepted, Local};
        let all = [Local, Accepted, refused()];
        let legal = [(Local, Accepted), (Local, refused()), (Accepted, Accepted)];
        for from in &all {
            for to in &all {
                let want = legal
                    .contains(&(from.clone(), to.clone()))
                    .then(|| to.clone());
                assert_eq!(from.clone().next(to.clone()), want, "{from:?} -> {to:?}");
            }
        }
    }

    #[test]
    fn a_refused_row_leaves_the_log_but_stays_a_cursor() {
        let s = Store::memory().unwrap();
        let (a, b, c) = (ev(1), ev(2), ev(3));
        s.append(&a).unwrap();
        assert!(s.append_local(&b).unwrap());
        s.append(&c).unwrap();
        assert_eq!(s.all().unwrap().len(), 3, "a local row is part of the log");
        assert!(s.advance(&b.id, refused()).unwrap());
        assert_eq!(s.all().unwrap(), vec![a.clone(), c.clone()]);
        assert_eq!(s.after(Some(&b.id), 10).unwrap(), vec![c.clone()]);
        assert!(!s.advance(&b.id, refused()).unwrap(), "already refused");
        assert!(!s.advance(&b.id, Standing::Accepted).unwrap(), "final");
        assert!(!s.advance(&a.id, refused()).unwrap(), "the hub has it");
        assert!(!s.advance("nope", refused()).unwrap(), "no such row");
    }

    #[test]
    fn an_accepted_local_row_cannot_be_refused_by_a_late_verdict() {
        let s = Store::memory().unwrap();
        let e = ev(1);
        s.append_local(&e).unwrap();
        assert!(s.advance(&e.id, Standing::Accepted).unwrap());
        assert!(!s.advance(&e.id, refused()).unwrap());
        assert_eq!(s.all().unwrap(), vec![e]);
    }

    /// Rollback both ways: a log from before `standing` reads and migrates, and the insert an
    /// older binary makes still works on the migrated log.
    #[test]
    fn old_and_new_binaries_share_one_log() {
        const OLD_INSERT: &str =
            "INSERT OR IGNORE INTO events (id, type, json, at) VALUES (?1, 't', ?2, 0)";
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("replica.db");
        let (old, later) = (ev(1), ev(2));
        let conn = Connection::open(&db).unwrap();
        conn.execute_batch(
            "CREATE TABLE events (seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE,
                 type TEXT NOT NULL, json TEXT NOT NULL, at INTEGER)",
        )
        .unwrap();
        let insert = |e: &Event| {
            conn.execute(OLD_INSERT, params![e.id, serde_json::to_string(e).unwrap()])
                .unwrap()
        };
        insert(&old);
        let read_only = Store::open_readonly(&db).unwrap().all().unwrap();
        assert_eq!(read_only, vec![old.clone()]);
        let new = Store::open(&db).unwrap();
        insert(&later);
        assert_eq!(new.all().unwrap(), vec![old.clone(), later]);
        assert!(!new.advance(&old.id, refused()).unwrap(), "accepted");
    }

    #[test]
    fn append_is_idempotent_on_id() {
        let s = Store::memory().unwrap();
        let e = ev(1);
        assert!(s.append(&e).unwrap());
        assert!(!s.append(&e).unwrap(), "replay of the same id is a no-op");
        assert!(!s.append(&e).unwrap());
        assert_eq!(s.len().unwrap(), 1);
        assert_eq!(s.all().unwrap(), vec![e]);
    }

    #[test]
    fn cursor_follows_arrival_not_ulid_order() {
        let s = Store::memory().unwrap();
        let old = ev(0); // older ULID, arrives last (a replayed spool)
        let (a, b) = (ev(1), ev(2));
        for e in [&a, &b, &old] {
            s.append(e).unwrap();
        }
        let ids = |v: Vec<Event>| v.into_iter().map(|e| e.id).collect::<Vec<_>>();
        assert_eq!(
            ids(s.after(Some(&a.id), 10).unwrap()),
            vec![b.id.clone(), old.id.clone()]
        );
        assert_eq!(ids(s.after(Some(&b.id), 10).unwrap()), vec![old.id.clone()]);
        assert!(s.after(Some(&old.id), 10).unwrap().is_empty());
        assert!(s.after(Some("01UNKNOWN"), 10).is_err());
        assert_eq!(s.after(None, 2).unwrap().len(), 2);
    }

    #[test]
    fn unknown_types_survive_the_store() {
        let s = Store::memory().unwrap();
        let mut v = serde_json::to_value(ev(1)).unwrap();
        v["type"] = "res.lease".into();
        let e: Event = serde_json::from_value(v.clone()).unwrap();
        s.append(&e).unwrap();
        assert_eq!(serde_json::to_value(&s.all().unwrap()[0]).unwrap(), v);
    }

    #[test]
    fn a_log_from_before_arrival_times_still_opens() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("hub.db");
        Connection::open(&db)
            .unwrap()
            .execute_batch(
                "CREATE TABLE events (seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE,
                 type TEXT NOT NULL, json TEXT NOT NULL);",
            )
            .unwrap();
        let s = Store::open(&db).unwrap();
        s.append(&ev(1)).unwrap();
        let rows = s.all_with_arrival().unwrap();
        assert!(rows[0].1.is_some());
        assert!(Store::open(&db).is_ok(), "the column is added once");
    }

    /// The host's per-tick replica reads are `after`'s tail and the `seq_of` lookup behind
    /// its cursor: both must stay indexed SEARCHes — a SCAN of the events table here is the
    /// re-read-the-whole-log regression.
    #[test]
    fn the_tail_read_never_scans_events() {
        let s = Store::memory().unwrap();
        s.append(&ev(1)).unwrap();
        for (sql, args) in [
            (Store::TAIL_SQL, params![0, i64::MAX]),
            (Store::CURSOR_SQL, params![""]),
        ] {
            let detail: Vec<String> = s
                .conn
                .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
                .unwrap()
                .query_map(args, |r| r.get::<_, String>(3))
                .unwrap()
                .collect::<std::result::Result<_, _>>()
                .unwrap();
            assert!(
                detail.iter().all(|d| !d.starts_with("SCAN events")),
                "{sql}: {detail:?}"
            );
        }
    }

    #[test]
    fn meta_roundtrip() {
        let s = Store::memory().unwrap();
        assert_eq!(s.meta("cursor").unwrap(), None);
        s.set_meta("cursor", "a").unwrap();
        s.set_meta("cursor", "b").unwrap();
        assert_eq!(s.meta("cursor").unwrap().as_deref(), Some("b"));
    }
}
