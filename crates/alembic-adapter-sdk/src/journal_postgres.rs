//! apply journals kept in postgres, next to the state they belong to: one row per
//! planned op, marked done in place as each one lands.

use crate::journal::{
    JournalBackend, JournalBackendFactory, JournalError, JournalSpec, OpWithMeta, PostgresTlsMode,
};
use crate::BackendId;
use alembic_core::{TypeName, Uid};
use async_trait::async_trait;
use std::fmt;
use thiserror::Error;
use tokio_postgres::{Client, Statement};

type Result<T, E = JournalError> = std::result::Result<T, E>;

const MARK_DONE: &str = "UPDATE alembic_journal \
     SET done = TRUE, backend_id = CAST($3 AS TEXT)::jsonb, updated_at = NOW() \
     WHERE journal_key = $1 AND idx = $2";

#[derive(Debug, Error)]
#[non_exhaustive]
pub enum PostgresConnectError {
    #[error("build postgres TLS connector")]
    Tls(#[source] native_tls::Error),
    #[error(transparent)]
    Connect(#[from] tokio_postgres::Error),
}

pub async fn connect_postgres(
    url: &str,
    tls_mode: PostgresTlsMode,
) -> Result<Client, PostgresConnectError> {
    let client = match tls_mode {
        PostgresTlsMode::Disable => {
            let (client, connection) = tokio_postgres::connect(url, tokio_postgres::NoTls).await?;
            spawn_connection_driver(connection);
            client
        }
        PostgresTlsMode::Require => {
            let connector = native_tls::TlsConnector::builder()
                .build()
                .map_err(PostgresConnectError::Tls)?;
            let connector = postgres_native_tls::MakeTlsConnector::new(connector);
            let (client, connection) = tokio_postgres::connect(url, connector).await?;
            spawn_connection_driver(connection);
            client
        }
    };
    Ok(client)
}

fn spawn_connection_driver<E, C>(connection: C)
where
    E: std::fmt::Display,
    C: std::future::Future<Output = Result<(), E>> + Send + 'static,
{
    tokio::spawn(async move {
        if let Err(err) = connection.await {
            tracing::warn!("postgres connection error: {err}");
        }
    });
}

/// run a `CREATE TABLE IF NOT EXISTS`, tolerating another connection creating the
/// table at the same time (`23505` unique violation, `42710` type, `42P07` relation).
pub async fn create_table_if_missing(
    client: &Client,
    ddl: &str,
) -> Result<(), tokio_postgres::Error> {
    match client.execute(ddl, &[]).await {
        Err(err) if table_already_there(err.code()) => Ok(()),
        other => other.map(drop),
    }
}

fn table_already_there(code: Option<&tokio_postgres::error::SqlState>) -> bool {
    code == Some(&tokio_postgres::error::SqlState::UNIQUE_VIOLATION)
        || code == Some(&tokio_postgres::error::SqlState::DUPLICATE_OBJECT)
        || code == Some(&tokio_postgres::error::SqlState::DUPLICATE_TABLE)
}

/// give a table from before the `unanswered` column that column. postgres lets only the owner
/// alter a table, also where `IF NOT EXISTS` finds nothing to do, and the statement waits for
/// everyone who reads it, so a table that has the column is left alone.
async fn add_unanswered_if_missing(client: &Client) -> Result<(), tokio_postgres::Error> {
    let column = client
        .query_opt(
            "SELECT 1 FROM pg_attribute WHERE attrelid = 'alembic_journal'::regclass \
             AND attname = 'unanswered' AND NOT attisdropped",
            &[],
        )
        .await?;
    if column.is_none() {
        // another connection may have added it since
        let ddl = "ALTER TABLE alembic_journal \
                   ADD COLUMN IF NOT EXISTS unanswered BOOLEAN NOT NULL DEFAULT FALSE";
        client.execute(ddl, &[]).await?;
    }
    Ok(())
}

/// opens a `PostgresJournalBackend` per journal; its keys are namespaced by `state_key`.
pub struct PostgresJournalFactory {
    url: String,
    state_key: String,
    tls_mode: PostgresTlsMode,
}

impl PostgresJournalFactory {
    pub fn new(
        url: impl Into<String>,
        state_key: impl Into<String>,
        tls_mode: PostgresTlsMode,
    ) -> Self {
        Self {
            url: url.into(),
            state_key: state_key.into(),
            tls_mode,
        }
    }
}

// the url may carry credentials, so it is left out
impl fmt::Debug for PostgresJournalFactory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PostgresJournalFactory")
            .field("state_key", &self.state_key)
            .field("tls_mode", &self.tls_mode)
            .finish_non_exhaustive()
    }
}

impl JournalBackendFactory for PostgresJournalFactory {
    fn open(&self) -> Box<dyn JournalBackend> {
        Box::new(PostgresJournalBackend {
            url: self.url.clone(),
            state_key: Some(self.state_key.clone()),
            tls_mode: self.tls_mode,
            open: None,
        })
    }

    fn spec(&self, key: &str) -> Option<JournalSpec> {
        Some(JournalSpec::Postgres {
            key: journal_key(Some(&self.state_key), key),
            tls: self.tls_mode,
        })
    }
}

/// the `journal_key` column for journal `key`, namespaced by the state row it belongs
/// to when there is one; a key from a `JournalSpec` is already namespaced.
fn journal_key(state_key: Option<&str>, key: &str) -> String {
    match state_key {
        Some(state_key) => format!("{state_key}/{key}"),
        None => key.to_owned(),
    }
}

pub(crate) struct PostgresJournalBackend {
    url: String,
    state_key: Option<String>,
    tls_mode: PostgresTlsMode,
    // the connection `load` or `write_all` opened
    open: Option<Opened>,
}

struct Opened {
    client: Client,
    journal_key: String,
    // prepared once, so marking an op done is a single round trip
    mark_done: Statement,
}

fn describe(journal_key: Option<&str>) -> String {
    match journal_key {
        Some(journal_key) => format!("postgres table alembic_journal, key `{journal_key}`"),
        None => "postgres table alembic_journal".to_owned(),
    }
}

impl fmt::Debug for PostgresJournalBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PostgresJournalBackend")
            .field("description", &self.description())
            .finish_non_exhaustive()
    }
}

impl PostgresJournalBackend {
    /// a backend that takes the keys it is given as the `journal_key` itself.
    pub(crate) fn unscoped(url: String, tls_mode: PostgresTlsMode) -> Self {
        Self {
            url,
            state_key: None,
            tls_mode,
            open: None,
        }
    }

    fn backend_error(
        &self,
        source: impl Into<Box<dyn std::error::Error + Send + Sync>>,
    ) -> JournalError {
        JournalError::Backend {
            location: self.description(),
            source: source.into(),
        }
    }

    /// connect (once) and remember `key` as the journal this backend holds.
    async fn open(&mut self, key: &str) -> Result<()> {
        let journal_key = journal_key(self.state_key.as_deref(), key);
        let opened = match self.open.take() {
            Some(opened) => Opened {
                journal_key,
                ..opened
            },
            None => self.connect(journal_key).await?,
        };
        self.open = Some(opened);
        Ok(())
    }

    async fn connect(&self, journal_key: String) -> Result<Opened> {
        let client = connect_postgres(&self.url, self.tls_mode)
            .await
            .map_err(|err| self.backend_error(err))?;
        create_table_if_missing(
            &client,
            "CREATE TABLE IF NOT EXISTS alembic_journal (\
            journal_key TEXT NOT NULL, \
            idx INTEGER NOT NULL, \
            op_uid TEXT NOT NULL, \
            op_typename TEXT NOT NULL, \
            op_hash BIGINT NOT NULL, \
            done BOOLEAN NOT NULL DEFAULT FALSE, \
            backend_id JSONB, \
            unanswered BOOLEAN NOT NULL DEFAULT FALSE, \
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), \
            PRIMARY KEY (journal_key, idx)\
            )",
        )
        .await
        .map_err(|err| self.backend_error(err))?;
        add_unanswered_if_missing(&client)
            .await
            .map_err(|err| self.backend_error(err))?;
        let mark_done = client
            .prepare(MARK_DONE)
            .await
            .map_err(|err| self.backend_error(err))?;
        Ok(Opened {
            client,
            journal_key,
            mark_done,
        })
    }

    fn opened(&self) -> Result<&Opened> {
        self.open.as_ref().ok_or(JournalError::NotOpen)
    }
}

// postgres has no unsigned 64-bit integer; the bits round-trip through BIGINT
fn hash_to_db(hash: u64) -> i64 {
    hash as i64
}

fn hash_from_db(hash: i64) -> u64 {
    hash as u64
}

#[async_trait]
impl JournalBackend for PostgresJournalBackend {
    async fn load(&mut self, key: &str) -> Result<Option<Vec<OpWithMeta>>> {
        self.open(key).await?;
        let opened = self.opened()?;
        let rows = opened
            .client
            .query(
                "SELECT op_uid, op_typename, op_hash, done, backend_id::text, unanswered \
                 FROM alembic_journal WHERE journal_key = $1 ORDER BY idx",
                &[&opened.journal_key],
            )
            .await
            .map_err(|err| self.backend_error(err))?;
        if rows.is_empty() {
            return Ok(None);
        }
        rows.iter()
            .map(|row| {
                let op_uid: String = row.try_get(0)?;
                let op_typename: String = row.try_get(1)?;
                let op_hash: i64 = row.try_get(2)?;
                let done: bool = row.try_get(3)?;
                let backend_id: Option<String> = row.try_get(4)?;
                let unanswered: bool = row.try_get(5)?;
                let backend_id = backend_id
                    .map(|raw| serde_json::from_str::<BackendId>(&raw))
                    .transpose()?;
                Ok(OpWithMeta {
                    op_uid: Uid::parse_str(&op_uid)?,
                    op_typename: TypeName::new(op_typename),
                    op_hash: hash_from_db(op_hash),
                    done,
                    backend_id,
                    unanswered,
                })
            })
            .collect::<Result<Vec<_>, Box<dyn std::error::Error + Send + Sync>>>()
            .map(Some)
            .map_err(|err| self.backend_error(err))
    }

    async fn write_all(&mut self, key: &str, ops: &[OpWithMeta]) -> Result<()> {
        self.open(key).await?;
        let mut idxs = Vec::with_capacity(ops.len());
        let mut op_uids = Vec::with_capacity(ops.len());
        let mut op_typenames = Vec::with_capacity(ops.len());
        let mut op_hashes = Vec::with_capacity(ops.len());
        let mut dones = Vec::with_capacity(ops.len());
        let mut backend_ids = Vec::with_capacity(ops.len());
        let mut unanswered = Vec::with_capacity(ops.len());
        for (index, op) in ops.iter().enumerate() {
            idxs.push(i32::try_from(index).map_err(|err| self.backend_error(err))?);
            op_uids.push(op.op_uid.to_string());
            op_typenames.push(op.op_typename.as_str());
            op_hashes.push(hash_to_db(op.op_hash));
            dones.push(op.done);
            backend_ids.push(
                op.backend_id
                    .as_ref()
                    .map(serde_json::to_string)
                    .transpose()
                    .map_err(JournalError::Encode)?,
            );
            unanswered.push(op.unanswered);
        }

        let description = self.description();
        let to_error = |err: tokio_postgres::Error| JournalError::Backend {
            location: description.clone(),
            source: err.into(),
        };
        let Some(Opened {
            client,
            journal_key,
            ..
        }) = self.open.as_mut()
        else {
            return Err(JournalError::NotOpen);
        };
        let transaction = client.transaction().await.map_err(to_error)?;
        transaction
            .execute(
                "DELETE FROM alembic_journal WHERE journal_key = $1",
                &[&*journal_key],
            )
            .await
            .map_err(to_error)?;
        // one statement for the whole plan, rather than a round trip per op
        transaction
            .execute(
                "INSERT INTO alembic_journal \
                 (journal_key, idx, op_uid, op_typename, op_hash, done, backend_id, unanswered) \
                 SELECT $1, idx, op_uid, op_typename, op_hash, done, backend_id::jsonb, unanswered \
                 FROM unnest($2::int4[], $3::text[], $4::text[], $5::int8[], $6::bool[], $7::text[], $8::bool[]) \
                 AS t(idx, op_uid, op_typename, op_hash, done, backend_id, unanswered)",
                &[
                    &*journal_key,
                    &idxs,
                    &op_uids,
                    &op_typenames,
                    &op_hashes,
                    &dones,
                    &backend_ids,
                    &unanswered,
                ],
            )
            .await
            .map_err(to_error)?;
        transaction.commit().await.map_err(to_error)
    }

    async fn append_done(&mut self, index: usize, backend_id: Option<&BackendId>) -> Result<()> {
        let opened = self.opened()?;
        let idx = i32::try_from(index).map_err(|err| self.backend_error(err))?;
        let backend_id = backend_id
            .map(serde_json::to_string)
            .transpose()
            .map_err(JournalError::Encode)?;
        let updated = opened
            .client
            .execute(&opened.mark_done, &[&opened.journal_key, &idx, &backend_id])
            .await
            .map_err(|err| self.backend_error(err))?;
        if updated == 0 {
            return Err(self.backend_error(format!("op {index} is not in the journal")));
        }
        Ok(())
    }

    async fn append_unanswered(&mut self, indexes: &[usize]) -> Result<()> {
        let opened = self.opened()?;
        let idxs = indexes
            .iter()
            .map(|&index| i32::try_from(index))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|err| self.backend_error(err))?;
        opened
            .client
            .execute(
                "UPDATE alembic_journal SET unanswered = TRUE, updated_at = NOW() \
                 WHERE journal_key = $1 AND idx = ANY($2)",
                &[&opened.journal_key, &idxs],
            )
            .await
            .map(drop)
            .map_err(|err| self.backend_error(err))
    }

    async fn delete(self: Box<Self>) -> Result<()> {
        let Some(opened) = &self.open else {
            return Ok(());
        };
        opened
            .client
            .execute(
                "DELETE FROM alembic_journal WHERE journal_key = $1",
                &[&opened.journal_key],
            )
            .await
            .map(drop)
            .map_err(|err| self.backend_error(err))
    }

    fn description(&self) -> String {
        describe(self.open.as_ref().map(|opened| opened.journal_key.as_str()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::journal::Journal;
    use crate::Op;
    use alembic_core::Object;
    use uuid::Uuid;

    fn create_op(n: u128) -> Op {
        Op::Create {
            uid: Uid::from_u128(n),
            type_name: TypeName::new("test.item"),
            desired: Object {
                uid: Uid::from_u128(n),
                type_name: TypeName::new("test.item"),
                key: Default::default(),
                attrs: Default::default(),
                source: None,
            },
        }
    }

    /// a factory under a fresh state key, when a test database is configured.
    fn test_factory() -> Option<(String, PostgresJournalFactory)> {
        let url = std::env::var("ALEMBIC_TEST_POSTGRES_URL").ok()?;
        let state_key = format!("alembic-test-{}", Uuid::new_v4());
        Some((
            url.clone(),
            PostgresJournalFactory::new(url, state_key, PostgresTlsMode::Disable),
        ))
    }

    /// several connections create one fresh table at once, staggered so one can
    /// commit while another is still creating it. each round drops the table.
    #[tokio::test]
    async fn create_table_if_missing_tolerates_a_concurrent_creator_when_configured() {
        let Ok(url) = std::env::var("ALEMBIC_TEST_POSTGRES_URL") else {
            return;
        };
        let n = 16;
        for _ in 0..8 {
            let name = format!("alembic_race_{}", Uuid::new_v4().simple());
            let ddl = format!("CREATE TABLE IF NOT EXISTS {name} (id INTEGER PRIMARY KEY)");
            let mut tasks = Vec::with_capacity(n);
            for i in 0..n {
                let url = url.clone();
                let ddl = ddl.clone();
                tasks.push(tokio::spawn(async move {
                    let client = connect_postgres(&url, PostgresTlsMode::Disable)
                        .await
                        .unwrap();
                    tokio::time::sleep(std::time::Duration::from_micros(i as u64 * 500)).await;
                    create_table_if_missing(&client, &ddl).await.unwrap();
                }));
            }
            for task in tasks {
                task.await.unwrap();
            }
            let client = connect_postgres(&url, PostgresTlsMode::Disable)
                .await
                .unwrap();
            client
                .execute(&format!("DROP TABLE IF EXISTS {name}"), &[])
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn an_unscoped_backend_reads_the_rows_its_spec_names_when_configured() {
        let Some((url, factory)) = test_factory() else {
            return;
        };
        let ops = vec![create_op(1), create_op(2)];
        let mut journal = Journal::load_or_create_with_key(factory.open(), "k", &ops)
            .await
            .unwrap();
        journal.mark_op_as_done(&ops[0], None).await.unwrap();

        let Some(JournalSpec::Postgres { key, tls }) = factory.spec("k") else {
            panic!("a postgres factory names a postgres spec");
        };
        let backend = PostgresJournalBackend::unscoped(url, tls);
        let resumed = Journal::load_or_create_with_key(Box::new(backend), &key, &ops)
            .await
            .unwrap();
        assert_eq!(resumed.done_ops_count(), 1);
    }

    #[test]
    fn spec_names_the_row_key_open_uses() {
        let factory = PostgresJournalFactory::new(
            "postgres://unused",
            "default/x-1",
            PostgresTlsMode::Require,
        );
        assert_eq!(
            factory.spec("x-1_journal_7"),
            Some(JournalSpec::Postgres {
                key: "default/x-1/x-1_journal_7".into(),
                tls: PostgresTlsMode::Require,
            })
        );
    }

    #[test]
    fn op_hashes_above_i64_max_round_trip() {
        for hash in [0, i64::MAX as u64, i64::MAX as u64 + 1, u64::MAX] {
            assert_eq!(hash_from_db(hash_to_db(hash)), hash);
        }
    }

    #[tokio::test]
    async fn postgres_journal_resumes_done_ops_when_configured() {
        let Some((_, factory)) = test_factory() else {
            return;
        };
        let ops = vec![create_op(1), create_op(2)];
        let mut journal = Journal::load_or_create_with_key(factory.open(), "k", &ops)
            .await
            .unwrap();
        journal
            .mark_op_as_done(&ops[0], Some(&BackendId::Int(7)))
            .await
            .unwrap();
        drop(journal);

        let reloaded = Journal::load_or_create_with_key(factory.open(), "k", &ops)
            .await
            .unwrap();
        assert_eq!(reloaded.op_count(), 2);
        assert_eq!(
            reloaded
                .done_applied_ops()
                .iter()
                .map(|op| (op.uid, op.backend_id.clone()))
                .collect::<Vec<_>>(),
            vec![(Uid::from_u128(1), Some(BackendId::Int(7)))]
        );
    }

    /// in a table with the column, and in one created before it.
    #[tokio::test]
    async fn postgres_journal_remembers_an_unanswered_batch_when_configured() {
        let Some((url, factory)) = test_factory() else {
            return;
        };
        let ops = vec![create_op(1), create_op(2), create_op(3)];
        let schema = format!("alembic_old_{}", Uuid::new_v4().simple());
        let client = connect_postgres(&url, PostgresTlsMode::Disable)
            .await
            .unwrap();
        for ddl in [
            format!("CREATE SCHEMA {schema}"),
            format!(
                "CREATE TABLE {schema}.alembic_journal (journal_key TEXT NOT NULL, \
                 idx INTEGER NOT NULL, op_uid TEXT NOT NULL, op_typename TEXT NOT NULL, \
                 op_hash BIGINT NOT NULL, done BOOLEAN NOT NULL DEFAULT FALSE, \
                 backend_id JSONB, updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), \
                 PRIMARY KEY (journal_key, idx))"
            ),
        ] {
            client.execute(&ddl, &[]).await.unwrap();
        }
        let old = PostgresJournalFactory::new(
            format!("{url}?options=-csearch_path%3D{schema}"),
            "old",
            PostgresTlsMode::Disable,
        );

        for factory in [factory, old] {
            let load = || Journal::load_or_create_with_key(factory.open(), "k", &ops);
            let mut journal = load().await.unwrap();
            journal.mark_op_as_done(&ops[0], None).await.unwrap();
            assert!(!load().await.unwrap().has_unanswered_ops());
            journal.mark_ops_as_unanswered(&ops[1..]).await.unwrap();
            drop(journal);

            let mut journal = load().await.unwrap();
            assert!(journal.has_unanswered_ops());
            assert_eq!(journal.done_ops_count(), 1);
            // a journal written anew keeps what it held
            let mut backend = factory.open();
            let held = backend.load("k").await.unwrap().unwrap();
            backend.write_all("k", &held).await.unwrap();
            assert_eq!(backend.load("k").await.unwrap(), Some(held));
            journal.mark_op_as_done(&ops[1], None).await.unwrap();
            journal.delete_backing_storage().await.unwrap();
            assert!(!load().await.unwrap().has_unanswered_ops());
        }
        client
            .execute(&format!("DROP SCHEMA {schema} CASCADE"), &[])
            .await
            .unwrap();
    }

    /// such a role may read and write the rows, and postgres refuses every `ALTER TABLE` of it.
    #[tokio::test]
    async fn a_role_that_does_not_own_the_table_can_keep_a_journal_when_configured() {
        let Ok(url) = std::env::var("ALEMBIC_TEST_POSTGRES_URL") else {
            return;
        };
        // the name of the role, and of the schema with the table
        let other = format!("alembic_other_{}", Uuid::new_v4().simple());
        let in_schema = format!("{url}?options=-csearch_path%3D{other}");
        let owner = connect_postgres(&in_schema, PostgresTlsMode::Disable)
            .await
            .unwrap();
        let as_owner = |sql: String| {
            let owner = &owner;
            async move { owner.batch_execute(&sql).await.unwrap() }
        };
        as_owner(format!("CREATE ROLE {other}; CREATE SCHEMA {other}")).await;
        let factory = |url| PostgresJournalFactory::new(url, "k", PostgresTlsMode::Disable);
        // opening a journal creates the table
        factory(in_schema.clone()).open().load("k").await.unwrap();
        as_owner(format!(
            "GRANT USAGE, CREATE ON SCHEMA {other} TO {other}; \
             GRANT SELECT, INSERT, UPDATE, DELETE ON alembic_journal TO {other}"
        ))
        .await;

        let factory = factory(format!("{in_schema}%20-crole%3D{other}"));
        let ops = vec![create_op(1), create_op(2)];
        let load = || Journal::load_or_create_with_key(factory.open(), "k", &ops);
        let mut journal = load().await.unwrap();
        journal.mark_op_as_done(&ops[0], None).await.unwrap();
        journal.mark_ops_as_unanswered(&ops[1..]).await.unwrap();
        let journal = load().await.unwrap();
        assert!(journal.has_unanswered_ops());
        assert_eq!(journal.done_ops_count(), 1);

        as_owner(format!("DROP SCHEMA {other} CASCADE; DROP ROLE {other}")).await;
    }

    #[tokio::test]
    async fn postgres_journal_refuses_other_ops_under_its_key_when_configured() {
        let Some((_, factory)) = test_factory() else {
            return;
        };
        Journal::load_or_create_with_key(factory.open(), "k", &[create_op(1)])
            .await
            .unwrap();

        let err = Journal::load_or_create_with_key(factory.open(), "k", &[create_op(2)])
            .await
            .unwrap_err();
        let JournalError::OpsMismatch { location } = err else {
            panic!("expected OpsMismatch, got {err:?}");
        };
        assert!(location.contains("alembic_journal"), "got: {location}");
    }

    #[tokio::test]
    async fn postgres_journal_delete_removes_its_rows_when_configured() {
        let Some((_, factory)) = test_factory() else {
            return;
        };
        let ops = vec![create_op(1)];
        let mut journal = Journal::load_or_create_with_key(factory.open(), "k", &ops)
            .await
            .unwrap();
        journal.delete_backing_storage().await.unwrap();

        assert_eq!(factory.open().load("k").await.unwrap(), None);
    }

    #[tokio::test]
    async fn postgres_journals_under_different_state_keys_are_apart_when_configured() {
        let (Some((_, first)), Some((_, second))) = (test_factory(), test_factory()) else {
            return;
        };
        let ops = vec![create_op(1), create_op(2)];
        let mut journal = Journal::load_or_create_with_key(first.open(), "k", &ops)
            .await
            .unwrap();
        let load_other = || Journal::load_or_create_with_key(second.open(), "k", &ops);
        load_other().await.unwrap();
        journal.mark_op_as_done(&ops[0], None).await.unwrap();
        journal.mark_ops_as_unanswered(&ops[1..]).await.unwrap();

        let other = load_other().await.unwrap();
        assert_eq!(other.done_ops_count(), 0);
        assert!(!other.has_unanswered_ops());
    }

    #[tokio::test]
    async fn postgres_journal_description_leaves_out_the_url_when_configured() {
        let Some((url, factory)) = test_factory() else {
            return;
        };
        let journal = Journal::load_or_create_with_key(factory.open(), "k", &[create_op(1)])
            .await
            .unwrap();
        let description = journal.journal_storage_description().unwrap();
        assert!(!description.contains(&url), "got: {description}");
        assert!(description.contains("/k`"), "got: {description}");
        assert!(!format!("{factory:?}").contains(&url));
    }
}
