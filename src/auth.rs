use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::clock::now_ms;
use crate::config::MAX_ACTIVE_KEYS;
use crate::db::queries::{self, ApiKeyRecord};
use crate::db::DbManager;

#[allow(dead_code)]
#[derive(Debug, Clone)]
pub struct ApiKeyMetadata {
    pub id: String,
    pub app_name: String,
    pub expires_at: Option<i64>,
    pub is_revoked: bool,
}

#[derive(Debug, thiserror::Error)]
pub enum AuthError {
    #[error("Missing x-api-key authentication header")]
    MissingKey,
    #[error("Invalid or unrecognized API key")]
    InvalidKey,
    #[error("API key has expired")]
    ExpiredKey,
    #[error("API key has been revoked")]
    RevokedKey,
    #[error("Maximum active API key quota reached (limit: {0})")]
    QuotaExceeded(usize),
    #[error("Database error: {0}")]
    DatabaseError(String),
}

/// API keys live only in SQLite; there is no in-memory key cache.
///
/// Every check reads the key's row, so a key revoked or created by any process
/// (including the `mso key` CLI, which opens its own connection) takes effect
/// on the very next request. A failed lookup rejects the request: auth fails
/// closed.
#[derive(Clone)]
pub struct AuthManager {
    db: DbManager,
}

impl AuthManager {
    pub fn new(db: DbManager) -> Self {
        Self { db }
    }

    pub async fn authenticate(&self, raw_key: &str) -> Result<ApiKeyMetadata, AuthError> {
        let raw_key = raw_key.trim();
        if raw_key.is_empty() {
            return Err(AuthError::MissingKey);
        }
        let hash = hash_key(raw_key);
        let rec = self
            .db
            .call_auth(move |conn| queries::get_key_by_hash(conn, &hash))
            .await
            .map_err(|e| AuthError::DatabaseError(e.to_string()))?
            .ok_or(AuthError::InvalidKey)?;
        check_key(rec, now_ms())
    }

    pub fn create_key(
        &self,
        app_name: &str,
        ttl_ms: Option<i64>,
    ) -> Result<(String, String), AuthError> {
        let active_count = self
            .db
            .with_conn(|conn| queries::count_active_keys(conn))
            .map_err(|e| AuthError::DatabaseError(e.to_string()))?;

        if active_count >= MAX_ACTIVE_KEYS {
            return Err(AuthError::QuotaExceeded(MAX_ACTIVE_KEYS));
        }

        let id = format!("key_{}", Uuid::new_v4().simple());
        let raw_secret = format!("pnl_live_{}", Uuid::new_v4().simple());
        let key_hash = hash_key(&raw_secret);

        let now = now_ms();

        let expires_at = ttl_ms.map(|ttl| now + ttl);

        self.db
            .with_conn(|conn| {
                queries::insert_api_key(conn, &id, app_name, &key_hash, now, expires_at)
            })
            .map_err(|e| AuthError::DatabaseError(e.to_string()))?;

        Ok((id, raw_secret))
    }

    pub fn revoke_key(&self, id: &str) -> Result<bool, AuthError> {
        let revoked = self
            .db
            .with_conn(|conn| queries::revoke_api_key(conn, id))
            .map_err(|e| AuthError::DatabaseError(e.to_string()))?;

        Ok(revoked)
    }

    pub fn list_keys(&self) -> Result<Vec<ApiKeyRecord>, AuthError> {
        self.db
            .with_conn(|conn| queries::list_all_keys(conn))
            .map_err(|e| AuthError::DatabaseError(e.to_string()))
    }
}

fn check_key(rec: ApiKeyRecord, now: i64) -> Result<ApiKeyMetadata, AuthError> {
    if rec.is_revoked {
        return Err(AuthError::RevokedKey);
    }
    if rec.expires_at.is_some_and(|exp| now >= exp) {
        return Err(AuthError::ExpiredKey);
    }
    Ok(ApiKeyMetadata {
        id: rec.id,
        app_name: rec.app_name,
        expires_at: rec.expires_at,
        is_revoked: rec.is_revoked,
    })
}

pub fn hash_key(raw_key: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(raw_key.as_bytes());
    hex::encode(hasher.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_auth_workflow() {
        let db = DbManager::in_memory().unwrap();
        let auth = AuthManager::new(db);

        // 1. Create key
        let (id, secret) = auth.create_key("test-app", Some(60_000)).unwrap();
        assert!(id.starts_with("key_"));
        assert!(secret.starts_with("pnl_live_"));

        // 2. Authenticate valid key
        let meta = auth.authenticate(&secret).await.unwrap();
        assert_eq!(meta.id, id);
        assert_eq!(meta.app_name, "test-app");

        // 3. Authenticate invalid key
        assert!(matches!(auth.authenticate("invalid_key").await, Err(AuthError::InvalidKey)));

        // 4. Revoke key
        let revoked = auth.revoke_key(&id).unwrap();
        assert!(revoked);

        // 5. Authenticate revoked key
        assert!(matches!(auth.authenticate(&secret).await, Err(AuthError::RevokedKey)));
    }

    #[test]
    fn test_quota_limit() {
        let db = DbManager::in_memory().unwrap();
        let auth = AuthManager::new(db);

        for i in 0..MAX_ACTIVE_KEYS {
            let res = auth.create_key(&format!("app_{}", i), None);
            assert!(res.is_ok());
        }

        // 101th key should fail quota
        let overflow = auth.create_key("overflow", None);
        assert!(matches!(overflow, Err(AuthError::QuotaExceeded(_))));
    }

    fn temp_db_path() -> String {
        std::env::temp_dir()
            .join(format!("mso-auth-test-{}.db", Uuid::new_v4().simple()))
            .to_string_lossy()
            .into_owned()
    }

    /// The server and the `mso key` CLI are separate processes with separate
    /// connections to one file. Changes made by the CLI apply immediately.
    #[tokio::test]
    async fn test_cli_changes_apply_to_running_server_immediately() {
        let path = temp_db_path();
        let server = AuthManager::new(DbManager::new(&path).unwrap());
        let cli = AuthManager::new(DbManager::new(&path).unwrap());

        let (id, secret) = cli.create_key("new-app", None).unwrap();
        assert!(server.authenticate(&secret).await.is_ok(), "new key works without restart");

        assert!(cli.revoke_key(&id).unwrap());
        assert!(
            matches!(server.authenticate(&secret).await, Err(AuthError::RevokedKey)),
            "revoked key still accepted by the running server"
        );
        for ext in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{}", path, ext));
        }
    }

    #[test]
    fn test_key_is_expired_at_its_expiry_instant() {
        let rec = || ApiKeyRecord {
            id: "k".into(),
            app_name: "a".into(),
            key_hash: "h".into(),
            created_at: 0,
            expires_at: Some(1_000),
            is_revoked: false,
        };
        assert!(check_key(rec(), 999).is_ok());
        assert!(matches!(check_key(rec(), 1_000), Err(AuthError::ExpiredKey)));
    }

    #[tokio::test]
    async fn test_expired_key_rejected() {
        let db = DbManager::in_memory().unwrap();
        let auth = AuthManager::new(db);
        let (_, secret) = auth.create_key("short", Some(-1)).unwrap();
        assert!(matches!(auth.authenticate(&secret).await, Err(AuthError::ExpiredKey)));
    }
}
