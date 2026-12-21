use lockbay_store::{Blackboard, BoardError, ConnectionHealth};
use std::{
    collections::HashMap,
    ops::{Deref, DerefMut},
    path::{Path, PathBuf},
    sync::{Arc, LazyLock, Mutex, Weak},
};

#[derive(Clone, Copy, PartialEq, Eq)]
struct Fingerprint {
    user_version: i32,
    schema_version: i32,
}
impl Fingerprint {
    fn of(health: ConnectionHealth) -> Self {
        Self {
            user_version: health.user_version,
            schema_version: health.schema_version,
        }
    }
}
fn reusable(health: &ConnectionHealth) -> bool {
    health.autocommit && !health.query_only && !health.readonly
}
struct PooledBoard {
    board: Blackboard,
    fingerprint: Fingerprint,
}
type Idle = Mutex<Vec<PooledBoard>>;
static POOLS: LazyLock<Mutex<HashMap<PathBuf, Weak<Idle>>>> = LazyLock::new(Default::default);

fn canonical_key(path: &Path) -> PathBuf {
    if let Ok(full) = dunce::canonicalize(path) {
        return full;
    }
    let absolute = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    let mut missing = Vec::new();
    let mut current = absolute;
    loop {
        if let Ok(mut base) = dunce::canonicalize(&current) {
            for part in missing.iter().rev() {
                base.push(part);
            }
            return base;
        }
        let Some(name) = current.file_name().map(|name| name.to_os_string()) else {
            return path.to_path_buf();
        };
        missing.push(name);
        if !current.pop() {
            return path.to_path_buf();
        }
    }
}

struct Pin {
    pool: Arc<Idle>,
    aliases: Vec<String>,
}
fn raw_workspace(path: &Path) -> Option<String> {
    let root = path.parent()?.parent()?;
    root.to_str()
        .map(|root| lockbay_core::WorkspaceId::for_resolved_root(root).to_string())
}
#[derive(Default)]
pub(super) struct Registry(Mutex<HashMap<PathBuf, Pin>>);
impl Registry {
    pub(super) fn checkout(&self, path: &Path) -> Result<Lease, BoardError> {
        let key = canonical_key(path);
        let pool = pool_for(&key)?;
        let mut pins = self.0.lock().map_err(|_| poison())?;
        let pin = pins.entry(key).or_insert_with(|| Pin {
            pool: pool.clone(),
            aliases: Vec::new(),
        });
        pin.pool = pool.clone();
        if let Some(alias) = raw_workspace(path)
            && !pin.aliases.contains(&alias)
        {
            pin.aliases.push(alias);
        }
        drop(pins);
        borrow(pool, path)
    }
    pub(super) fn evict(&self, workspace: &str) {
        let mut pins = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let removed: Vec<_> = pins
            .extract_if(|p, pin| {
                pin.aliases.iter().any(|alias| alias == workspace)
                    || p.parent()
                        .and_then(Path::parent)
                        .and_then(Path::to_str)
                        .is_some_and(|root| {
                            lockbay_core::WorkspaceId::for_resolved_root(root).to_string()
                                == workspace
                        })
            })
            .collect();
        drop(pins);
        drop(removed);
    }
}
fn poison() -> BoardError {
    BoardError::Conflict("blackboard pool poisoned".into())
}
fn pool_for(key: &Path) -> Result<Arc<Idle>, BoardError> {
    let mut map = POOLS.lock().map_err(|_| poison())?;
    if let Some(pool) = map.get(key).and_then(Weak::upgrade) {
        return Ok(pool);
    }
    map.retain(|_, p| p.strong_count() > 0);
    let pool = Arc::new(Idle::default());
    map.insert(key.to_owned(), Arc::downgrade(&pool));
    Ok(pool)
}
pub(super) fn checkout(path: &Path) -> Result<Lease, BoardError> {
    let key = canonical_key(path);
    borrow(pool_for(&key)?, path)
}
fn open_pooled(path: &Path) -> Result<PooledBoard, BoardError> {
    let board = Blackboard::new(path)?;
    let health = board.connection_health()?;
    Ok(PooledBoard {
        board,
        fingerprint: Fingerprint::of(health),
    })
}
fn borrow(pool: Arc<Idle>, path: &Path) -> Result<Lease, BoardError> {
    let reused = pool.lock().map_err(|_| poison())?.pop();
    let pooled = if let Some(item) = reused {
        let reusable_item = item
            .board
            .connection_health()
            .is_ok_and(|health| reusable(&health) && Fingerprint::of(health) == item.fingerprint);
        if reusable_item {
            item
        } else {
            drop(item);
            open_pooled(path)?
        }
    } else {
        open_pooled(path)?
    };
    Ok(Lease {
        pool,
        board: Some(pooled),
    })
}
// The connection is exclusively owned until return. No registry or pool lock escapes checkout.
pub(super) struct Lease {
    pool: Arc<Idle>,
    board: Option<PooledBoard>,
}
impl Deref for Lease {
    type Target = Blackboard;
    fn deref(&self) -> &Blackboard {
        match &self.board {
            Some(b) => &b.board,
            None => unreachable!(),
        }
    }
}
impl DerefMut for Lease {
    fn deref_mut(&mut self) -> &mut Blackboard {
        match &mut self.board {
            Some(b) => &mut b.board,
            None => unreachable!(),
        }
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        if std::thread::panicking() {
            return;
        }
        let Some(pooled) = self.board.take() else {
            return;
        };
        let healthy = pooled
            .board
            .connection_health()
            .is_ok_and(|health| reusable(&health) && Fingerprint::of(health) == pooled.fingerprint);
        if !healthy {
            return;
        }
        match self.pool.lock() {
            Ok(mut idle) => {
                if idle.len() < 4 {
                    idle.push(pooled);
                }
            }
            Err(e) => tracing::error!("pool return: {e}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn nested_checkout_independent_paths_and_eviction() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let a = dir.path().join(".harness/blackboard.db");
        let registry = Registry::default();
        let first = registry.checkout(&a)?;
        let second = checkout(&a)?;
        assert!(Arc::ptr_eq(&first.pool, &second.pool));
        let other = registry.checkout(&dir.path().join("other/.harness/blackboard.db"))?;
        assert!(!Arc::ptr_eq(&first.pool, &other.pool));
        let weak = Arc::downgrade(&first.pool);
        drop(first);
        drop(second);
        registry.evict(
            &lockbay_core::WorkspaceId::for_resolved_root(dir.path().to_str().ok_or("path")?)
                .to_string(),
        );
        assert!(weak.upgrade().is_none());
        Ok(())
    }
    #[test]
    fn ambiguous_layout_never_opens_either_file() -> std::io::Result<()> {
        let dir = tempfile::tempdir()?;
        for zone in [".lockbay", ".harness"] {
            let root = dir.path().join(zone);
            std::fs::create_dir(&root)?;
            std::fs::write(root.join("blackboard.db"), [])?;
        }
        assert!(crate::tasks::logs::db_path(dir.path()).is_err());
        Ok(())
    }
    fn task(id: &str) -> lockbay_store::NewTask {
        lockbay_store::NewTask {
            task_id: id.into(),
            title: "t".into(),
            prompt: "p".into(),
            verify_cmd: None,
            depends_on: vec![],
            design_assets: None,
        }
    }
    #[test]
    fn pool_discards_dirty_connections_and_detects_version_or_schema_drift()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let registry = Registry::default();
        let version_path = dir.path().join("version.db");
        let mut lease = registry.checkout(&version_path)?;
        lease.create(&task("v1"))?;
        let external = rusqlite::Connection::open(&version_path)?;
        external.execute_batch("PRAGMA user_version=42;")?;
        drop(lease);
        assert!(
            registry.checkout(&version_path).is_err(),
            "changed user_version must be rejected"
        );

        let schema_path = dir.path().join("schema.db");
        let mut lease = registry.checkout(&schema_path)?;
        lease.create(&task("s1"))?;
        let external = rusqlite::Connection::open(&schema_path)?;
        external.execute_batch("DROP TABLE process_asks;")?;
        drop(lease);
        assert!(
            registry.checkout(&schema_path).is_err(),
            "dropped table must be rejected"
        );

        let snapshot_path = dir.path().join("snapshot.db");
        let mut setup = Blackboard::new(&snapshot_path)?;
        setup.create(&task("snap"))?;
        drop(setup);
        let mut lease = registry.checkout(&snapshot_path)?;
        *lease = Blackboard::read_snapshot(&snapshot_path)?;
        drop(lease);
        let mut next = registry.checkout(&snapshot_path)?;
        assert_eq!(
            next.list()?.len(),
            1,
            "read-only snapshot must not be pooled"
        );
        next.delete("snap")?;
        Ok(())
    }
    #[test]
    fn pool_key_is_normalized_for_path_aliases() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let harness = dir.path().join(".harness");
        std::fs::create_dir_all(&harness)?;
        let registry = Registry::default();
        let direct = harness.join("blackboard.db");
        let alias = harness.join("..").join(".harness").join("blackboard.db");
        let first = registry.checkout(&direct)?;
        let second = registry.checkout(&alias)?;
        assert!(Arc::ptr_eq(&first.pool, &second.pool));
        Ok(())
    }
}
