use super::{
    OsIdentityToken, PlatformFingerprint, VerifyTerminateOutcome,
    os_identity::ProcessIdentityVerifier,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    personal::{ensure_private_dir, write_restricted_file},
};
use serde::{Deserialize, Serialize};
use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::Mutex,
};

const RECORD_FILE_VERSION: u32 = 1;
const EXEC_DIR_NAME: &str = "runtime-execs";

/// 工作区内单次执行的唯一键：`(process_id, generation, exec_seq)`。
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ExecIdentityKey {
    pub process_id: String,
    pub generation: u64,
    pub exec_seq: u64,
}
impl ExecIdentityKey {
    pub fn new(process_id: impl Into<String>, generation: u64, exec_seq: u64) -> Self {
        Self {
            process_id: process_id.into(),
            generation,
            exec_seq,
        }
    }
}

/// daemon 私有可信执行记录：绝不单凭工作区 DB 中的 PID 数字授予终止权限。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrustedExecRecord {
    pub daemon_instance_id: String,
    pub workspace_id: String,
    pub workspace_lease_gen: u64,
    pub process_id: String,
    pub generation: u64,
    pub exec_seq: u64,
    pub os_pid: u32,
    pub pid_start_token: String,
    pub platform_fingerprint: PlatformFingerprint,
    pub recorded_at: String,
}
/// 对账核验目标：工作区 DB 侧提供的执行键与 OS 身份片段。
#[derive(Clone, Copy, Debug)]
pub struct TrustedExecTarget<'a> {
    pub workspace_id: &'a str,
    pub key: &'a ExecIdentityKey,
    pub os_pid: u32,
    pub pid_start_token: &'a str,
}
#[derive(Serialize)]
struct RecordFileOut<'a> {
    version: u32,
    records: &'a [TrustedExecRecord],
}
#[derive(Deserialize)]
struct RecordFileIn {
    version: u32,
    records: Vec<TrustedExecRecord>,
}
/// `<data_dir>/runtime-execs/<workspace_id>.json` 的受限权限原子存储。
pub struct TrustedExecStore {
    dir: PathBuf,
    lock: Mutex<()>,
}

impl TrustedExecStore {
    pub fn new(data_dir: &Path) -> Self {
        Self {
            dir: data_dir.join(EXEC_DIR_NAME),
            lock: Mutex::new(()),
        }
    }
    /// 幂等写入/更新当前活跃执行记录；写前校验指纹与令牌一致性。
    pub fn record_active(&self, rec: &TrustedExecRecord) -> Result<()> {
        validate_record(rec)?;
        let _guard = self.acquire()?;
        let mut records = self.load_locked(&rec.workspace_id)?;
        let target = key_of(rec);
        records.retain(|existing| key_of(existing) != target);
        records.push(rec.clone());
        self.save_locked(&rec.workspace_id, &mut records)
    }
    pub fn remove_record(&self, workspace_id: &str, key: &ExecIdentityKey) -> Result<()> {
        let _guard = self.acquire()?;
        let mut records = self.load_locked(workspace_id)?;
        let before = records.len();
        records.retain(|existing| key_of(existing) != *key);
        if records.len() == before {
            return Ok(());
        }
        self.save_locked(workspace_id, &mut records)
    }
    pub fn list_workspace_records(&self, workspace_id: &str) -> Result<Vec<TrustedExecRecord>> {
        let _guard = self.acquire()?;
        self.load_locked(workspace_id)
    }
    /// 仅当工作区键、PID 与起始令牌三者同时命中私有记录时才返回该记录。
    pub fn find_matching_record(
        &self,
        workspace_id: &str,
        key: &ExecIdentityKey,
        os_pid: u32,
        token: &str,
    ) -> Result<Option<TrustedExecRecord>> {
        let _guard = self.acquire()?;
        let records = self.load_locked(workspace_id)?;
        Ok(records.into_iter().find(|rec| {
            key_of(rec) == *key && rec.os_pid == os_pid && rec.pid_start_token == token
        }))
    }
    /// 双重匹配（DB 侧身份 + 私有记录）后交由平台验证器核验终止；缺失或失配一律拒绝。
    pub fn verify_trusted_termination(
        &self,
        verifier: &dyn ProcessIdentityVerifier,
        target: &TrustedExecTarget<'_>,
    ) -> VerifyTerminateOutcome {
        let record = match self.find_matching_record(
            target.workspace_id,
            target.key,
            target.os_pid,
            target.pid_start_token,
        ) {
            Ok(Some(record)) => record,
            Ok(None) => return refused("trusted_exec_record_missing_or_mismatch"),
            Err(err) => return refused(&format!("trusted_exec_record_read_failed: {err}")),
        };
        if record.pid_start_token != record.platform_fingerprint.derived_start_token() {
            return refused("trusted_exec_record_token_fingerprint_mismatch");
        }
        let expected = OsIdentityToken {
            os_pid: record.os_pid,
            pid_start_token: record.pid_start_token,
            platform_fingerprint: record.platform_fingerprint,
        };
        verifier.verify_and_terminate(&expected)
    }
    fn acquire(&self) -> Result<std::sync::MutexGuard<'_, ()>> {
        self.lock
            .lock()
            .map_err(|_| E::Conflict("trusted exec store lock poisoned".into()))
    }

    fn workspace_path(&self, workspace_id: &str) -> Result<PathBuf> {
        validate_workspace_id(workspace_id)?;
        Ok(self.dir.join(format!("{workspace_id}.json")))
    }

    fn load_locked(&self, workspace_id: &str) -> Result<Vec<TrustedExecRecord>> {
        let path = self.workspace_path(workspace_id)?;
        let raw = match fs::read_to_string(&path) {
            Ok(raw) => raw,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(err) => return Err(E::Io(err)),
        };
        let file: RecordFileIn = serde_json::from_str(&raw).map_err(|err| {
            E::Invalid(format!(
                "corrupt trusted exec record file for {workspace_id}: {err}"
            ))
        })?;
        if file.version != RECORD_FILE_VERSION {
            return Err(E::Invalid(format!(
                "unsupported trusted exec record version {}",
                file.version
            )));
        }
        for rec in &file.records {
            validate_record(rec)?;
            if rec.workspace_id != workspace_id {
                return Err(E::Invalid(
                    "trusted exec record workspace_id does not match file".into(),
                ));
            }
        }
        Ok(file.records)
    }

    fn save_locked(&self, workspace_id: &str, records: &mut Vec<TrustedExecRecord>) -> Result<()> {
        validate_workspace_id(workspace_id)?;
        records.sort_by_key(key_of);
        let payload = serde_json::to_string_pretty(&RecordFileOut {
            version: RECORD_FILE_VERSION,
            records,
        })
        .map_err(|err| E::Invalid(format!("encode trusted exec records failed: {err}")))?;
        ensure_private_dir(&self.dir)?;
        write_restricted_file(&self.dir, &format!("{workspace_id}.json"), &payload)?;
        Ok(())
    }
}

fn validate_workspace_id(workspace_id: &str) -> Result<()> {
    let valid = (1..=64).contains(&workspace_id.len())
        && workspace_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'));
    if !valid {
        return Err(E::Invalid(format!(
            "unsafe workspace_id for trusted exec store: {workspace_id:?}"
        )));
    }
    Ok(())
}

fn validate_record(rec: &TrustedExecRecord) -> Result<()> {
    validate_workspace_id(&rec.workspace_id)?;
    if rec.daemon_instance_id.is_empty() || rec.process_id.is_empty() || rec.recorded_at.is_empty()
    {
        return Err(E::Invalid(
            "trusted exec record missing required identity fields".into(),
        ));
    }
    if rec.os_pid == 0 {
        return Err(E::Invalid("trusted exec record has os_pid 0".into()));
    }
    if !rec.platform_fingerprint.well_formed()
        || rec.pid_start_token != rec.platform_fingerprint.derived_start_token()
    {
        return Err(E::Invalid(
            "trusted exec record fingerprint/token mismatch".into(),
        ));
    }
    Ok(())
}

fn key_of(rec: &TrustedExecRecord) -> ExecIdentityKey {
    ExecIdentityKey {
        process_id: rec.process_id.clone(),
        generation: rec.generation,
        exec_seq: rec.exec_seq,
    }
}

fn refused(reason: &str) -> VerifyTerminateOutcome {
    VerifyTerminateOutcome::RefusedUnresolved {
        reason: reason.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::runner::os_identity::mock::MockIdentityVerifier;
    use std::{sync::Arc, thread};

    fn token(pid: u32, ticks: &str) -> OsIdentityToken {
        OsIdentityToken::new(
            pid,
            PlatformFingerprint::Windows {
                creation_time_ticks: ticks.into(),
            },
        )
    }

    fn sample(
        workspace: &str,
        key: &ExecIdentityKey,
        ident: &OsIdentityToken,
    ) -> TrustedExecRecord {
        TrustedExecRecord {
            daemon_instance_id: "daemon-1".into(),
            workspace_id: workspace.into(),
            workspace_lease_gen: 3,
            process_id: key.process_id.clone(),
            generation: key.generation,
            exec_seq: key.exec_seq,
            os_pid: ident.os_pid,
            pid_start_token: ident.pid_start_token.clone(),
            platform_fingerprint: ident.platform_fingerprint.clone(),
            recorded_at: "2026-12-22T00:00:00Z".into(),
        }
    }

    fn temp_store() -> (tempfile::TempDir, TrustedExecStore) {
        let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("tempdir failed: {e}"));
        let store = TrustedExecStore::new(dir.path());
        (dir, store)
    }

    #[test]
    fn record_list_find_update_and_remove_roundtrip() {
        let (dir, store) = temp_store();
        let key1 = ExecIdentityKey::new("proc-1", 1, 1);
        let key2 = ExecIdentityKey::new("proc-2", 1, 2);
        let t1 = token(101, "111");
        let t2 = token(202, "222");
        store
            .record_active(&sample("ws-a", &key1, &t1))
            .unwrap_or_else(|e| panic!("{e}"));
        store
            .record_active(&sample("ws-a", &key2, &t2))
            .unwrap_or_else(|e| panic!("{e}"));
        let records = store
            .list_workspace_records("ws-a")
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(records.len(), 2);
        let found = store
            .find_matching_record("ws-a", &key1, 101, &t1.pid_start_token)
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(found.map(|r| r.os_pid), Some(101));
        assert!(
            store
                .find_matching_record("ws-a", &key1, 101, "wrong-token")
                .unwrap_or_else(|e| panic!("{e}"))
                .is_none()
        );
        assert!(
            store
                .find_matching_record("ws-a", &key1, 999, &t1.pid_start_token)
                .unwrap_or_else(|e| panic!("{e}"))
                .is_none()
        );
        assert!(
            store
                .find_matching_record("ws-b", &key1, 101, &t1.pid_start_token)
                .unwrap_or_else(|e| panic!("{e}"))
                .is_none()
        );
        let t1_new = token(303, "333");
        store
            .record_active(&sample("ws-a", &key1, &t1_new))
            .unwrap_or_else(|e| panic!("{e}"));
        let records = store
            .list_workspace_records("ws-a")
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(records.len(), 2);
        assert!(records.iter().any(|r| r.os_pid == 303));
        assert!(!records.iter().any(|r| r.os_pid == 101));
        store
            .remove_record("ws-a", &key2)
            .unwrap_or_else(|e| panic!("{e}"));
        store
            .remove_record("ws-a", &key2)
            .unwrap_or_else(|e| panic!("{e}"));
        let records = store
            .list_workspace_records("ws-a")
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(records.len(), 1);
        let reopened = TrustedExecStore::new(dir.path());
        let records = reopened
            .list_workspace_records("ws-a")
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(records.len(), 1);
        assert_eq!(records.first().map(|r| r.os_pid), Some(303));
    }

    #[test]
    fn unsafe_workspace_ids_and_inconsistent_records_are_rejected() {
        let (_dir, store) = temp_store();
        for bad in ["", "../evil", "a/b", "a\\b", "a b", ".", &"a".repeat(65)] {
            assert!(
                store.list_workspace_records(bad).is_err(),
                "workspace id {bad:?} must be rejected"
            );
        }
        let key = ExecIdentityKey::new("proc-1", 1, 1);
        let mut rec = sample("ws-a", &key, &token(55, "555"));
        rec.pid_start_token = "tampered".into();
        assert!(store.record_active(&rec).is_err());
        let mut zero = sample("ws-a", &key, &token(55, "555"));
        zero.os_pid = 0;
        assert!(store.record_active(&zero).is_err());
        let mut empty = sample("ws-a", &key, &token(55, "555"));
        empty.process_id.clear();
        assert!(store.record_active(&empty).is_err());
        assert!(
            store
                .list_workspace_records("ws-a")
                .unwrap_or_else(|e| panic!("{e}"))
                .is_empty()
        );
    }

    #[test]
    fn corrupt_or_wrong_version_json_is_reported_explicitly() {
        let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
        let store = TrustedExecStore::new(dir.path());
        let exec_dir = dir.path().join(EXEC_DIR_NAME);
        fs::create_dir_all(&exec_dir).unwrap_or_else(|e| panic!("{e}"));
        fs::write(exec_dir.join("ws-bad.json"), b"{not json").unwrap_or_else(|e| panic!("{e}"));
        let err = store
            .list_workspace_records("ws-bad")
            .err()
            .unwrap_or_else(|| panic!("corrupt file must fail"));
        assert!(err.to_string().contains("corrupt trusted exec record"));
        let key = ExecIdentityKey::new("proc-1", 1, 1);
        let rec = sample("ws-bad", &key, &token(1, "1"));
        assert!(store.record_active(&rec).is_err());
        assert!(store.remove_record("ws-bad", &key).is_err());
        let wrong_version = r#"{"version":99,"records":[]}"#;
        fs::write(exec_dir.join("ws-ver.json"), wrong_version).unwrap_or_else(|e| panic!("{e}"));
        assert!(store.list_workspace_records("ws-ver").is_err());
    }

    #[test]
    fn concurrent_records_are_serialized_atomically() {
        let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
        let store = Arc::new(TrustedExecStore::new(dir.path()));
        let mut handles = Vec::new();
        for worker in 0..8u32 {
            let store = Arc::clone(&store);
            handles.push(thread::spawn(move || {
                for seq in 1..=20u64 {
                    let key = ExecIdentityKey::new(format!("proc-{worker}"), 1, seq);
                    let ident = token(worker * 1000 + seq as u32 + 1, "777");
                    let mut rec = sample("ws-conc", &key, &ident);
                    rec.recorded_at = format!("2026-12-22T00:00:{seq:02}Z");
                    store
                        .record_active(&rec)
                        .unwrap_or_else(|e| panic!("record failed: {e}"));
                }
            }));
        }
        for handle in handles {
            handle.join().unwrap_or_else(|_| panic!("worker panicked"));
        }
        let records = store
            .list_workspace_records("ws-conc")
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(records.len(), 160);
        let exec_dir = dir.path().join(EXEC_DIR_NAME);
        let entries: Vec<String> = fs::read_dir(&exec_dir)
            .unwrap_or_else(|e| panic!("{e}"))
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(entries, vec!["ws-conc.json".to_owned()]);
    }

    #[test]
    fn missing_private_record_or_mismatch_refuses_termination() {
        let (_dir, store) = temp_store();
        let key = ExecIdentityKey::new("proc-1", 1, 1);
        let ident = token(4242, "999");
        let verifier = MockIdentityVerifier::new();
        verifier.register(ident.clone());
        let missing = TrustedExecTarget {
            workspace_id: "ws-missing",
            key: &key,
            os_pid: ident.os_pid,
            pid_start_token: &ident.pid_start_token,
        };
        let outcome = store.verify_trusted_termination(&verifier, &missing);
        assert!(matches!(
            outcome,
            VerifyTerminateOutcome::RefusedUnresolved { .. }
        ));
        assert_eq!(verifier.verify_calls(), 0);
        assert!(verifier.terminated_pids().is_empty());

        store
            .record_active(&sample("ws-missing", &key, &ident))
            .unwrap_or_else(|e| panic!("{e}"));
        let wrong_token = TrustedExecTarget {
            workspace_id: "ws-missing",
            key: &key,
            os_pid: ident.os_pid,
            pid_start_token: "other-token",
        };
        assert!(matches!(
            store.verify_trusted_termination(&verifier, &wrong_token),
            VerifyTerminateOutcome::RefusedUnresolved { .. }
        ));
        let other_key = ExecIdentityKey::new("proc-1", 2, 1);
        let wrong_key = TrustedExecTarget {
            workspace_id: "ws-missing",
            key: &other_key,
            os_pid: ident.os_pid,
            pid_start_token: &ident.pid_start_token,
        };
        assert!(matches!(
            store.verify_trusted_termination(&verifier, &wrong_key),
            VerifyTerminateOutcome::RefusedUnresolved { .. }
        ));
        assert_eq!(verifier.verify_calls(), 0);
        assert!(verifier.terminated_pids().is_empty());
    }

    #[test]
    fn trusted_termination_requires_both_record_and_verifier_match() {
        let (_dir, store) = temp_store();
        let key = ExecIdentityKey::new("proc-7", 4, 2);
        let ident = token(707, "123456789");
        store
            .record_active(&sample("ws-ok", &key, &ident))
            .unwrap_or_else(|e| panic!("{e}"));
        let verifier = MockIdentityVerifier::new();
        let target = TrustedExecTarget {
            workspace_id: "ws-ok",
            key: &key,
            os_pid: ident.os_pid,
            pid_start_token: &ident.pid_start_token,
        };
        let outcome = store.verify_trusted_termination(&verifier, &target);
        assert!(matches!(
            outcome,
            VerifyTerminateOutcome::RefusedUnresolved { .. }
        ));
        assert!(verifier.terminated_pids().is_empty());

        verifier.register(ident.clone());
        let outcome = store.verify_trusted_termination(&verifier, &target);
        assert_eq!(
            outcome,
            VerifyTerminateOutcome::Terminated {
                partial_cleanup: false,
                detail: None
            }
        );
        assert_eq!(verifier.terminated_pids(), vec![707]);
        assert_eq!(verifier.verify_calls(), 2);
    }
}
