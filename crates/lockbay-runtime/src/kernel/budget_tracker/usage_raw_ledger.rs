use super::{
    usage_decimal::{
        NANO_PER_MINOR, accumulate_minor, cost_precision, cost_report, parse_usd_nano,
        same_currency,
    },
    usage_state::{AppliedRawCost, ProcessUsageState},
};
use lockbay_core::driver::DriverRawCost;
use lockbay_core::{ProcessId, UsagePrecision, UsageSettlement};
use lockbay_store::{BoardError, usage::UsageRequestRecord};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    path::{Path, PathBuf},
    sync::{
        LazyLock, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

const LEDGER_VERSION: u32 = 1;
static LEDGER_LOCK: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));
static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

pub(super) struct RawArgs<'a> {
    pub(super) request_id: &'a str,
    pub(super) raw: &'a DriverRawCost,
    pub(super) snapshot: Option<&'a UsageRequestRecord>,
    pub(super) existing: Option<(String, i128)>,
}

pub(super) struct RawResolution {
    pub(super) residual: Option<(String, i128)>,
    pub(super) applied: Option<AppliedRawCost>,
}

/// 仅在确认为同一原始读数的幂等重放时复用已落库金额；同精度异值/降级显式冲突，升级回退旧残差重算。
pub(super) fn resolve_raw_cost(
    state: &mut ProcessUsageState,
    adjusted: &mut UsageSettlement,
    args: RawArgs<'_>,
    db: &Path,
    proc_id: &ProcessId,
) -> Result<RawResolution, BoardError> {
    let RawArgs {
        request_id,
        raw,
        snapshot,
        existing,
    } = args;
    let Some(nano) = parse_usd_nano(&raw.decimal) else {
        return Ok(RawResolution {
            residual: existing,
            applied: None,
        });
    };
    let currency = raw.currency.clone();
    let precision = cost_precision(&adjusted.cost);
    let previous = match state.applied_raw_costs.get(request_id) {
        Some(record) => Some(record.clone()),
        None if snapshot.is_some() => match load_record(db, proc_id, request_id)? {
            Some(record) => {
                state
                    .applied_raw_costs
                    .insert(request_id.to_owned(), record.clone());
                Some(record)
            }
            None => None,
        },
        None => None,
    };
    if let Some(prev) = previous.as_ref() {
        if precision == prev.precision {
            if prev.currency == currency && prev.raw_nano == nano {
                adjusted.cost = match snapshot {
                    Some(record) if same_currency(&record.cost, &currency) => record.cost.clone(),
                    _ => cost_report(&currency, precision, prev.applied_minor),
                };
                return Ok(RawResolution {
                    residual: existing,
                    applied: None,
                });
            }
            return Err(BoardError::Conflict(format!(
                "raw usage cost conflict for request {request_id}"
            )));
        }
        if precision < prev.precision {
            return Err(BoardError::Conflict(
                "Usage cost precision downgrade rejected".into(),
            ));
        }
        if prev.currency != currency {
            return Err(BoardError::Conflict(
                "Cross-currency usage overwrite rejected".into(),
            ));
        }
    }
    let mut residual = state.residual.get(&currency).copied().unwrap_or(0);
    if let Some(prev) = previous.as_ref().filter(|item| item.currency == currency) {
        let old_contribution = prev
            .raw_nano
            .saturating_sub(i128::from(prev.applied_minor).saturating_mul(NANO_PER_MINOR));
        residual = residual.saturating_sub(old_contribution);
    }
    let minor = accumulate_minor(&mut residual, nano);
    adjusted.cost = cost_report(&currency, precision, minor);
    Ok(RawResolution {
        residual: Some((currency.clone(), residual)),
        applied: Some(AppliedRawCost {
            currency,
            raw_nano: nano,
            precision,
            applied_minor: minor,
        }),
    })
}

#[derive(Serialize, Deserialize)]
struct LedgerFile {
    version: u32,
    records: Vec<LedgerEntry>,
}

#[derive(Serialize, Deserialize)]
struct LedgerEntry {
    process_id: String,
    request_id: String,
    currency: String,
    raw_nano: String,
    precision: UsagePrecision,
    applied_minor: i64,
}

fn ledger_path(db: &Path) -> PathBuf {
    let mut name = db
        .file_name()
        .map(|name| name.to_os_string())
        .unwrap_or_default();
    name.push(".raw_costs.json");
    db.with_file_name(name)
}

fn invalid(detail: impl std::fmt::Display) -> BoardError {
    BoardError::Validation(format!("raw cost ledger: {detail}"))
}

fn read_file(path: &Path) -> Result<LedgerFile, BoardError> {
    if !path.exists() {
        return Ok(LedgerFile {
            version: LEDGER_VERSION,
            records: Vec::new(),
        });
    }
    let text = fs::read_to_string(path).map_err(invalid)?;
    let ledger: LedgerFile = serde_json::from_str(&text).map_err(invalid)?;
    if ledger.version != LEDGER_VERSION {
        return Err(invalid(format!("unsupported version {}", ledger.version)));
    }
    Ok(ledger)
}

fn entry_record(entry: &LedgerEntry) -> Result<AppliedRawCost, BoardError> {
    let raw_nano = entry.raw_nano.parse::<i128>().map_err(invalid)?;
    Ok(AppliedRawCost {
        currency: entry.currency.clone(),
        raw_nano,
        precision: entry.precision,
        applied_minor: entry.applied_minor,
    })
}

pub(super) fn load_process_records(
    db: &Path,
    proc_id: &ProcessId,
) -> Result<Vec<(String, AppliedRawCost)>, BoardError> {
    let path = ledger_path(db);
    let _guard = LEDGER_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let ledger = read_file(&path)?;
    ledger
        .records
        .iter()
        .filter(|entry| entry.process_id == proc_id.as_str())
        .map(|entry| Ok((entry.request_id.clone(), entry_record(entry)?)))
        .collect()
}

pub(super) fn load_record(
    db: &Path,
    proc_id: &ProcessId,
    request_id: &str,
) -> Result<Option<AppliedRawCost>, BoardError> {
    let path = ledger_path(db);
    let _guard = LEDGER_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let ledger = read_file(&path)?;
    ledger
        .records
        .iter()
        .find(|entry| entry.process_id == proc_id.as_str() && entry.request_id == request_id)
        .map(entry_record)
        .transpose()
}

pub(super) fn store_record(
    db: &Path,
    proc_id: &ProcessId,
    request_id: &str,
    record: &AppliedRawCost,
) -> Result<(), BoardError> {
    let path = ledger_path(db);
    let _guard = LEDGER_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let mut ledger = read_file(&path)?;
    let entry = LedgerEntry {
        process_id: proc_id.as_str().to_owned(),
        request_id: request_id.to_owned(),
        currency: record.currency.clone(),
        raw_nano: record.raw_nano.to_string(),
        precision: record.precision,
        applied_minor: record.applied_minor,
    };
    if let Some(existing) = ledger
        .records
        .iter_mut()
        .find(|item| item.process_id == entry.process_id && item.request_id == entry.request_id)
    {
        *existing = entry;
    } else {
        ledger.records.push(entry);
    }
    let bytes = serde_json::to_vec(&ledger).map_err(invalid)?;
    let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = path.with_extension(format!("tmp-{}-{seq}", std::process::id()));
    if let Err(error) = fs::write(&tmp, &bytes) {
        let _ = fs::remove_file(&tmp);
        return Err(invalid(error));
    }
    if let Err(error) = fs::rename(&tmp, &path) {
        let _ = fs::remove_file(&tmp);
        return Err(invalid(error));
    }
    Ok(())
}
