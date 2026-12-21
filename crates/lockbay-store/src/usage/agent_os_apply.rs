use super::{Charge, Usage, agent_os::read_goal_usage, charge};
use crate::{Blackboard, BoardError, StoreError, goals::require_goal, processes::require_process};
use lockbay_core::{GoalId, ProcessId};
use rusqlite::{OptionalExtension, TransactionBehavior, params};

pub struct UsageRequest<'a> {
    pub goal_id: &'a GoalId,
    pub process_id: &'a ProcessId,
    pub request_id: &'a str,
    pub tokens: Option<i64>,
    pub cost: Option<Charge>,
}

pub enum UsageApply {
    Applied(Usage),
    Duplicate(Usage),
}

fn conflict() -> BoardError {
    BoardError::Conflict("Usage request or settlement conflict".into())
}

fn merge_opt<T: Eq>(old: Option<T>, new: Option<T>) -> Result<Option<T>, BoardError> {
    if old.is_some() && new.is_some() && old != new {
        return Err(conflict());
    }
    Ok(old.or(new))
}

/// 写入结算字段并校验恰好影响一行且回读结果与预期一致；失败由调用方回滚事务。
fn write_settlement(
    tx: &rusqlite::Transaction<'_>,
    request: &UsageRequest<'_>,
    tokens: Option<i64>,
    cost: Option<&Charge>,
) -> Result<(), BoardError> {
    let changed = tx
        .execute(
            "UPDATE process_meter_requests SET tokens=?3,currency=?4,minor=?5 \
             WHERE process_id=?1 AND request_id=?2;",
            params![
                request.process_id.as_str(),
                request.request_id,
                tokens,
                cost.map(|value| &value.currency),
                cost.map(|value| value.minor),
            ],
        )
        .map_err(StoreError::from)?;
    if changed != 1 {
        return Err(BoardError::Conflict(format!(
            "Usage settlement update affected {changed} rows"
        )));
    }
    let stored: Option<(Option<i64>, Option<Charge>)> = tx
        .query_row(
            "SELECT tokens,currency,minor FROM process_meter_requests \
             WHERE process_id=?1 AND request_id=?2;",
            [request.process_id.as_str(), request.request_id],
            |row| Ok((row.get(0)?, charge(row)?)),
        )
        .optional()
        .map_err(StoreError::from)?;
    if stored != Some((tokens, cost.cloned())) {
        return Err(BoardError::Conflict(
            "Usage settlement write verification failed".into(),
        ));
    }
    Ok(())
}

impl Blackboard {
    /// 单事务完成准入与结算：同一请求仅准入未结算时允许补写并在补写后返回 Applied。
    pub fn apply_process_usage(
        &mut self,
        request: &UsageRequest<'_>,
    ) -> Result<UsageApply, BoardError> {
        let tokens = request.tokens;
        let cost = request.cost.clone();
        if (tokens.is_none() && cost.is_none())
            || tokens.is_some_and(|amount| amount < 0)
            || cost.as_ref().is_some_and(|charge| !charge.valid(0))
        {
            return Err(BoardError::Validation("Invalid actual usage".into()));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::from)?;
        let goal = require_goal(&tx, request.goal_id)?;
        let proc = require_process(&tx, request.process_id)?;
        if proc.goal_id != *request.goal_id {
            return Err(conflict());
        }
        let existing = tx
            .query_row(
                "SELECT tokens,currency,minor,goal_id FROM process_meter_requests \
                 WHERE process_id = ?1 AND request_id = ?2;",
                [request.process_id.as_str(), request.request_id],
                |row| {
                    Ok((
                        row.get::<_, String>(3)?,
                        row.get::<_, Option<i64>>(0)?,
                        charge(row)?,
                    ))
                },
            )
            .optional()
            .map_err(StoreError::from)?;
        if let Some((goal_raw, previous, billed)) = existing {
            let goal_id: GoalId = crate::goals::parse_col(&goal_raw, "goal_id")?;
            if goal_id != *request.goal_id {
                return Err(conflict());
            }
            let changed =
                (previous.is_none() && tokens.is_some()) || (billed.is_none() && cost.is_some());
            let merged_tokens = merge_opt(previous, tokens)?;
            let merged_cost = merge_opt(billed, cost)?;
            let before = read_goal_usage(&tx, request.goal_id)?;
            if !changed {
                return Ok(UsageApply::Duplicate(before));
            }
            if let (Some(limit), Some(actual)) = (&before.limits.cost, &merged_cost)
                && limit.currency != actual.currency
            {
                return Err(conflict());
            }
            let merged_cost = merged_cost.as_ref();
            write_settlement(&tx, request, merged_tokens, merged_cost)?;
            let updated = read_goal_usage(&tx, request.goal_id)?;
            tx.commit().map_err(StoreError::from)?;
            return Ok(UsageApply::Applied(updated));
        }
        let usage = read_goal_usage(&tx, request.goal_id)?;
        if goal.state.is_terminal()
            || !proc.state.is_live()
            || usage.pending()
            || usage.exhausted()
            || request.request_id.is_empty()
            || request.request_id.len() > 128
            || !request.request_id.bytes().all(|b| b.is_ascii_graphic())
        {
            return Err(conflict());
        }
        if let (Some(limit), Some(actual)) = (&usage.limits.cost, &cost)
            && limit.currency != actual.currency
        {
            return Err(conflict());
        }
        let inserted = tx
            .execute(
                "INSERT INTO process_meter_requests(request_id,goal_id,process_id) \
                 VALUES(?1,?2,?3) ON CONFLICT(request_id) DO NOTHING;",
                params![
                    request.request_id,
                    request.goal_id.as_str(),
                    request.process_id.as_str()
                ],
            )
            .map_err(StoreError::from)?;
        if inserted != 1 {
            return Err(conflict());
        }
        let cost = cost.as_ref();
        write_settlement(&tx, request, tokens, cost)?;
        let updated = read_goal_usage(&tx, request.goal_id)?;
        tx.commit().map_err(StoreError::from)?;
        Ok(UsageApply::Applied(updated))
    }
}
