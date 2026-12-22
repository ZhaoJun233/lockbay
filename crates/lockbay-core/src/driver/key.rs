use crate::{GoalId, ProcessId};
use serde::{Deserialize, Serialize};

/// 单次执行的纯值标识：绑定目标、进程、换代与执行序号。
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ExecKey {
    pub goal_id: GoalId,
    pub process_id: ProcessId,
    pub generation: u32,
    pub exec_seq: u64,
}

impl ExecKey {
    pub fn new(goal_id: GoalId, process_id: ProcessId, generation: u32, exec_seq: u64) -> Self {
        Self {
            goal_id,
            process_id,
            generation,
            exec_seq,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ExecKey;
    use crate::InvalidId;
    use crate::test_support::roundtrip;

    #[test]
    fn exec_key_exposes_ids_and_serde_roundtrips() -> Result<(), InvalidId> {
        let key = ExecKey::new("goal-1".parse()?, "proc_1".parse()?, 2, 9);
        assert_eq!(key.goal_id.as_str(), "goal-1");
        assert_eq!(key.process_id.as_str(), "proc_1");
        assert_eq!(key.generation, 2);
        assert_eq!(key.exec_seq, 9);
        assert_eq!(roundtrip(&key).ok(), Some(key));
        Ok(())
    }
}
