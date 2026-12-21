use super::{rpc_wire::TranscriptEventView, service::AgentOsKernel};
use crate::{
    artifacts::Result,
    tasks::{logs::db_path, map_board_err},
};
use lockbay_core::GoalId;
use lockbay_store::transcript_page::TranscriptPageQuery;
use std::path::Path;

impl AgentOsKernel {
    pub fn list_transcript_page(
        &self,
        repo_root: &Path,
        goal_id: &GoalId,
        query: &TranscriptPageQuery,
    ) -> Result<Vec<TranscriptEventView>> {
        let db = db_path(repo_root)?;
        let board = self.inner.boards.checkout(&db).map_err(map_board_err)?;
        let rows = board
            .list_transcript_page(goal_id, query)
            .map_err(map_board_err)?;
        Ok(rows.into_iter().map(TranscriptEventView::from).collect())
    }

    pub fn latest_transcript_seq(&self, repo_root: &Path, goal_id: &GoalId) -> Result<i64> {
        let db = db_path(repo_root)?;
        let board = self.inner.boards.checkout(&db).map_err(map_board_err)?;
        board.latest_transcript_seq(goal_id).map_err(map_board_err)
    }
}
