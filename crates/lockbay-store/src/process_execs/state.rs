use crate::{BoardError, StoreError};
use serde::{Deserialize, Serialize};
use std::io;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProcessExecState {
    Launching,
    Active,
    Exited,
    Terminated,
    Unresolved,
    Reconciled,
}

impl ProcessExecState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Launching => "launching",
            Self::Active => "active",
            Self::Exited => "exited",
            Self::Terminated => "terminated",
            Self::Unresolved => "unresolved",
            Self::Reconciled => "reconciled",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, BoardError> {
        Self::from_raw(raw)
            .ok_or_else(|| BoardError::Validation(format!("invalid process exec state: {raw}")))
    }

    fn from_raw(raw: &str) -> Option<Self> {
        match raw {
            "launching" => Some(Self::Launching),
            "active" => Some(Self::Active),
            "exited" => Some(Self::Exited),
            "terminated" => Some(Self::Terminated),
            "unresolved" => Some(Self::Unresolved),
            "reconciled" => Some(Self::Reconciled),
            _ => None,
        }
    }

    pub(super) fn parse_col(raw: &str) -> Result<Self, StoreError> {
        Self::from_raw(raw).ok_or_else(|| {
            StoreError::Io(io::Error::other(format!(
                "invalid process exec state: {raw}"
            )))
        })
    }
}
