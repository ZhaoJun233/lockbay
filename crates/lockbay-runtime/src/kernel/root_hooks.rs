use super::{
    child_monitor::{ExecBlueprint, spawn_exec_child},
    exec_handle::{RunningHook, TurnLauncher, TurnRequest, TurnStart, update_running_state},
    model::authorize_root_cfg,
    service::KernelInner,
};
use crate::artifacts::ArtifactError as E;
use std::sync::Arc;

pub(super) fn running_hook(inner: &Arc<KernelInner>) -> Arc<RunningHook> {
    let weak = Arc::downgrade(inner);
    Arc::new(move |cfg, proc_id| {
        if let Some(inner) = weak.upgrade()
            && !inner.is_shutting_down()
        {
            update_running_state(&inner, cfg, proc_id);
        }
    })
}

pub(super) fn turn_launcher(inner: &Arc<KernelInner>) -> Arc<TurnLauncher> {
    let weak = Arc::downgrade(inner);
    Arc::new(move |req: &TurnRequest<'_>| {
        let Some(inner) = weak.upgrade() else {
            return Err(E::Conflict("Kernel is shutting down".into()));
        };
        authorize_root_cfg(req.cfg)?;
        let reservation = inner
            .spawning
            .reserve_root(req.proc_id.clone(), req.cfg.goal_id.clone())?;
        let started = spawn_exec_child(&ExecBlueprint {
            inner: &inner,
            cfg: req.cfg,
            proc_id: req.proc_id,
            cwd: req.cwd,
            generation: req.generation,
            exec_seq: req.exec_seq,
            initial: req.input,
        });
        let started = match started {
            Ok(started) => started,
            Err(err) => {
                drop(reservation);
                return Err(err);
            }
        };
        Ok(TurnStart {
            started,
            reservation,
        })
    })
}
