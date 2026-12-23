use super::redaction::redact_text;
use crate::artifacts::{ArtifactError as E, Result};
use lockbay_core::{ReviewVerdict, ReviewVerdictStatus};

pub(super) fn parse_verdict_status(raw: &str) -> Result<ReviewVerdictStatus> {
    match raw.trim().to_ascii_uppercase().as_str() {
        "PASS" => Ok(ReviewVerdictStatus::Pass),
        "NEEDS_FIX" => Ok(ReviewVerdictStatus::NeedsFix),
        _ => Err(E::Invalid(format!(
            "Unsupported verdict status '{raw}'; expected pass or needs_fix"
        ))),
    }
}

pub(super) fn sanitize_verdict(verdict: &mut ReviewVerdict) {
    verdict.summary = redact_text(&verdict.summary);
    for finding in &mut verdict.findings {
        finding.message = redact_text(&finding.message);
        finding.location = finding.location.take().map(|l| redact_text(&l));
    }
}
