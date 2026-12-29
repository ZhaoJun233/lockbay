use super::{Capture, NoteRequest};
use regex::Regex;
use std::{collections::BTreeMap, sync::LazyLock};
pub(super) fn scrub(s: &str, keys: &[String]) -> String {
    static SECRET: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)\b((?:__(?:lockbay|harness)_preview_(?:token|auth(?:_\d+)?)|access_token|api_key|password)=)[^&\s#;\x22'<>]+|\b(Bearer\s+)[a-z0-9._~+/-]+=*").unwrap_or_else(|_|unreachable!())
    });
    let mut text = s.to_owned();
    for k in keys {
        text = text.replace(k, "[REDACTED]");
    }
    SECRET.replace_all(&text, "${1}${2}[REDACTED]").into_owned()
}

#[cfg(test)]
#[test]
fn redacts_both_generations_of_preview_credentials() {
    for prefix in ["lockbay", "harness"] {
        for key in ["token", "auth_8765"] {
            let name = format!("__{prefix}_preview_{key}");
            assert_eq!(
                scrub(&format!("{name}=private"), &[]),
                format!("{name}=[REDACTED]")
            );
        }
    }
}
pub(super) fn fields(req: &mut NoteRequest, cap: &mut Capture, keys: &[String]) {
    let clean = |s: &mut String| *s = scrub(s, keys);
    for s in [
        &mut req.page_url,
        &mut req.selector,
        &mut req.outer_html,
        &mut req.text_summary,
        &mut req.user_note,
    ] {
        clean(s);
    }
    req.computed_styles = std::mem::take(&mut req.computed_styles)
        .into_iter()
        .map(|(k, v)| (scrub(&k, keys), scrub(&v, keys)))
        .collect::<BTreeMap<_, _>>();
    for s in req
        .console_errors
        .iter_mut()
        .chain(&mut cap.console)
        .chain(&mut cap.network)
        .chain(&mut cap.warning)
    {
        clean(s);
    }
    if let Some(h) = &mut req.source_hint {
        if h.file_name
            .split(['/', '\\'])
            .any(lockbay_core::sensitive_name)
        {
            h.file_name = "[REDACTED]".into();
        } else {
            clean(&mut h.file_name);
        }
        if let Some(n) = &mut h.component_name {
            clean(n);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn scrubs_warning_alongside_logs() -> serde_json::Result<()> {
        let mut req: NoteRequest = serde_json::from_value(serde_json::json!({
            "viewport":{"width":10,"height":10},
            "bounding_rect":{"x":0,"y":0,"width":1,"height":1},
            "selector":"h1","user_note":"test"
        }))?;
        let mut cap = Capture {
            warning: Some("known-secret api_key=fake-token Bearer secret".into()),
            ..Default::default()
        };
        fields(&mut req, &mut cap, &["known-secret".into()]);
        assert_eq!(
            cap.warning.as_deref(),
            Some("[REDACTED] api_key=[REDACTED] Bearer [REDACTED]")
        );
        Ok(())
    }
}
