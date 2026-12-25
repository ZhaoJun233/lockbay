use crate::{
    Result,
    production::{check_formatting, test_only, visit_production},
};
use proc_macro2::Span;
use std::{collections::BTreeSet, fs, path::Path};
use syn::{
    Attribute, Expr, ImplItem, ImplItemFn, Item, Signature, Stmt, Visibility,
    spanned::Spanned,
    visit::{self, Visit},
};
use walkdir::WalkDir;

#[derive(Default)]
struct Audit {
    test_lines: BTreeSet<usize>,
    errors: Vec<String>,
}

impl Audit {
    fn limit(&mut self, span: Span, label: &str, count: usize, max: usize) {
        if count > max {
            self.errors
                .push(format!("{}: {label} ({count} > {max})", span.start().line));
        }
    }

    fn module(&mut self, items: &[Item], span: Span) {
        let count = items
            .iter()
            .filter(|item| match item {
                Item::Fn(f) => matches!(f.vis, Visibility::Public(_)) && f.sig.ident != "new",
                _ => false,
            })
            .count();
        self.limit(span, "public functions per module", count, 5);
    }
}

fn getter(method: &ImplItemFn) -> bool {
    let receiver = method.sig.receiver();
    matches!(receiver, Some(r) if r.reference.is_some() && r.mutability.is_none())
        && method.sig.inputs.len() == 1
        && matches!(&method.block.stmts[..], [Stmt::Expr(expr, None)] if field_of_self(expr))
}

fn field_of_self(expr: &Expr) -> bool {
    match expr {
        Expr::Reference(r) => r.mutability.is_none() && field_of_self(&r.expr),
        Expr::Field(f) => matches!(f.base.as_ref(), Expr::Path(p) if p.path.is_ident("self")),
        _ => false,
    }
}

impl<'ast> Visit<'ast> for Audit {
    visit_production!(visit_item_extern_crate: ItemExternCrate);

    fn visit_attribute(&mut self, attr: &'ast Attribute) {
        check_formatting(&attr.meta, &mut self.errors);
        visit::visit_attribute(self, attr);
    }

    fn visit_item_mod(&mut self, module: &'ast syn::ItemMod) {
        if test_only(&module.attrs) {
            let first = module.attrs.first().map_or(module.span(), Spanned::span);
            self.test_lines
                .extend(first.start().line..=module.span().end().line);
            return;
        }
        if let Some((_, items)) = &module.content {
            self.module(items, module.span());
        }
        visit::visit_item_mod(self, module);
    }

    fn visit_signature(&mut self, signature: &'ast Signature) {
        self.limit(
            signature.ident.span(),
            "parameters (including self)",
            signature.inputs.len() + usize::from(signature.variadic.is_some()),
            5,
        );
        visit::visit_signature(self, signature);
    }

    fn visit_item_impl(&mut self, block: &'ast syn::ItemImpl) {
        if test_only(&block.attrs) {
            return;
        }
        let count = block
            .items
            .iter()
            .filter(|item| match item {
                ImplItem::Fn(f) => {
                    matches!(f.vis, Visibility::Public(_)) && f.sig.ident != "new" && !getter(f)
                }
                _ => false,
            })
            .count();
        self.limit(block.span(), "public methods per impl", count, 5);
        visit::visit_item_impl(self, block);
    }
}

fn inspect(source: &str) -> Result<Vec<String>> {
    let file = syn::parse_file(source)?;
    if test_only(&file.attrs) {
        return Ok(Vec::new());
    }
    let mut audit = Audit::default();
    audit.module(&file.items, Span::call_site());
    audit.visit_file(&file);
    audit.limit(
        Span::call_site(),
        "production lines",
        source
            .lines()
            .count()
            .saturating_sub(audit.test_lines.len()),
        250,
    );
    Ok(audit.errors)
}

/// 判断路径是否为 Cargo 集成测试目录（crates/<member>/tests 或 xtask/tests），与 #[cfg(test)] 保持同等豁免口径。
fn is_integration_test_dir(root: &Path, path: &Path) -> bool {
    let Ok(rel) = path.strip_prefix(root) else {
        return false;
    };
    let parts: Vec<_> = rel.components().map(|c| c.as_os_str()).collect();
    matches!(parts.as_slice(), [a, _, c] if *a == "crates" && *c == "tests")
        || matches!(parts.as_slice(), [a, b] if *a == "xtask" && *b == "tests")
}

pub(super) fn check(root: &Path) -> Result {
    let mut errors = Vec::new();
    for dir in ["crates", "xtask"] {
        for entry in WalkDir::new(root.join(dir)).into_iter().filter_entry(|e| {
            e.file_name() != "target"
                && !(e.file_type().is_dir() && is_integration_test_dir(root, e.path()))
        }) {
            let entry = entry?;
            let path = entry.path();
            if !entry.file_type().is_file() || path.extension().is_none_or(|e| e != "rs") {
                continue;
            }
            let rel = path.strip_prefix(root)?.display();
            let source = fs::read_to_string(path)?;
            let findings = inspect(&source).map_err(|e| format!("{rel}: {e}"))?;
            errors.extend(findings.into_iter().map(|msg| format!("{rel}:{msg}")));
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors.join("\n").into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reports_skip_at_each_production_attribute_line() -> Result {
        let skip = "rustfmt::skip";
        for fragment in [
            format!("#![{skip}]\nfn f() {{}}"),
            format!("#[{skip}] mod inner {{}}"),
            format!("#[{skip}] fn f() {{}}"),
            format!("#[{skip}] impl S {{}}"),
            format!("impl S {{ #[{skip}] fn method(&self) {{}} }}"),
            format!("#[{skip}] struct S;"),
            format!("struct S {{ #[{skip}] field: u8 }}"),
            format!("#[{skip}] enum E {{ A }}"),
            format!("enum E {{ #[{skip}] A }}"),
            format!("#[{skip}] trait T {{}}"),
            format!("trait T {{ #[{skip}] fn method(&self); }}"),
            format!("#[{skip}] const N: usize = 1;"),
            format!("fn f() {{ #[{skip}] let x = 1; }}"),
            format!("fn f() {{ #[{skip}] trace!(); }}"),
            format!("fn f() {{ #[{skip}] work(); }}"),
            format!("mod m {{ #![{skip}] }}"),
            format!("#[::{skip}] fn f() {{}}"),
            format!("#[tool::{skip}] fn f() {{}}"),
            "#[::r#rustfmt :: r#skip] fn f() {}".into(),
            format!("#[cfg_attr(test, {skip})] fn f() {{}}"),
            format!("#[r#cfg_attr(all(), {skip})] fn f() {{}}"),
            "#[r#cfg_attr(test, r#rustfmt::r#skip)] fn f() {}".into(),
            format!("#[cfg_attr(all(), r#cfg_attr(test, {skip}))] fn f() {{}}"),
            format!("#[cfg_attr(test, {skip})] use {{::std::io, ::std::path}};"),
            format!("#![::r#cfg_attr(any(), cfg_attr(test, ::{skip}))]"),
            format!("#[other::cfg(test)] #[{skip}] fn f() {{}}"),
            format!("fn f() {{ #[cfg_attr(test, {skip})] {{ work(); }} }}"),
            format!("#[cfg_attr(not(test), allow(dead_code), {skip})] fn f() {{}}"),
        ] {
            let errors = inspect(&format!("\n\n{fragment}"))?;
            assert_eq!(errors.len(), 1, "{fragment}: {errors:?}");
            assert!(errors[0].starts_with("3: rustfmt::skip"), "{errors:?}");
        }
        Ok(())
    }

    #[test]
    fn skips_only_test_scopes_and_checks_the_following_production_item() -> Result {
        let skip = "rustfmt::skip";
        let source = format!(
            "#[{skip}] #[cfg(test)] mod fixtures {{ #![{skip}] #[{skip}] fn test_fn() {{}} }}\n\
             #[cfg(test)] fn helper() {{ #[{skip}] f(); }}\n\
             impl S {{ #[cfg(test)] #[{skip}] fn test_method() {{}} }}\n\
             #[cfg(not(test))] #[{skip}] fn production() {{}}\n\
             mod tests {{ #[{skip}] fn production() {{}} }}"
        );
        let errors = inspect(&source)?;
        assert_eq!(errors.len(), 2, "{errors:?}");
        assert!(errors[0].starts_with("4: rustfmt::skip"));
        assert!(errors[1].starts_with("5: rustfmt::skip"));
        assert!(inspect(&format!("#![cfg(test)]\n#![{skip}]"))?.is_empty());
        let tests = format!(
            "#[cfg(test)] mod tests {{ #[{skip}] fn helper() {{}} }}\n\
             #[r#cfg(test)] fn helper() {{ #[cfg_attr(test, {skip})] work(); }}\n\
             trait T {{ #[r#cfg(test)] #[{skip}] type Output; }}\n\
             fn f() {{ #[cfg(test)] #[{skip}] work(); }}"
        );
        assert!(inspect(&tests)?.is_empty());
        Ok(())
    }

    #[test]
    fn allows_unrelated_attributes_comments_and_text() -> Result {
        let skip = "rustfmt::skip";
        let source = format!(
            r##"// #[{skip}]
            #[allow(dead_code)]
            #[cfg_attr(test, allow(unused))]
            #[other::skip]
            #[rustfmt::skip::macros(foo)]
            #[rustfmt::skip_extra]
            const TEXT: &str = "#[{skip}]";"##
        );
        assert!(inspect(&source)?.is_empty());
        Ok(())
    }

    #[test]
    fn skips_only_test_module_even_when_production_follows_it() -> Result {
        let fixtures = "fn f() {}\n".repeat(300);
        let source = format!(
            "#[cfg(test)]\nmod tests {{\n{fixtures}}}\nimpl X {{fn f(&self,a:A,b:B,c:C,d:D,e:E) {{}}}}\n"
        );
        let errors = inspect(&source)?;
        assert_eq!(errors.len(), 1);
        assert!(errors[0].contains("parameters"));
        assert!(
            inspect(&fixtures)?
                .iter()
                .any(|s| s.contains("production lines"))
        );
        Ok(())
    }

    #[test]
    fn counts_public_surface_per_scope_except_constructors_and_field_getters() -> Result {
        let fns: String = (0..6).map(|i| format!("pub fn f{i}() {{}}\n")).collect();
        let source = format!(
            "mod inner {{ {fns} }} impl X {{ {fns} pub fn new() {{}} pub fn get(&self) -> &T {{ &self.field }} }}"
        );
        let errors = inspect(&source)?;
        assert_eq!(errors.len(), 2);
        assert!(errors.iter().all(|e| e.contains("(6 > 5)")));
        Ok(())
    }

    #[test]
    fn exempts_only_crate_and_xtask_integration_test_dirs() {
        let root = Path::new("/repo");
        assert!(is_integration_test_dir(
            root,
            Path::new("/repo/crates/lockbay-daemon/tests")
        ));
        assert!(is_integration_test_dir(
            root,
            Path::new("/repo/xtask/tests")
        ));
        assert!(!is_integration_test_dir(
            root,
            Path::new("/repo/crates/lockbay-daemon/src/tests")
        ));
        assert!(!is_integration_test_dir(
            root,
            Path::new("/repo/crates/lockbay-daemon/src")
        ));
    }
}
