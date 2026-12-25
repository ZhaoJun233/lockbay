use crate::{
    Result,
    production::{check_formatting, test_only, visit_production},
};
use proc_macro2::{Span, TokenStream, TokenTree};
use syn::{
    Attribute, ItemExternCrate, Path, UseTree,
    ext::IdentExt,
    parse::{ParseStream, Parser, discouraged::Speculative},
    spanned::Spanned,
    visit::{self, Visit},
};

struct Audit {
    bootstrap: bool,
    errors: Vec<String>,
}

impl Audit {
    fn path(&mut self, parts: &[String], span: Span, import: bool) {
        let [root, module, tail @ ..] = parts else {
            return;
        };
        if !matches!(root.as_str(), "std" | "tokio") {
            return;
        }
        let allowed = match module.as_str() {
            "process" => root == "std" && tail == ["id"],
            "fs" => self.bootstrap && root == "std" && tail == ["read_to_string"],
            "net" => {
                self.bootstrap
                    && root == "std"
                    && tail.first().is_some_and(|t| t == "TcpStream")
                    && (!import || tail.len() == 1)
            }
            "*" => false,
            _ => true,
        };
        if !allowed {
            self.errors.push(format!(
                "{}: disallowed {} in thin shell",
                span.start().line,
                parts.join("::")
            ));
        }
    }

    fn alias(&mut self, parts: &[String], span: Span) {
        if let [root] = parts
            && matches!(root.as_str(), "std" | "tokio")
        {
            self.errors.push(format!(
                "{}: disallowed {root} alias in thin shell",
                span.start().line
            ));
        }
    }

    fn import(&mut self, tree: &UseTree, parts: &mut Vec<String>) {
        let depth = parts.len();
        let name = match tree {
            UseTree::Path(p) => {
                parts.push(p.ident.unraw().to_string());
                self.import(&p.tree, parts);
                parts.truncate(depth);
                return;
            }
            UseTree::Group(group) if !group.items.is_empty() => {
                for item in &group.items {
                    self.import(item, parts);
                }
                return;
            }
            UseTree::Group(_) => None,
            UseTree::Name(n) => Some(n.ident.unraw().to_string()),
            UseTree::Rename(r) => Some(r.ident.unraw().to_string()),
            UseTree::Glob(_) => Some("*".to_string()),
        };
        if let Some(name) = name
            && name != "self"
        {
            parts.push(name);
        }
        if matches!(tree, UseTree::Rename(_)) {
            self.alias(parts, tree.span());
        }
        self.path(parts, tree.span(), true);
        parts.truncate(depth);
    }

    // syn 将宏参数保留为词元树，按组递归解析其中的导入和路径，跳过字面量。
    fn tokens(&mut self, tokens: TokenStream) -> syn::Result<()> {
        let parse = |input: ParseStream| {
            while !input.is_empty() {
                let fork = input.fork();
                if (input.peek(syn::Token![use]) || input.peek(syn::Token![extern]))
                    && let Ok(item) = fork.parse::<syn::Item>()
                {
                    input.advance_to(&fork);
                    self.visit_item(&item);
                } else if input.peek(syn::Ident)
                    && let Ok(path) = fork.parse::<syn::ExprPath>()
                {
                    input.advance_to(&fork);
                    self.visit_expr_path(&path);
                } else if let TokenTree::Group(group) = input.parse()? {
                    self.tokens(group.stream())?;
                }
            }
            Ok(())
        };
        parse.parse2(tokens)
    }
}

impl<'ast> Visit<'ast> for Audit {
    visit_production!(visit_item_mod: ItemMod, visit_item_impl: ItemImpl);

    fn visit_attribute(&mut self, attr: &'ast Attribute) {
        check_formatting(&attr.meta, &mut self.errors);
        visit::visit_attribute(self, attr);
    }

    fn visit_item_extern_crate(&mut self, item: &'ast ItemExternCrate) {
        if !test_only(&item.attrs) {
            if item.rename.is_some() {
                self.alias(&[item.ident.unraw().to_string()], item.ident.span());
            }
            visit::visit_item_extern_crate(self, item);
        }
    }

    fn visit_use_tree(&mut self, tree: &'ast UseTree) {
        self.import(tree, &mut Vec::new());
    }

    fn visit_path(&mut self, path: &'ast Path) {
        let parts: Vec<_> = path
            .segments
            .iter()
            .map(|s| s.ident.unraw().to_string())
            .collect();
        self.path(&parts, path.span(), false);
        visit::visit_path(self, path);
    }

    fn visit_macro(&mut self, mac: &'ast syn::Macro) {
        visit::visit_macro(self, mac);
        if let Err(e) = self.tokens(mac.tokens.clone()) {
            self.errors.push(format!(
                "{}: invalid macro tokens: {e}",
                e.span().start().line
            ));
        }
    }
}

pub(super) fn check(name: &str, source: &str) -> Result {
    let file = syn::parse_file(source)?;
    let mut audit = Audit {
        bootstrap: name == "daemon_bootstrap.rs",
        errors: Vec::new(),
    };
    if !test_only(&file.attrs) {
        audit.visit_file(&file);
    }
    if audit.errors.is_empty() {
        Ok(())
    } else {
        Err(audit.errors.join("\n").into())
    }
}
