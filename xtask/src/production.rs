use proc_macro2::TokenStream;
use syn::{
    Attribute, Meta, Token, UseTree, braced,
    ext::IdentExt,
    parse::{ParseStream, Parser},
    punctuated::Punctuated,
    spanned::Spanned,
    visit::Visit,
};

pub(super) fn test_only(attrs: &[Attribute]) -> bool {
    attrs.iter().any(|attr| {
        let path = attr.path();
        path.segments.len() == 1
            && path.segments[0].ident.unraw() == "cfg"
            && attr
                .parse_args::<syn::Ident>()
                .is_ok_and(|id| id.unraw() == "test")
    })
}

pub(super) fn check_formatting(meta: &Meta, errors: &mut Vec<String>) {
    let mut tail = meta.path().segments.iter().rev().map(|s| s.ident.unraw());
    let Some(name) = tail.next() else { return };
    let line = meta.span().start().line;
    if name == "skip" && tail.next().is_some_and(|id| id == "rustfmt") {
        errors.push(format!(
            "{line}: rustfmt::skip is forbidden in production code"
        ));
    }
    // rustfmt 不求值 cfg_attr 的谓词，生产项上的所有分支都要检查。
    if name == "cfg_attr"
        && let Meta::List(list) = meta
    {
        match list.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated) {
            Ok(args) => {
                for nested in args.iter().skip(1) {
                    check_formatting(nested, errors);
                }
            }
            Err(e) => errors.push(format!("{line}: invalid cfg_attr: {e}")),
        }
    }
}

// syn 将 use {::std::..., ...} 保留为 Verbatim，仅根分组的成员可自带 ::。
fn root_import(input: ParseStream) -> syn::Result<UseTree> {
    input.parse::<Option<Token![::]>>()?;
    if !input.peek(syn::token::Brace) {
        return input.parse();
    }
    let content;
    Ok(UseTree::Group(syn::UseGroup {
        brace_token: braced!(content in input),
        items: content.parse_terminated(root_import, Token![,])?,
    }))
}

pub(super) fn visit_verbatim(
    visitor: &mut impl for<'a> Visit<'a>,
    tokens: TokenStream,
) -> syn::Result<()> {
    let parse = |input: ParseStream| {
        let attrs = input.call(Attribute::parse_outer)?;
        if !test_only(&attrs) {
            for attr in &attrs {
                visitor.visit_attribute(attr);
            }
            input.parse::<syn::Visibility>()?;
            if input.peek(Token![use]) {
                input.parse::<Token![use]>()?;
                visitor.visit_use_tree(&root_import(input)?);
                input.parse::<Token![;]>()?;
                return Ok(());
            }
        }
        input.parse::<TokenStream>()?;
        Ok(())
    };
    parse.parse2(tokens)
}

// syn 逐个访问属性，须在进入节点前排除整个测试作用域。定制的节点由调用方处理。
macro_rules! visit_production {
    (@items $($visit:ident: $node:ident),* $(,)?) => {$(
        fn $visit(&mut self, node: &'ast syn::$node) {
            if let syn::$node::Verbatim(tokens) = node {
                if let Err(e) = $crate::production::visit_verbatim(self, tokens.clone()) {
                    self.errors.push(format!("{}: {e}", e.span().start().line));
                }
            } else {
                syn::visit::$visit(self, node);
            }
        }
    )*};
    (@nodes $($visit:ident: $node:ident),* $(,)?) => {$(
        fn $visit(&mut self, node: &'ast syn::$node) {
            if !$crate::production::test_only(&node.attrs) {
                syn::visit::$visit(self, node);
            }
        }
    )*};
    ($($extra:ident: $ty:ident),* $(,)?) => {
        $crate::production::visit_production!(@items
            visit_item: Item,
            visit_trait_item: TraitItem,
            visit_impl_item: ImplItem,
            visit_foreign_item: ForeignItem,
        );
        $crate::production::visit_production!(@nodes
            $($extra: $ty,)*
            visit_item_fn: ItemFn,
            visit_item_struct: ItemStruct,
            visit_item_enum: ItemEnum,
            visit_item_trait: ItemTrait,
            visit_item_trait_alias: ItemTraitAlias,
            visit_item_const: ItemConst,
            visit_item_static: ItemStatic,
            visit_item_type: ItemType,
            visit_item_use: ItemUse,
            visit_item_macro: ItemMacro,
            visit_item_union: ItemUnion,
            visit_item_foreign_mod: ItemForeignMod,
            visit_foreign_item_fn: ForeignItemFn,
            visit_foreign_item_macro: ForeignItemMacro,
            visit_foreign_item_static: ForeignItemStatic,
            visit_foreign_item_type: ForeignItemType,
            visit_impl_item_fn: ImplItemFn,
            visit_impl_item_const: ImplItemConst,
            visit_impl_item_type: ImplItemType,
            visit_impl_item_macro: ImplItemMacro,
            visit_trait_item_fn: TraitItemFn,
            visit_trait_item_const: TraitItemConst,
            visit_trait_item_type: TraitItemType,
            visit_trait_item_macro: TraitItemMacro,
            visit_field: Field,
            visit_field_pat: FieldPat,
            visit_field_value: FieldValue,
            visit_variant: Variant,
            visit_arm: Arm,
            visit_local: Local,
            visit_stmt_macro: StmtMacro,
            visit_receiver: Receiver,
            visit_variadic: Variadic,
            visit_bare_fn_arg: BareFnArg,
            visit_bare_variadic: BareVariadic,
            visit_const_param: ConstParam,
            visit_type_param: TypeParam,
            visit_lifetime_param: LifetimeParam,
            visit_pat_ident: PatIdent,
            visit_pat_or: PatOr,
            visit_pat_paren: PatParen,
            visit_pat_reference: PatReference,
            visit_pat_rest: PatRest,
            visit_pat_slice: PatSlice,
            visit_pat_struct: PatStruct,
            visit_pat_tuple: PatTuple,
            visit_pat_tuple_struct: PatTupleStruct,
            visit_pat_type: PatType,
            visit_pat_wild: PatWild,
            visit_expr_array: ExprArray,
            visit_expr_assign: ExprAssign,
            visit_expr_async: ExprAsync,
            visit_expr_await: ExprAwait,
            visit_expr_binary: ExprBinary,
            visit_expr_block: ExprBlock,
            visit_expr_break: ExprBreak,
            visit_expr_call: ExprCall,
            visit_expr_cast: ExprCast,
            visit_expr_closure: ExprClosure,
            visit_expr_const: ExprConst,
            visit_expr_continue: ExprContinue,
            visit_expr_field: ExprField,
            visit_expr_for_loop: ExprForLoop,
            visit_expr_group: ExprGroup,
            visit_expr_if: ExprIf,
            visit_expr_index: ExprIndex,
            visit_expr_infer: ExprInfer,
            visit_expr_let: ExprLet,
            visit_expr_lit: ExprLit,
            visit_expr_loop: ExprLoop,
            visit_expr_macro: ExprMacro,
            visit_expr_match: ExprMatch,
            visit_expr_method_call: ExprMethodCall,
            visit_expr_paren: ExprParen,
            visit_expr_path: ExprPath,
            visit_expr_range: ExprRange,
            visit_expr_raw_addr: ExprRawAddr,
            visit_expr_reference: ExprReference,
            visit_expr_repeat: ExprRepeat,
            visit_expr_return: ExprReturn,
            visit_expr_struct: ExprStruct,
            visit_expr_try: ExprTry,
            visit_expr_try_block: ExprTryBlock,
            visit_expr_tuple: ExprTuple,
            visit_expr_unary: ExprUnary,
            visit_expr_unsafe: ExprUnsafe,
            visit_expr_while: ExprWhile,
            visit_expr_yield: ExprYield,
        );
    };
}

pub(super) use visit_production;
