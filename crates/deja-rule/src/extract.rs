//! Facts read from one parsed file: functions and what their bodies do, type definitions,
//! imports and modules. Nothing is decided here.

use std::collections::HashMap;

use proc_macro2::{TokenStream, TokenTree};
use quote::ToTokens;
use syn::{
    punctuated::Punctuated,
    spanned::Spanned,
    visit::{self, Visit},
    Attribute, Expr, FnArg, GenericArgument, GenericParam, Generics, ImplItem, Meta, PathArguments,
    ReturnType, Signature, Token, TraitItem, Type, TypeParamBound, TypePath, WherePredicate,
};

use crate::config::Names;

// ---------------------------------------------------------------------------------------------
// test code
// ---------------------------------------------------------------------------------------------

fn meta_is_test(m: &Meta) -> bool {
    match m {
        Meta::Path(p) => p.is_ident("test"),
        Meta::List(l) => {
            let name = l
                .path
                .segments
                .last()
                .map(|s| s.ident.to_string())
                .unwrap_or_default();
            let inner: Vec<Meta> = l
                .parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)
                .map(|p| p.into_iter().collect())
                .unwrap_or_default();
            match name.as_str() {
                "any" | "all" => inner.iter().any(meta_is_test),
                _ => false,
            }
        }
        Meta::NameValue(_) => false,
    }
}

pub(crate) fn is_test_attr(n: &Names, attrs: &[Attribute]) -> bool {
    attrs.iter().any(|a| {
        let last = a
            .path()
            .segments
            .last()
            .map(|s| s.ident.to_string())
            .unwrap_or_default();
        if last == "cfg" {
            a.parse_args::<Meta>()
                .map(|m| meta_is_test(&m))
                .unwrap_or(false)
        } else {
            n.test_attrs.contains(&last)
        }
    })
}

fn txt<T: ToTokens>(t: &T) -> String {
    t.to_token_stream().to_string()
}

// ---------------------------------------------------------------------------------------------
// the paths a type names
// ---------------------------------------------------------------------------------------------

/// What is in scope where a type is written: generic parameters, `Self`, associated types.
#[derive(Clone, Debug, Default)]
pub(crate) struct TypeCtx {
    /// generic scopes: parameter name -> paths named in its bounds
    generics: Vec<HashMap<String, Vec<String>>>,
    /// paths of the impl's `Self` type (`None` outside impls and in trait definitions)
    self_idents: Option<Vec<String>>,
    /// associated types defined in the current impl
    assoc: HashMap<String, Vec<String>>,
    /// number of enclosing inline `mod x { }` blocks, to normalise `super::`
    inline_depth: usize,
}

impl TypeCtx {
    fn lookup_generic(&self, name: &str) -> Option<&Vec<String>> {
        self.generics.iter().rev().find_map(|s| s.get(name))
    }

    /// The path as written; leading `super` segments that only climb out of inline modules are
    /// rewritten so the path is relative to the file's own module.
    fn path_string(&self, path: &syn::Path) -> String {
        let mut segs: Vec<String> = path.segments.iter().map(|s| s.ident.to_string()).collect();
        let supers = segs.iter().take_while(|s| *s == "super").count();
        let strip = supers.min(self.inline_depth);
        if strip > 0 {
            segs.drain(0..strip);
            if segs.first().map(String::as_str) != Some("super") {
                segs.insert(0, "self".into());
            }
        }
        segs.join("::")
    }

    /// Every path the type names. Entries starting with `<` are placeholders (a generic
    /// parameter, an associated type, a type macro).
    pub(crate) fn collect(&self, n: &Names, ty: &Type, out: &mut Vec<String>) {
        match ty {
            Type::Array(t) => self.collect(n, &t.elem, out),
            Type::BareFn(t) => {
                for a in &t.inputs {
                    self.collect(n, &a.ty, out);
                }
                if let ReturnType::Type(_, r) = &t.output {
                    self.collect(n, r, out);
                }
            }
            Type::Group(t) => self.collect(n, &t.elem, out),
            Type::ImplTrait(t) => self.collect_bounds(n, &t.bounds, out),
            Type::Paren(t) => self.collect(n, &t.elem, out),
            Type::Path(t) => self.collect_path(n, t, out),
            Type::Ptr(t) => self.collect(n, &t.elem, out),
            Type::Reference(t) => self.collect(n, &t.elem, out),
            Type::Slice(t) => self.collect(n, &t.elem, out),
            Type::TraitObject(t) => self.collect_bounds(n, &t.bounds, out),
            Type::Tuple(t) => {
                for e in &t.elems {
                    self.collect(n, e, out);
                }
            }
            Type::Macro(_) => out.push("<type-macro>".into()),
            _ => {}
        }
    }

    fn collect_path(&self, n: &Names, tp: &TypePath, out: &mut Vec<String>) {
        let segs = &tp.path.segments;
        if let Some(q) = &tp.qself {
            let is_self =
                matches!(&*q.ty, Type::Path(p) if p.qself.is_none() && p.path.is_ident("Self"));
            let hit = if is_self {
                segs.last()
                    .and_then(|l| self.assoc.get(&l.ident.to_string()))
            } else {
                None
            };
            match hit {
                Some(v) => out.extend(v.iter().cloned()),
                None => out.push("<assoc>".into()),
            }
            for s in segs {
                self.collect_args(n, &s.arguments, out);
            }
            return;
        }
        let Some(first_seg) = segs.first() else {
            return;
        };
        let first = first_seg.ident.to_string();
        if first == "Self" {
            if segs.len() == 1 {
                match &self.self_idents {
                    Some(v) => out.extend(v.iter().cloned()),
                    None => out.push("<Self>".into()),
                }
            } else if segs.len() == 2 {
                match self.assoc.get(&segs[1].ident.to_string()) {
                    Some(v) => out.extend(v.iter().cloned()),
                    None => out.push("<assoc>".into()),
                }
            } else {
                out.push("<assoc>".into());
            }
            for s in segs {
                self.collect_args(n, &s.arguments, out);
            }
            return;
        }
        if let Some(b) = self.lookup_generic(&first) {
            if segs.len() == 1 {
                out.extend(b.iter().cloned());
                out.push("<generic>".into());
            } else {
                out.push("<assoc>".into());
            }
            return;
        }
        let Some(last) = segs.last() else { return };
        out.push(self.path_string(&tp.path));
        if n.ignore_args_of.contains(&last.ident.to_string()) {
            return;
        }
        for s in segs {
            self.collect_args(n, &s.arguments, out);
        }
    }

    fn collect_args(&self, n: &Names, args: &PathArguments, out: &mut Vec<String>) {
        match args {
            PathArguments::None => {}
            PathArguments::AngleBracketed(a) => {
                for g in &a.args {
                    match g {
                        GenericArgument::Type(t) => self.collect(n, t, out),
                        GenericArgument::AssocType(a) => self.collect(n, &a.ty, out),
                        GenericArgument::Constraint(c) => self.collect_bounds(n, &c.bounds, out),
                        _ => {}
                    }
                }
            }
            PathArguments::Parenthesized(p) => {
                for t in &p.inputs {
                    self.collect(n, t, out);
                }
                if let ReturnType::Type(_, r) = &p.output {
                    self.collect(n, r, out);
                }
            }
        }
    }

    /// For trait bounds only the generic arguments count, never the trait's own name.
    fn collect_bounds(
        &self,
        n: &Names,
        bounds: &Punctuated<TypeParamBound, Token![+]>,
        out: &mut Vec<String>,
    ) {
        for b in bounds {
            if let TypeParamBound::Trait(tb) = b {
                for s in &tb.path.segments {
                    self.collect_args(n, &s.arguments, out);
                }
            }
        }
    }

    fn scope_from(&self, n: &Names, g: &Generics) -> HashMap<String, Vec<String>> {
        let mut scope: HashMap<String, Vec<String>> = HashMap::new();
        for p in &g.params {
            match p {
                GenericParam::Type(t) => {
                    scope.insert(t.ident.to_string(), vec![]);
                }
                GenericParam::Const(c) => {
                    scope.insert(c.ident.to_string(), vec![]);
                }
                GenericParam::Lifetime(_) => {}
            }
        }
        if scope.is_empty() {
            return scope;
        }
        let mut tmp = self.clone();
        tmp.generics.push(scope);
        // two rounds, so a bound that names another parameter picks up that one's bounds
        for _ in 0..2 {
            let mut next: HashMap<String, Vec<String>> = tmp
                .generics
                .last()
                .map(|s| s.keys().map(|k| (k.clone(), vec![])).collect())
                .unwrap_or_default();
            for p in &g.params {
                if let GenericParam::Type(t) = p {
                    let mut v = vec![];
                    tmp.collect_bounds(n, &t.bounds, &mut v);
                    if let Some(e) = next.get_mut(&t.ident.to_string()) {
                        e.extend(v);
                    }
                }
            }
            if let Some(w) = &g.where_clause {
                for pred in &w.predicates {
                    let WherePredicate::Type(pt) = pred else {
                        continue;
                    };
                    let Type::Path(tp) = &pt.bounded_ty else {
                        continue;
                    };
                    if tp.qself.is_none() && tp.path.segments.len() == 1 {
                        let name = tp.path.segments[0].ident.to_string();
                        if next.contains_key(&name) {
                            let mut v = vec![];
                            tmp.collect_bounds(n, &pt.bounds, &mut v);
                            if let Some(e) = next.get_mut(&name) {
                                e.extend(v);
                            }
                        }
                    }
                }
            }
            for v in next.values_mut() {
                v.retain(|s| !s.starts_with('<'));
            }
            if let Some(l) = tmp.generics.last_mut() {
                *l = next;
            }
        }
        tmp.generics.pop().unwrap_or_default()
    }
}

// ---------------------------------------------------------------------------------------------
// type definitions, imports, modules, signatures
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum DefKind {
    Struct,
    Enum,
    Union,
    Alias,
}

/// A struct, enum, union or type alias.
pub(crate) struct TypeDef {
    pub name: String,
    pub kind: DefKind,
    /// a tuple struct with exactly one field
    pub tuple_newtype: bool,
    /// every path named by the fields (or by the alias's right-hand side)
    pub idents: Vec<String>,
    /// inside test code
    pub excluded: bool,
}

/// One name bound by a `use`.
pub(crate) struct UseRec {
    pub path: Vec<String>,
    pub name: String,
    pub glob: bool,
    pub depth: usize,
    pub excluded: bool,
}

/// The types a signature names.
#[derive(Clone, Debug, Default)]
pub(crate) struct SigFacts {
    pub ins: Vec<String>,
    pub outs: Vec<String>,
    pub ctx: TypeCtx,
}

/// A trait method declared without a body.
pub(crate) struct TraitDecl {
    pub line: usize,
    pub name: String,
    pub trait_name: String,
    pub sig: SigFacts,
    pub excluded: bool,
}

/// Functions written inside a macro: the parser sees tokens, not items.
pub(crate) struct MacroBlind {
    pub line: usize,
    pub name: String,
    pub is_definition: bool,
    pub fn_tokens: usize,
    /// tokens that open or create a secret
    pub secret_tokens: usize,
    pub excluded: bool,
}

#[derive(Default)]
pub(crate) struct TypeFacts {
    pub defs: Vec<TypeDef>,
    pub uses: Vec<UseRec>,
    /// (name, excluded) of inline modules
    pub inline_mods: Vec<(String, bool)>,
    /// signature facts by position of the function's name (line, column)
    pub sigs: HashMap<(usize, usize), SigFacts>,
    pub trait_decls: Vec<TraitDecl>,
    pub macros: Vec<MacroBlind>,
    /// `#[cfg(test)] mod name;` declarations: (name, enclosing inline modules)
    pub test_mod_files: Vec<(String, Vec<String>)>,
}

fn count_tokens(n: &Names, ts: TokenStream, fns: &mut usize, secret: &mut usize) {
    let mut after_dot = false;
    for t in ts {
        let mut dot = false;
        match &t {
            TokenTree::Ident(i) => {
                let s = i.to_string();
                if s == "fn" {
                    *fns += 1;
                } else if (after_dot
                    && (n.is_open(&s)
                        || n.wrap_methods.contains(&s)
                        || n.parse_methods.contains(&s)))
                    || n.wrap_types.contains(&s)
                {
                    *secret += 1;
                }
            }
            TokenTree::Punct(p) => dot = p.as_char() == '.',
            TokenTree::Group(g) => count_tokens(n, g.stream(), fns, secret),
            TokenTree::Literal(_) => {}
        }
        after_dot = dot;
    }
}

pub(crate) struct TypeScan<'a> {
    pub n: &'a Names,
    pub out: TypeFacts,
    ctx: TypeCtx,
    trait_name: Option<String>,
    excl: usize,
    mods: Vec<String>,
}

impl<'a> TypeScan<'a> {
    pub fn new(n: &'a Names, file_excluded: bool) -> Self {
        Self {
            n,
            out: TypeFacts::default(),
            ctx: TypeCtx::default(),
            trait_name: None,
            excl: usize::from(file_excluded),
            mods: vec![],
        }
    }

    fn excluded(&self, attrs: &[Attribute]) -> bool {
        self.excl > 0 || is_test_attr(self.n, attrs)
    }

    fn sig_facts(&self, sig: &Signature) -> SigFacts {
        let mut ctx = self.ctx.clone();
        let scope = ctx.scope_from(self.n, &sig.generics);
        ctx.generics.push(scope);
        let mut ins = vec![];
        for inp in &sig.inputs {
            match inp {
                FnArg::Receiver(r) => ctx.collect(self.n, &r.ty, &mut ins),
                FnArg::Typed(pt) => ctx.collect(self.n, &pt.ty, &mut ins),
            }
        }
        let mut outs = vec![];
        if let ReturnType::Type(_, t) = &sig.output {
            ctx.collect(self.n, t, &mut outs);
        }
        SigFacts { ins, outs, ctx }
    }

    fn emit_fn(&mut self, sig: &Signature) {
        let at = sig.ident.span().start();
        let facts = self.sig_facts(sig);
        self.out.sigs.insert((at.line, at.column), facts);
    }

    fn with_body<F: FnOnce(&mut Self)>(&mut self, attrs: &[Attribute], f: F) {
        let saved = std::mem::take(&mut self.ctx);
        let saved_trait = self.trait_name.take();
        self.ctx.inline_depth = saved.inline_depth;
        let ex = is_test_attr(self.n, attrs);
        self.excl += usize::from(ex);
        f(self);
        self.excl -= usize::from(ex);
        self.ctx = saved;
        self.trait_name = saved_trait;
    }

    fn emit_type(
        &mut self,
        kind: DefKind,
        ident: &syn::Ident,
        generics: &Generics,
        attrs: &[Attribute],
        fields: Vec<&Type>,
        tuple_newtype: bool,
    ) {
        let mut ctx = TypeCtx {
            inline_depth: self.ctx.inline_depth,
            ..Default::default()
        };
        let scope = ctx.scope_from(self.n, generics);
        ctx.generics.push(scope);
        ctx.self_idents = Some(vec![]);
        let mut idents = vec![];
        for f in &fields {
            ctx.collect(self.n, f, &mut idents);
        }
        let excluded = self.excluded(attrs);
        self.out.defs.push(TypeDef {
            name: ident.to_string(),
            kind,
            tuple_newtype,
            idents,
            excluded,
        });
    }
}

impl<'ast> Visit<'ast> for TypeScan<'_> {
    fn visit_item_mod(&mut self, m: &'ast syn::ItemMod) {
        let ex = is_test_attr(self.n, &m.attrs) || self.n.test_mods.contains(&m.ident.to_string());
        if m.content.is_none() {
            if self.excl > 0 || ex {
                self.out
                    .test_mod_files
                    .push((m.ident.to_string(), self.mods.clone()));
            }
            return;
        }
        self.out
            .inline_mods
            .push((m.ident.to_string(), self.excl > 0 || ex));
        self.excl += usize::from(ex);
        self.ctx.inline_depth += 1;
        self.mods.push(m.ident.to_string());
        visit::visit_item_mod(self, m);
        self.mods.pop();
        self.ctx.inline_depth -= 1;
        self.excl -= usize::from(ex);
    }

    fn visit_item_fn(&mut self, f: &'ast syn::ItemFn) {
        self.emit_fn(&f.sig);
        self.with_body(&f.attrs, |s| s.visit_block(&f.block));
    }

    fn visit_item_impl(&mut self, i: &'ast syn::ItemImpl) {
        let ex = is_test_attr(self.n, &i.attrs);
        self.excl += usize::from(ex);
        let saved = self.ctx.clone();
        let saved_trait = self.trait_name.take();
        let scope = self.ctx.scope_from(self.n, &i.generics);
        self.ctx.generics.push(scope);
        self.ctx.self_idents = None;
        self.ctx.assoc = HashMap::new();
        let mut sv = vec![];
        self.ctx.collect(self.n, &i.self_ty, &mut sv);
        sv.retain(|s| s != "<Self>");
        self.ctx.self_idents = Some(sv);
        // twice, so an associated type that names another one resolves
        for _ in 0..2 {
            let mut assoc = HashMap::new();
            for it in &i.items {
                if let ImplItem::Type(t) = it {
                    let mut v = vec![];
                    self.ctx.collect(self.n, &t.ty, &mut v);
                    assoc.insert(t.ident.to_string(), v);
                }
            }
            self.ctx.assoc = assoc;
        }
        for it in &i.items {
            match it {
                ImplItem::Fn(f) => {
                    self.emit_fn(&f.sig);
                    self.with_body(&f.attrs, |s| s.visit_block(&f.block));
                }
                other => visit::visit_impl_item(self, other),
            }
        }
        self.ctx = saved;
        self.trait_name = saved_trait;
        self.excl -= usize::from(ex);
    }

    fn visit_item_trait(&mut self, t: &'ast syn::ItemTrait) {
        let ex = is_test_attr(self.n, &t.attrs);
        self.excl += usize::from(ex);
        let saved = self.ctx.clone();
        let saved_trait = self.trait_name.replace(t.ident.to_string());
        let scope = self.ctx.scope_from(self.n, &t.generics);
        self.ctx.generics.push(scope);
        self.ctx.self_idents = None;
        self.ctx.assoc = HashMap::new();
        for it in &t.items {
            match it {
                TraitItem::Fn(f) => {
                    if let Some(b) = &f.default {
                        self.emit_fn(&f.sig);
                        self.with_body(&f.attrs, |s| s.visit_block(b));
                    } else {
                        let sig = self.sig_facts(&f.sig);
                        let excluded = self.excluded(&f.attrs);
                        self.out.trait_decls.push(TraitDecl {
                            line: f.sig.ident.span().start().line,
                            name: f.sig.ident.to_string(),
                            trait_name: t.ident.to_string(),
                            sig,
                            excluded,
                        });
                    }
                }
                other => visit::visit_trait_item(self, other),
            }
        }
        self.ctx = saved;
        self.trait_name = saved_trait;
        self.excl -= usize::from(ex);
    }

    fn visit_item_foreign_mod(&mut self, _: &'ast syn::ItemForeignMod) {}

    fn visit_item_struct(&mut self, s: &'ast syn::ItemStruct) {
        let fields: Vec<&Type> = s.fields.iter().map(|f| &f.ty).collect();
        let newtype = matches!(&s.fields, syn::Fields::Unnamed(u) if u.unnamed.len() == 1);
        self.emit_type(
            DefKind::Struct,
            &s.ident,
            &s.generics,
            &s.attrs,
            fields,
            newtype,
        );
    }

    fn visit_item_enum(&mut self, e: &'ast syn::ItemEnum) {
        let fields: Vec<&Type> = e
            .variants
            .iter()
            .flat_map(|v| v.fields.iter().map(|f| &f.ty))
            .collect();
        self.emit_type(
            DefKind::Enum,
            &e.ident,
            &e.generics,
            &e.attrs,
            fields,
            false,
        );
    }

    fn visit_item_union(&mut self, u: &'ast syn::ItemUnion) {
        let fields: Vec<&Type> = u.fields.named.iter().map(|f| &f.ty).collect();
        self.emit_type(
            DefKind::Union,
            &u.ident,
            &u.generics,
            &u.attrs,
            fields,
            false,
        );
    }

    fn visit_item_type(&mut self, t: &'ast syn::ItemType) {
        let mut ctx = TypeCtx {
            inline_depth: self.ctx.inline_depth,
            ..Default::default()
        };
        let scope = ctx.scope_from(self.n, &t.generics);
        ctx.generics.push(scope);
        let mut idents = vec![];
        ctx.collect(self.n, &t.ty, &mut idents);
        let excluded = self.excluded(&t.attrs);
        self.out.defs.push(TypeDef {
            name: t.ident.to_string(),
            kind: DefKind::Alias,
            tuple_newtype: false,
            idents,
            excluded,
        });
    }

    fn visit_item_use(&mut self, u: &'ast syn::ItemUse) {
        let mut acc = vec![];
        flatten_use(&u.tree, &mut vec![], &mut acc);
        let excluded = self.excluded(&u.attrs);
        let depth = self.ctx.inline_depth;
        for (path, name, glob) in acc {
            self.out.uses.push(UseRec {
                path,
                name,
                glob,
                depth,
                excluded,
            });
        }
    }

    fn visit_item_macro(&mut self, im: &'ast syn::ItemMacro) {
        if im.mac.path.is_ident("macro_rules") {
            let (mut fns, mut secret) = (0, 0);
            count_tokens(self.n, im.mac.tokens.clone(), &mut fns, &mut secret);
            if fns > 0 {
                self.out.macros.push(MacroBlind {
                    line: im.mac.path.span().start().line,
                    name: im.ident.as_ref().map(|i| i.to_string()).unwrap_or_default(),
                    is_definition: true,
                    fn_tokens: fns,
                    secret_tokens: secret,
                    excluded: self.excluded(&im.attrs),
                });
            }
        } else {
            self.visit_macro(&im.mac);
        }
    }

    fn visit_macro(&mut self, m: &'ast syn::Macro) {
        let (mut fns, mut secret) = (0, 0);
        count_tokens(self.n, m.tokens.clone(), &mut fns, &mut secret);
        if fns > 0 {
            self.out.macros.push(MacroBlind {
                line: m.path.span().start().line,
                name: m
                    .path
                    .segments
                    .last()
                    .map(|s| s.ident.to_string())
                    .unwrap_or_default(),
                is_definition: false,
                fn_tokens: fns,
                secret_tokens: secret,
                excluded: self.excl > 0,
            });
        }
    }
}

/// Flatten a use tree into (full path, bound name, is a glob).
fn flatten_use(
    t: &syn::UseTree,
    prefix: &mut Vec<String>,
    out: &mut Vec<(Vec<String>, String, bool)>,
) {
    match t {
        syn::UseTree::Path(p) => {
            prefix.push(p.ident.to_string());
            flatten_use(&p.tree, prefix, out);
            prefix.pop();
        }
        syn::UseTree::Name(n) => {
            let id = n.ident.to_string();
            if id == "self" {
                if let Some(last) = prefix.last() {
                    out.push((prefix.clone(), last.clone(), false));
                }
            } else {
                let mut p = prefix.clone();
                p.push(id.clone());
                out.push((p, id, false));
            }
        }
        syn::UseTree::Rename(r) => {
            let id = r.ident.to_string();
            let mut p = prefix.clone();
            if id != "self" {
                p.push(id);
            }
            out.push((p, r.rename.to_string(), false));
        }
        syn::UseTree::Glob(_) => out.push((prefix.clone(), "*".into(), true)),
        syn::UseTree::Group(g) => {
            for i in &g.items {
                flatten_use(i, prefix, out);
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// functions and their bodies
// ---------------------------------------------------------------------------------------------

/// Where an opened value goes, read from the expressions around the opening.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum How {
    /// bound by `let`, put in a struct field, returned, or otherwise passed on as a value
    Moved,
    /// an argument of a macro such as `format!`
    Macro,
    /// a method is called on it
    Receiver,
    /// an argument of a method call
    MethodArg,
    /// an argument of a function call
    FnArg,
    /// compared with `==`, `<` and the like
    Compared,
    /// an operand of another operator
    Operator,
    /// the condition of an `if`, `match` or `if let`
    Branched,
    /// a field or an index is read from it
    PartRead,
}

/// One place where the body opens a secret.
#[derive(Clone, Debug)]
pub struct OpenSite {
    pub line: usize,
    /// the opening method
    pub method: String,
    pub how: How,
    /// the method, function, macro or construct that receives the value
    pub what: String,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum CreateKind {
    /// a wrapping constructor (`Type::new(..)`)
    Wrap,
    /// a wrapping method on the receiver
    Mask,
    /// a parse into a named type
    Parse,
}

/// One place where the body may create a secret.
#[derive(Clone, Debug)]
pub struct CreateSite {
    pub line: usize,
    pub kind: CreateKind,
    /// the call: `Type::new`, a method name, a parse function
    pub what: String,
    /// the input itself opens a secret: this is a re-wrap, not a creation
    pub from_open: bool,
    /// the target type as written (turbofish types and string arguments)
    pub ty_text: Vec<String>,
    /// the paths the target type names
    pub ty_paths: Vec<String>,
}

/// A call, as far as the syntax tells.
#[derive(Clone, Debug)]
pub(crate) enum Edge {
    Method {
        name: String,
        args: usize,
        on_self: bool,
    },
    Path {
        segs: Vec<String>,
        args: usize,
        qself: Option<String>,
    },
    Value {
        segs: Vec<String>,
    },
}

#[derive(Default)]
struct Counts {
    calls: usize,
    edges: Vec<Edge>,
    opens: Vec<OpenSite>,
    creates: Vec<CreateSite>,
}

enum Ctx<'ast> {
    E(&'ast Expr),
    Let,
    Mac(String),
}

struct Body<'a, 'ast> {
    n: &'a Names,
    tc: &'a TypeCtx,
    c: &'a mut Counts,
    stack: Vec<Ctx<'ast>>,
}

fn open_method(n: &Names, e: &Expr) -> Option<String> {
    match e {
        Expr::MethodCall(m) if m.args.is_empty() => {
            let name = m.method.to_string();
            n.is_open(&name).then_some(name)
        }
        _ => None,
    }
}

/// Whether an expression opens a secret anywhere inside it.
fn has_open(n: &Names, e: &Expr) -> bool {
    struct F<'n>(&'n Names, bool);
    impl<'a> Visit<'a> for F<'_> {
        fn visit_expr(&mut self, e: &'a Expr) {
            if open_method(self.0, e).is_some() {
                self.1 = true;
            }
            visit::visit_expr(self, e);
        }
        fn visit_macro(&mut self, m: &'a syn::Macro) {
            if let Ok(x) = m.parse_body_with(Punctuated::<Expr, Token![,]>::parse_terminated) {
                for e in x.iter() {
                    self.visit_expr(e);
                }
            }
        }
    }
    let mut f = F(n, false);
    f.visit_expr(e);
    f.1
}

impl<'ast> Body<'_, 'ast> {
    /// What is done with the value an opening gives.
    fn usage(&self, open: &'ast Expr) -> (How, String) {
        let mut child: &Expr = open;
        for ctx in self.stack.iter().rev() {
            match ctx {
                Ctx::Let => return (How::Moved, "let".into()),
                Ctx::Mac(name) => return (How::Macro, name.clone()),
                Ctx::E(parent) => match parent {
                    Expr::Reference(_)
                    | Expr::Paren(_)
                    | Expr::Try(_)
                    | Expr::Await(_)
                    | Expr::Unary(_)
                    | Expr::Cast(_)
                    | Expr::Group(_)
                    | Expr::Macro(_) => {
                        child = parent;
                    }
                    Expr::MethodCall(m) => {
                        let how = if std::ptr::eq(&*m.receiver, child) {
                            How::Receiver
                        } else {
                            How::MethodArg
                        };
                        return (how, m.method.to_string());
                    }
                    Expr::Call(c) => {
                        let name = match &*c.func {
                            Expr::Path(p) => p
                                .path
                                .segments
                                .iter()
                                .map(|s| s.ident.to_string())
                                .collect::<Vec<_>>()
                                .join("::"),
                            _ => "?".into(),
                        };
                        return (How::FnArg, name);
                    }
                    Expr::Binary(b) => {
                        use syn::BinOp::{Eq, Ge, Gt, Le, Lt, Ne};
                        let cmp = matches!(b.op, Eq(_) | Ne(_) | Lt(_) | Le(_) | Gt(_) | Ge(_));
                        return (
                            if cmp { How::Compared } else { How::Operator },
                            String::new(),
                        );
                    }
                    Expr::If(i) => {
                        return (
                            if std::ptr::eq(&*i.cond, child) {
                                How::Branched
                            } else {
                                How::Moved
                            },
                            "if".into(),
                        )
                    }
                    Expr::Match(m) => {
                        return (
                            if std::ptr::eq(&*m.expr, child) {
                                How::Branched
                            } else {
                                How::Moved
                            },
                            "match".into(),
                        )
                    }
                    Expr::Field(_) | Expr::Index(_) => return (How::PartRead, String::new()),
                    Expr::Struct(_) => return (How::Moved, "struct field".into()),
                    Expr::Let(_) => return (How::Branched, "if let".into()),
                    _ => return (How::Moved, "value".into()),
                },
            }
        }
        (How::Moved, "value".into())
    }

    fn type_paths(&self, ty: &Type, out: &mut Vec<String>) {
        self.tc.collect(self.n, ty, out);
    }
}

impl<'ast> Visit<'ast> for Body<'_, 'ast> {
    fn visit_expr(&mut self, e: &'ast Expr) {
        if let (Some(method), Expr::MethodCall(m)) = (open_method(self.n, e), e) {
            let (how, what) = self.usage(e);
            self.c.opens.push(OpenSite {
                line: m.method.span().start().line,
                method,
                how,
                what,
            });
        }
        self.stack.push(Ctx::E(e));
        visit::visit_expr(self, e);
        self.stack.pop();
    }

    fn visit_local(&mut self, l: &'ast syn::Local) {
        self.stack.push(Ctx::Let);
        visit::visit_local(self, l);
        self.stack.pop();
    }

    fn visit_expr_method_call(&mut self, m: &'ast syn::ExprMethodCall) {
        self.c.calls += 1;
        let name = m.method.to_string();
        let line = m.method.span().start().line;
        if self.n.wrap_methods.contains(&name) {
            self.c.creates.push(CreateSite {
                line,
                kind: CreateKind::Mask,
                what: name.clone(),
                from_open: has_open(self.n, &m.receiver),
                ty_text: vec![],
                ty_paths: vec![],
            });
        }
        if self.n.parse_methods.contains(&name) {
            let (mut text, mut paths) = (vec![], vec![]);
            if let Some(t) = &m.turbofish {
                for g in &t.args {
                    if let GenericArgument::Type(ty) = g {
                        text.push(txt(ty));
                        self.type_paths(ty, &mut paths);
                    }
                }
            }
            for a in &m.args {
                if let Expr::Lit(syn::ExprLit {
                    lit: syn::Lit::Str(st),
                    ..
                }) = a
                {
                    let value = st.value();
                    if let Ok(ty) = syn::parse_str::<Type>(&value) {
                        self.type_paths(&ty, &mut paths);
                    }
                    text.push(value);
                }
            }
            self.c.creates.push(CreateSite {
                line,
                kind: CreateKind::Parse,
                what: name.clone(),
                from_open: has_open(self.n, &m.receiver),
                ty_text: text,
                ty_paths: paths,
            });
        }
        let on_self = matches!(&*m.receiver, Expr::Path(p) if p.path.is_ident("self"));
        self.c.edges.push(Edge::Method {
            name,
            args: m.args.len(),
            on_self,
        });
        visit::visit_expr_method_call(self, m);
    }

    fn visit_expr_call(&mut self, c: &'ast syn::ExprCall) {
        self.c.calls += 1;
        if let Expr::Path(p) = &*c.func {
            let segs: Vec<String> = p
                .path
                .segments
                .iter()
                .map(|s| s.ident.to_string())
                .collect();
            let n = segs.len();
            let last = segs.last().cloned().unwrap_or_default();
            let owner = if n >= 2 {
                segs[n - 2].clone()
            } else {
                String::new()
            };
            let line = p
                .path
                .segments
                .last()
                .map(|s| s.ident.span().start().line)
                .unwrap_or(0);
            if self.n.wrap_types.contains(&owner) && self.n.wrap_functions.contains(&last) {
                self.c.creates.push(CreateSite {
                    line,
                    kind: CreateKind::Wrap,
                    what: format!("{owner}::{last}"),
                    from_open: c.args.iter().any(|a| has_open(self.n, a)),
                    ty_text: vec![],
                    ty_paths: vec![],
                });
            }
            if self.n.parse_functions.contains(&last) && self.n.parse_modules.contains(&owner) {
                let (mut text, mut paths) = (vec![], vec![]);
                if let Some(PathArguments::AngleBracketed(a)) =
                    p.path.segments.last().map(|s| &s.arguments)
                {
                    for g in &a.args {
                        if let GenericArgument::Type(ty) = g {
                            text.push(txt(ty));
                            self.type_paths(ty, &mut paths);
                        }
                    }
                }
                self.c.creates.push(CreateSite {
                    line,
                    kind: CreateKind::Parse,
                    what: format!("{owner}::{last}"),
                    from_open: c.args.iter().any(|a| has_open(self.n, a)),
                    ty_text: text,
                    ty_paths: paths,
                });
            }
            let qself = p.qself.as_ref().and_then(|q| match &*q.ty {
                Type::Path(t) => t.path.segments.last().map(|s| s.ident.to_string()),
                _ => None,
            });
            self.c.edges.push(Edge::Path {
                segs,
                args: c.args.len(),
                qself,
            });
        }
        visit::visit_expr_call(self, c);
    }

    fn visit_expr_path(&mut self, p: &'ast syn::ExprPath) {
        // a function named as a value: `.map(Self::foo)`, `.and_then(helper)`
        if p.path.segments.len() >= 2 {
            let segs: Vec<String> = p
                .path
                .segments
                .iter()
                .map(|s| s.ident.to_string())
                .collect();
            self.c.edges.push(Edge::Value { segs });
        }
        visit::visit_expr_path(self, p);
    }

    fn visit_macro(&mut self, m: &'ast syn::Macro) {
        // arguments of expression-like macros (format!, vec!, try_join!, logger::info!)
        if let Ok(exprs) = m.parse_body_with(Punctuated::<Expr, Token![,]>::parse_terminated) {
            let name = m
                .path
                .segments
                .last()
                .map(|s| s.ident.to_string())
                .unwrap_or_default();
            // the parsed arguments do not outlive this call, so their uses are classified here
            let mut b = Body {
                n: self.n,
                tc: self.tc,
                c: &mut *self.c,
                stack: vec![Ctx::Mac(name)],
            };
            for e in exprs.iter() {
                b.visit_expr(e);
            }
        }
    }

    fn visit_item_fn(&mut self, _: &'ast syn::ItemFn) {} // nested fns are reported on their own
}

/// One function with a body, outside test code.
#[derive(Clone, Debug)]
pub(crate) struct FnFact {
    pub line: usize,
    pub end: usize,
    pub name: String,
    /// the trait of the enclosing impl or trait definition
    pub impl_trait: Option<String>,
    /// last path segment of the enclosing impl's type; empty outside impls
    pub impl_type: String,
    /// enclosing inline modules
    pub mods: Vec<String>,
    pub calls: usize,
    pub stmts: usize,
    pub params: usize,
    pub recv: bool,
    pub edges: Vec<Edge>,
    pub opens: Vec<OpenSite>,
    pub creates: Vec<CreateSite>,
    pub is_const: bool,
    pub is_async: bool,
    pub is_unsafe_or_extern: bool,
    /// the return type holds an `impl Trait`
    pub returns_impl_trait: bool,
    /// (line, column) of the first token after the function's own attributes
    pub insert_at: (usize, usize),
    /// an attribute of deja's own is already on it, directly or inside `cfg_attr`
    pub has_deja_attribute: bool,
    /// the name of the call site: `name`, `Type::name` or `<Type as Trait>::name`
    pub site: String,
    /// the function, or an impl or module around it, is under a `#[cfg(..)]`
    pub cfg_gated: bool,
    pub sig: SigFacts,
}

#[derive(Clone)]
struct ImplCtx {
    trait_: Option<String>,
    ty: String,
}

pub(crate) struct FnScan<'a> {
    n: &'a Names,
    sigs: &'a HashMap<(usize, usize), SigFacts>,
    test_depth: usize,
    impls: Vec<ImplCtx>,
    mods: Vec<String>,
    /// what a function's site name is prefixed with: an impl, a trait, an enclosing function;
    /// `None` for a module
    scopes: Vec<Option<String>>,
    /// enclosing items under a `#[cfg(..)]`
    cfg_depth: usize,
    pub out: Vec<FnFact>,
}

fn has_cfg(attrs: &[Attribute]) -> bool {
    attrs.iter().any(|a| a.path().is_ident("cfg"))
}

/// deja's own crate name, as it appears in attribute paths.
const OWN_CRATE: &str = "deja";

/// Tokens as text with whitespace normalised: one space between two words and after a comma,
/// none elsewhere.
pub(crate) fn compact(ts: TokenStream) -> String {
    fn word(out: &mut String, w: &str) {
        if out
            .chars()
            .last()
            .is_some_and(|c| c.is_alphanumeric() || c == '_' || c == '"')
        {
            out.push(' ');
        }
        out.push_str(w);
    }
    fn walk(ts: TokenStream, out: &mut String) {
        for t in ts {
            match t {
                TokenTree::Group(g) => {
                    let (open, close) = match g.delimiter() {
                        proc_macro2::Delimiter::Parenthesis => ("(", ")"),
                        proc_macro2::Delimiter::Brace => ("{", "}"),
                        proc_macro2::Delimiter::Bracket => ("[", "]"),
                        proc_macro2::Delimiter::None => ("", ""),
                    };
                    out.push_str(open);
                    walk(g.stream(), out);
                    if out.ends_with(' ') {
                        out.pop();
                    }
                    out.push_str(close);
                }
                TokenTree::Ident(i) => word(out, &i.to_string()),
                TokenTree::Literal(l) => word(out, &l.to_string()),
                TokenTree::Punct(p) => {
                    out.push(p.as_char());
                    if p.as_char() == ',' {
                        out.push(' ');
                    }
                }
            }
        }
    }
    let mut out = String::new();
    walk(ts, &mut out);
    out.trim_end().to_string()
}

/// Whether the tokens hold a path that starts with deja's own crate (`deja::..`).
fn names_own_crate(ts: TokenStream) -> bool {
    let mut own = false;
    for t in ts {
        match &t {
            TokenTree::Punct(p) if own && p.as_char() == ':' => return true,
            TokenTree::Group(g) if names_own_crate(g.stream()) => return true,
            _ => {}
        }
        own = matches!(&t, TokenTree::Ident(i) if i == OWN_CRATE);
    }
    false
}

fn holds_impl(ts: TokenStream) -> bool {
    ts.into_iter().any(|t| match t {
        TokenTree::Ident(i) => i == "impl",
        TokenTree::Group(g) => holds_impl(g.stream()),
        _ => false,
    })
}

impl<'a> FnScan<'a> {
    pub fn new(n: &'a Names, sigs: &'a HashMap<(usize, usize), SigFacts>) -> Self {
        Self {
            n,
            sigs,
            test_depth: 0,
            impls: vec![],
            mods: vec![],
            scopes: vec![],
            cfg_depth: 0,
            out: vec![],
        }
    }

    fn site(&self, sig: &Signature) -> String {
        match self.scopes.last() {
            Some(Some(prefix)) => format!("{prefix}::{}", sig.ident),
            _ => sig.ident.to_string(),
        }
    }

    fn emit(
        &mut self,
        attrs: &[Attribute],
        first: proc_macro2::Span,
        block: &syn::Block,
        sig: &Signature,
    ) {
        if self.test_depth > 0 || is_test_attr(self.n, attrs) {
            return;
        }
        let at = sig.ident.span().start();
        let facts = self
            .sigs
            .get(&(at.line, at.column))
            .cloned()
            .unwrap_or_default();
        let mut c = Counts::default();
        Body {
            n: self.n,
            tc: &facts.ctx,
            c: &mut c,
            stack: Vec::new(),
        }
        .visit_block(block);
        let recv = sig.inputs.iter().any(|a| matches!(a, FnArg::Receiver(_)));
        let has_deja_attribute = attrs
            .iter()
            .any(|a| names_own_crate(a.meta.to_token_stream()));
        let returns_impl_trait = match &sig.output {
            ReturnType::Default => false,
            ReturnType::Type(_, ty) => holds_impl(ty.to_token_stream()),
        };
        let imp = self.impls.last();
        let start = first.start();
        self.out.push(FnFact {
            line: sig.span().start().line,
            end: block.span().end().line,
            name: sig.ident.to_string(),
            impl_trait: imp.and_then(|i| i.trait_.clone()),
            impl_type: imp.map(|i| i.ty.clone()).unwrap_or_default(),
            mods: self.mods.clone(),
            calls: c.calls,
            stmts: block.stmts.len(),
            params: sig.inputs.len() - usize::from(recv),
            recv,
            edges: c.edges,
            opens: c.opens,
            creates: c.creates,
            is_const: sig.constness.is_some(),
            is_async: sig.asyncness.is_some(),
            is_unsafe_or_extern: sig.unsafety.is_some() || sig.abi.is_some(),
            returns_impl_trait,
            insert_at: (start.line, start.column),
            has_deja_attribute,
            site: self.site(sig),
            cfg_gated: self.cfg_depth > 0 || has_cfg(attrs),
            sig: facts,
        });
    }
}

fn first_span(
    vis: &syn::Visibility,
    defaultness: Option<&Token![default]>,
    sig: &Signature,
) -> proc_macro2::Span {
    match vis {
        syn::Visibility::Inherited => match defaultness {
            Some(d) => d.span(),
            None => sig.span(),
        },
        other => other.span(),
    }
}

impl<'ast> Visit<'ast> for FnScan<'_> {
    fn visit_item_mod(&mut self, m: &'ast syn::ItemMod) {
        let t = is_test_attr(self.n, &m.attrs) || self.n.test_mods.contains(&m.ident.to_string());
        self.test_depth += usize::from(t);
        self.mods.push(m.ident.to_string());
        self.scopes.push(None);
        self.cfg_depth += usize::from(has_cfg(&m.attrs));
        visit::visit_item_mod(self, m);
        self.cfg_depth -= usize::from(has_cfg(&m.attrs));
        self.scopes.pop();
        self.mods.pop();
        self.test_depth -= usize::from(t);
    }

    fn visit_item_fn(&mut self, f: &'ast syn::ItemFn) {
        self.emit(&f.attrs, first_span(&f.vis, None, &f.sig), &f.block, &f.sig);
        self.scopes.push(Some(self.site(&f.sig)));
        visit::visit_item_fn(self, f);
        self.scopes.pop();
    }

    fn visit_item_impl(&mut self, i: &'ast syn::ItemImpl) {
        let t = is_test_attr(self.n, &i.attrs);
        self.test_depth += usize::from(t);
        let ty = match &*i.self_ty {
            Type::Path(p) => p
                .path
                .segments
                .last()
                .map(|s| s.ident.to_string())
                .unwrap_or_default(),
            _ => String::new(),
        };
        let trait_ = i.trait_.as_ref().map(|(_, p, _)| {
            p.segments
                .last()
                .map(|s| s.ident.to_string())
                .unwrap_or_default()
        });
        self.impls.push(ImplCtx { trait_, ty });
        let self_ty = compact(i.self_ty.to_token_stream());
        self.scopes.push(Some(match &i.trait_ {
            Some((_, path, _)) => format!("<{self_ty} as {}>", compact(path.to_token_stream())),
            None => self_ty,
        }));
        self.cfg_depth += usize::from(has_cfg(&i.attrs));
        visit::visit_item_impl(self, i);
        self.cfg_depth -= usize::from(has_cfg(&i.attrs));
        self.scopes.pop();
        self.impls.pop();
        self.test_depth -= usize::from(t);
    }

    fn visit_impl_item_fn(&mut self, f: &'ast syn::ImplItemFn) {
        self.emit(
            &f.attrs,
            first_span(&f.vis, f.defaultness.as_ref(), &f.sig),
            &f.block,
            &f.sig,
        );
        self.scopes.push(Some(self.site(&f.sig)));
        visit::visit_impl_item_fn(self, f);
        self.scopes.pop();
    }

    fn visit_item_trait(&mut self, t: &'ast syn::ItemTrait) {
        self.impls.push(ImplCtx {
            trait_: Some(t.ident.to_string()),
            ty: String::new(),
        });
        self.scopes.push(Some(t.ident.to_string()));
        visit::visit_item_trait(self, t);
        self.scopes.pop();
        self.impls.pop();
    }

    fn visit_trait_item_fn(&mut self, f: &'ast syn::TraitItemFn) {
        if let Some(b) = &f.default {
            self.emit(&f.attrs, f.sig.span(), b, &f.sig);
        }
        self.scopes.push(Some(self.site(&f.sig)));
        visit::visit_trait_item_fn(self, f);
        self.scopes.pop();
    }
}
