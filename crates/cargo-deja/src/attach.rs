//! `cargo deja attach`: put the configured attribute line before every marked function, or take
//! those lines out again.
//!
//! The text is inserted at the byte offset the rule reports for each function; nothing else of a
//! file is touched and no file is reprinted. Every changed file is parsed again, and the
//! attributes found on its functions are compared with the ones inserted, before anything is
//! written.

use std::{
    collections::{BTreeMap, HashMap},
    fs,
    path::Path,
    process::ExitCode,
};

use deja_rule::{Analysis, Config, Sources};
use syn::visit::Visit;

/// How `attach` was asked to run.
pub struct Options<'a> {
    pub write: bool,
    pub patch: Option<&'a Path>,
    /// only these crates
    pub crates: Option<&'a [String]>,
    /// remove the lines a previous attach inserted
    pub revert: bool,
}

/// One insertion.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Insert {
    pub offset: usize,
    /// the function's first token is the first thing on its line
    pub starts_line: bool,
    /// the attribute
    pub text: String,
}

/// The file with each attribute inserted at its offset. Offsets refer to `text`.
pub fn apply(text: &str, inserts: &[Insert]) -> String {
    let mut sorted: Vec<&Insert> = inserts.iter().collect();
    sorted.sort_by_key(|ins| std::cmp::Reverse(ins.offset));
    let mut out = text.to_string();
    for ins in sorted {
        let at = ins.offset.min(out.len());
        let line_start = out[..at].rfind('\n').map(|i| i + 1).unwrap_or(0);
        let piece = if ins.starts_line {
            let indent = out[line_start..at].trim_start_matches('\u{feff}');
            let line_end = out[at..].find('\n').map(|i| at + i).unwrap_or(out.len());
            let newline = if out[..line_end].ends_with('\r') {
                "\r\n"
            } else {
                "\n"
            };
            format!("{}{newline}{indent}", ins.text)
        } else {
            format!("{} ", ins.text)
        };
        out.insert_str(at, &piece);
    }
    out
}

fn squeeze(s: &str) -> String {
    s.chars().filter(|c| !c.is_whitespace()).collect()
}

/// Every attribute on a function of the file, whitespace removed, with its count; `Err` when the
/// file does not parse.
pub fn function_attributes(text: &str) -> Result<HashMap<String, usize>, String> {
    #[derive(Default)]
    struct Collector(HashMap<String, usize>);
    impl Collector {
        fn look(&mut self, attrs: &[syn::Attribute]) {
            use quote::ToTokens;
            for a in attrs {
                *self
                    .0
                    .entry(squeeze(&a.to_token_stream().to_string()))
                    .or_default() += 1;
            }
        }
    }
    impl<'ast> Visit<'ast> for Collector {
        fn visit_item_fn(&mut self, f: &'ast syn::ItemFn) {
            self.look(&f.attrs);
            syn::visit::visit_item_fn(self, f);
        }
        fn visit_impl_item_fn(&mut self, f: &'ast syn::ImplItemFn) {
            self.look(&f.attrs);
            syn::visit::visit_impl_item_fn(self, f);
        }
        fn visit_trait_item_fn(&mut self, f: &'ast syn::TraitItemFn) {
            self.look(&f.attrs);
            syn::visit::visit_trait_item_fn(self, f);
        }
    }
    let ast = syn::parse_file(text).map_err(|e| format!("line {}: {e}", e.span().start().line))?;
    let mut c = Collector::default();
    c.visit_file(&ast);
    Ok(c.0)
}

/// Proof that `new` is `old` plus exactly the given attributes, each on a function.
fn verify_added(old: &str, new: &str, added: &[String]) -> Result<(), String> {
    let mut expected = function_attributes(old).unwrap_or_default();
    for a in added {
        *expected.entry(squeeze(a)).or_default() += 1;
    }
    let after =
        function_attributes(new).map_err(|e| format!("does not parse after the change: {e}"))?;
    if after == expected {
        Ok(())
    } else {
        let landed: usize = added
            .iter()
            .filter(|a| after.get(&squeeze(a)).copied().unwrap_or(0) >= expected[&squeeze(a)])
            .count();
        Err(format!(
            "{} attribute(s) inserted but only {landed} found on functions after parsing again",
            added.len()
        ))
    }
}

/// A unified diff of one file, three lines of context. `changes` maps a line of `old` (from 0)
/// to the lines that replace it; a replacement that ends with the old line is an insertion
/// before it, an empty one a deletion.
pub fn unified_diff(path: &str, old: &str, changes: &BTreeMap<usize, Vec<String>>) -> String {
    const CONTEXT: usize = 3;
    let lines: Vec<&str> = old.split_inclusive('\n').collect();
    let changed: Vec<(usize, &Vec<String>)> = changes.iter().map(|(l, n)| (*l, n)).collect();
    let emit = |out: &mut String, sign: char, text: &str| {
        out.push(sign);
        out.push_str(text);
        if !text.ends_with('\n') {
            out.push_str("\n\\ No newline at end of file\n");
        }
    };
    let mut out = format!("--- a/{path}\n+++ b/{path}\n");
    let mut i = 0;
    let mut shift: isize = 0;
    while i < changed.len() {
        let mut j = i;
        while j + 1 < changed.len() && changed[j + 1].0 <= changed[j].0 + 2 * CONTEXT {
            j += 1;
        }
        let from = changed[i].0.saturating_sub(CONTEXT);
        let to = (changed[j].0 + CONTEXT + 1).min(lines.len());
        let mut body = String::new();
        let (mut added, mut removed) = (0usize, 0usize);
        let mut next = i;
        for (l, line) in lines.iter().enumerate().take(to).skip(from) {
            if next <= j && changed[next].0 == l {
                let new = changed[next].1;
                if new.last().map(String::as_str) == Some(*line) {
                    for n in &new[..new.len() - 1] {
                        emit(&mut body, '+', n);
                        added += 1;
                    }
                    emit(&mut body, ' ', line);
                } else {
                    emit(&mut body, '-', line);
                    removed += 1;
                    for n in new {
                        emit(&mut body, '+', n);
                        added += 1;
                    }
                }
                next += 1;
            } else {
                emit(&mut body, ' ', line);
            }
        }
        let old_len = to - from;
        let new_len = old_len + added - removed;
        let new_from = (from as isize + shift) as usize;
        // a range of no lines is written with the line before it
        let old_start = if old_len == 0 { from } else { from + 1 };
        let new_start = if new_len == 0 { new_from } else { new_from + 1 };
        out.push_str(&format!(
            "@@ -{old_start},{old_len} +{new_start},{new_len} @@\n"
        ));
        out.push_str(&body);
        shift += added as isize - removed as isize;
        i = j + 1;
    }
    out
}

fn line_starts(lines: &[&str]) -> Vec<usize> {
    let mut starts = Vec::with_capacity(lines.len());
    let mut at = 0;
    for l in lines {
        starts.push(at);
        at += l.len();
    }
    starts
}

/// The per-line changes that put `inserts` into `old`.
fn insert_changes(old: &str, inserts: &[Insert]) -> BTreeMap<usize, Vec<String>> {
    let lines: Vec<&str> = old.split_inclusive('\n').collect();
    let starts = line_starts(&lines);
    let mut per_line: BTreeMap<usize, Vec<Insert>> = BTreeMap::new();
    for ins in inserts {
        let line = starts
            .partition_point(|s| *s <= ins.offset)
            .saturating_sub(1);
        per_line.entry(line).or_default().push(Insert {
            offset: ins.offset - starts[line],
            ..ins.clone()
        });
    }
    per_line
        .into_iter()
        .map(|(line, ins)| {
            (
                line,
                apply(lines[line], &ins)
                    .split_inclusive('\n')
                    .map(str::to_string)
                    .collect(),
            )
        })
        .collect()
}

/// The attribute template as a matcher: the literal pieces around `{site}` and `{makes}`.
pub struct Template {
    pieces: Vec<Piece>,
}

enum Piece {
    Text(String),
    Site,
    Makes,
}

const MAKES: &str = ", makes";

impl Template {
    /// `None` when the template has no `deja::auto(` in it or does not start with literal text:
    /// then nothing can be recognised safely.
    pub fn new(attribute: &str) -> Option<Self> {
        let mut pieces = vec![];
        let mut rest = attribute.trim();
        while !rest.is_empty() {
            let next = [("{site}", true), ("{makes}", false)]
                .iter()
                .filter_map(|(p, site)| rest.find(p).map(|at| (at, p.len(), *site)))
                .min();
            match next {
                Some((at, len, site)) => {
                    if at > 0 {
                        pieces.push(Piece::Text(rest[..at].to_string()));
                    }
                    pieces.push(if site { Piece::Site } else { Piece::Makes });
                    rest = &rest[at + len..];
                }
                None => {
                    pieces.push(Piece::Text(rest.to_string()));
                    rest = "";
                }
            }
        }
        let literal: String = pieces
            .iter()
            .filter_map(|p| {
                if let Piece::Text(t) = p {
                    Some(t.as_str())
                } else {
                    None
                }
            })
            .collect();
        (matches!(pieces.first(), Some(Piece::Text(_))) && literal.contains("deja::auto("))
            .then_some(Self { pieces })
    }

    fn first(&self) -> &str {
        match self.pieces.first() {
            Some(Piece::Text(t)) => t,
            _ => "",
        }
    }

    /// Length of an attribute made from this template at the start of `text`.
    fn matches(&self, text: &str) -> Option<usize> {
        let mut at = 0;
        for piece in &self.pieces {
            let rest = &text[at..];
            match piece {
                Piece::Text(t) => {
                    if !rest.starts_with(t.as_str()) {
                        return None;
                    }
                    at += t.len();
                }
                // the body of a string literal: up to the closing quote
                Piece::Site => {
                    let mut escaped = false;
                    let mut end = None;
                    for (i, c) in rest.char_indices() {
                        match c {
                            _ if escaped => escaped = false,
                            '\\' => escaped = true,
                            '"' => {
                                end = Some(i);
                                break;
                            }
                            _ => {}
                        }
                    }
                    at += end?;
                }
                Piece::Makes => {
                    if rest.starts_with(MAKES) {
                        at += MAKES.len();
                    }
                }
            }
        }
        Some(at)
    }

    /// The line without the attributes made from this template, and how many there were. `None`
    /// for the line when it held nothing else and goes away whole.
    fn strip(&self, line: &str) -> (Option<String>, usize) {
        let mut out = String::new();
        let mut rest = line;
        let mut found = 0;
        while let Some(at) = rest.find(self.first()) {
            match self.matches(&rest[at..]) {
                Some(len) => {
                    found += 1;
                    out.push_str(&rest[..at]);
                    rest = &rest[at + len..];
                    rest = rest.strip_prefix(' ').unwrap_or(rest);
                }
                None => {
                    let step = at + rest[at..].chars().next().map(char::len_utf8).unwrap_or(1);
                    out.push_str(&rest[..step]);
                    rest = &rest[step..];
                }
            }
        }
        out.push_str(rest);
        if found > 0 && out.trim().is_empty() {
            (None, found)
        } else {
            (Some(out), found)
        }
    }

    /// The per-line changes that take every attribute made from this template out of `old`.
    pub fn removals(&self, old: &str) -> (BTreeMap<usize, Vec<String>>, usize) {
        let mut changes = BTreeMap::new();
        let mut total = 0;
        for (i, line) in old.split_inclusive('\n').enumerate() {
            if !line.contains(self.first()) {
                continue;
            }
            let (new, found) = self.strip(line);
            if found > 0 {
                total += found;
                changes.insert(i, new.into_iter().collect());
            }
        }
        (changes, total)
    }
}

/// `old` with the per-line changes applied.
fn rewrite(old: &str, changes: &BTreeMap<usize, Vec<String>>) -> String {
    let mut out = String::with_capacity(old.len());
    for (i, line) in old.split_inclusive('\n').enumerate() {
        match changes.get(&i) {
            Some(new) => new.iter().for_each(|n| out.push_str(n)),
            None => out.push_str(line),
        }
    }
    out
}

/// What is done to one file: the per-line changes, the number of attributes, the attributes added.
type Plan = (BTreeMap<usize, Vec<String>>, usize, Vec<String>);

pub fn run(
    a: &Analysis,
    config: &Config,
    root: &Path,
    sources: &Sources,
    opts: &Options<'_>,
) -> Result<ExitCode, String> {
    let sample = config.attach.render("probe", true);
    if sample.contains("{host}") {
        return Err("[attach] attribute uses {host} but [attach] host is not set".into());
    }
    function_attributes(&format!("{sample}\nfn probe() {{}}\n"))
        .map_err(|e| format!("[attach] attribute is not an attribute: {e}"))?;
    if let Some(crates) = opts.crates {
        if let Some(unknown) = crates.iter().find(|c| !a.by_crate.contains_key(c.as_str())) {
            return Err(format!(
                "--crates: no crate `{unknown}` with analysed functions"
            ));
        }
    }
    let wanted = |krate: &str| {
        opts.crates
            .is_none_or(|list| list.iter().any(|c| c == krate))
    };
    let crates_dir = config.workspace.crates_dir.trim_end_matches('/');

    // file -> (per-line changes, number of attributes, the attributes added)
    let mut plans: BTreeMap<&str, Plan> = BTreeMap::new();
    let texts: HashMap<&str, &str> = sources
        .files
        .iter()
        .map(|f| (f.path.as_str(), f.text.as_str()))
        .collect();
    if opts.revert {
        let written = config
            .attach
            .attribute
            .trim()
            .replace("{host}", config.attach.host.as_deref().unwrap_or("{host}"));
        let template = Template::new(&written).ok_or("--revert needs an [attach] attribute that starts with literal text and holds `deja::auto(`")?;
        for f in &sources.files {
            if !wanted(f.path.split('/').next().unwrap_or("")) {
                continue;
            }
            let (changes, found) = template.removals(&f.text);
            if found > 0 {
                plans.insert(f.path.as_str(), (changes, found, vec![]));
            }
        }
    } else {
        let mut by_file: BTreeMap<&str, Vec<Insert>> = BTreeMap::new();
        for f in a.functions.iter().filter(|f| f.marked && wanted(&f.krate)) {
            by_file.entry(f.file.as_str()).or_default().push(Insert {
                offset: f.byte_offset,
                starts_line: f.starts_line,
                text: config.attach.render(&f.site, f.makes),
            });
        }
        for (file, inserts) in by_file {
            let old = texts
                .get(file)
                .copied()
                .ok_or_else(|| format!("{file}: source not loaded"))?;
            let added = inserts.iter().map(|i| i.text.clone()).collect();
            plans.insert(file, (insert_changes(old, &inserts), inserts.len(), added));
        }
    }

    let mut patch_text = String::new();
    let mut failures: Vec<String> = vec![];
    let mut results: Vec<(&str, String)> = vec![];
    let mut total = 0usize;
    for (file, (changes, count, added)) in &plans {
        let old = texts
            .get(file)
            .copied()
            .ok_or_else(|| format!("{file}: source not loaded"))?;
        let new = rewrite(old, changes);
        let proof = if opts.revert {
            // the other way round: the old file is the new one plus the removed attributes
            function_attributes(&new)
                .map(|_| ())
                .map_err(|e| format!("does not parse after the change: {e}"))
        } else {
            verify_added(old, &new, added)
        };
        if let Err(e) = proof {
            failures.push(format!("{crates_dir}/{file}: {e}"));
        }
        total += count;
        patch_text.push_str(&unified_diff(&format!("{crates_dir}/{file}"), old, changes));
        results.push((file, new));
    }
    if !failures.is_empty() {
        for f in &failures {
            eprintln!("FAIL  {f}");
        }
        return Err(format!(
            "{} file(s) would be broken; nothing was written",
            failures.len()
        ));
    }
    match opts.patch {
        Some(p) => {
            if let Some(dir) = p.parent().filter(|d| !d.as_os_str().is_empty()) {
                fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
            }
            fs::write(p, &patch_text).map_err(|e| format!("{}: {e}", p.display()))?;
        }
        None if !opts.write => print!("{patch_text}"),
        None => {}
    }
    if opts.write {
        let crates = root.join(&config.workspace.crates_dir);
        for (file, new) in &results {
            let path = crates.join(file);
            fs::write(&path, new).map_err(|e| format!("{}: {e}", path.display()))?;
        }
    }
    let scope = opts
        .crates
        .map(|c| format!(" (crates: {})", c.join(", ")))
        .unwrap_or_default();
    if opts.revert {
        eprintln!("attach --revert: {total} attribute line(s) in {} file(s){scope}; every changed file parses again", results.len());
    } else {
        let makes = plans
            .values()
            .flat_map(|p| &p.2)
            .filter(|t| t.contains(MAKES))
            .count();
        eprintln!(
            "attach: {total} function(s) in {} file(s){scope}, {makes} of them with `makes`; every changed file parses again and each inserted attribute sits on a function",
            results.len()
        );
        let skipped: Vec<String> = a
            .skipped
            .iter()
            .map(|(reason, n)| format!("{n} {}", reason.key()))
            .collect();
        if !skipped.is_empty() {
            eprintln!(
                "attach: boundaries not marked (whole workspace): {} (see `cargo deja report`)",
                skipped.join(", ")
            );
        }
    }
    match (opts.write, opts.patch) {
        (true, Some(p)) => eprintln!("attach: files written; patch at {}", p.display()),
        (true, None) => eprintln!("attach: files written"),
        (false, Some(p)) => eprintln!(
            "attach: nothing written (no --write); patch at {}",
            p.display()
        ),
        (false, None) => eprintln!("attach: nothing written (no --write); patch printed above"),
    }
    Ok(ExitCode::SUCCESS)
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEMPLATE: &str =
        "#[cfg_attr(feature = \"deja\", deja::auto(host = app::Host, site = \"{site}\"{makes}))]";

    fn attr(site: &str, makes: bool) -> String {
        TEMPLATE
            .replace("{site}", site)
            .replace("{makes}", if makes { MAKES } else { "" })
    }

    fn insert(src: &str, needle: &str, starts_line: bool, text: String) -> Insert {
        Insert {
            offset: src.find(needle).expect("needle"),
            starts_line,
            text,
        }
    }

    #[test]
    fn inserts_a_line_with_the_same_indent() {
        let src = "impl X {\n    /// doc\n    #[inline]\n    pub fn a(&self) {}\n}\n";
        let a = attr("X::a", false);
        let new = apply(src, &[insert(src, "pub fn", true, a.clone())]);
        assert_eq!(
            new,
            format!(
                "impl X {{\n    /// doc\n    #[inline]\n    {a}\n    pub fn a(&self) {{}}\n}}\n"
            )
        );
        assert_eq!(verify_added(src, &new, &[a]), Ok(()));
    }

    #[test]
    fn inserts_inline_when_the_function_does_not_start_its_line() {
        let src = "impl X { fn a() {} fn b() {} }\n";
        let (a, b) = (attr("X::a", false), attr("X::b", true));
        let new = apply(
            src,
            &[
                insert(src, "fn a", false, a.clone()),
                insert(src, "fn b", false, b.clone()),
            ],
        );
        assert_eq!(
            new,
            format!("impl X {{ {a} fn a() {{}} {b} fn b() {{}} }}\n")
        );
        assert_eq!(verify_added(src, &new, &[a, b]), Ok(()));
    }

    #[test]
    fn keeps_crlf_line_endings() {
        let src = "fn a() {}\r\nfn b() {}\r\n";
        let b = attr("b", false);
        let new = apply(src, &[insert(src, "fn b", true, b.clone())]);
        assert_eq!(new, format!("fn a() {{}}\r\n{b}\r\nfn b() {{}}\r\n"));
    }

    #[test]
    fn diff_has_one_added_line_per_function_and_correct_headers() {
        let src = "// 1\n// 2\n// 3\n// 4\nfn a() {}\n// 6\n// 7\n// 8\n// 9\n// 10\n// 11\n// 12\nfn b() {}";
        let (a, b) = (attr("a", false), attr("b", true));
        let changes = insert_changes(
            src,
            &[
                insert(src, "fn a", true, a.clone()),
                insert(src, "fn b", true, b.clone()),
            ],
        );
        let diff = unified_diff("crates/x/src/lib.rs", src, &changes);
        let expected = format!(
            "--- a/crates/x/src/lib.rs\n+++ b/crates/x/src/lib.rs\n@@ -2,7 +2,8 @@\n // 2\n // 3\n // 4\n+{a}\n fn a() {{}}\n // 6\n // 7\n // 8\n@@ -10,4 +11,5 @@\n // 10\n // 11\n // 12\n+{b}\n fn b() {{}}\n\\ No newline at end of file\n"
        );
        assert_eq!(diff, expected);
        assert_eq!(
            rewrite(src, &changes),
            apply(
                src,
                &[insert(src, "fn a", true, a), insert(src, "fn b", true, b)]
            )
        );
    }

    #[test]
    fn a_broken_insert_is_caught_by_parsing_again() {
        // lands inside a string: the file still parses, but no function carries the attribute
        let plain = "#[deja::auto]".to_string();
        let src = "fn a() { let s = \"text\"; }\n";
        let new = apply(src, &[insert(src, "text", false, plain.clone())]);
        assert!(verify_added(src, &new, &[plain])
            .expect_err("not on a function")
            .contains("only 0 found"));
        // lands inside a token: the file no longer parses
        let a = attr("a", false);
        let new = apply(
            src,
            &[Insert {
                offset: src.find("let").expect("let") + 1,
                starts_line: false,
                text: a.clone(),
            }],
        );
        assert!(verify_added(src, &new, &[a])
            .expect_err("broken")
            .contains("does not parse"));
    }

    #[test]
    fn revert_removes_exactly_what_attach_inserted() {
        let hand_written = "#[cfg_attr(\n    feature = \"deja\",\n    deja::auto(host = app::Host, site = \"Pin::from_str\", makes)\n)]\nfn kept() {}\n";
        let src = format!("{hand_written}/// doc\n#[inline]\npub fn a() {{}}\nimpl X {{\n    fn b(&self) {{}}\n}}\nimpl Y {{ fn c() {{}} }}\n#[deja::instrument]\nfn other() {{}}\n");
        let inserts = [
            insert(&src, "pub fn a", true, attr("a", false)),
            insert(&src, "fn b", true, attr("<X as T<\\\"q\\\">>::b", true)),
            insert(&src, "fn c", false, attr("Y::c", true)),
        ];
        let attached = apply(&src, &inserts);
        assert_eq!(attached.matches("deja::auto(").count(), 4);
        let template = Template::new(TEMPLATE).expect("template");
        let (changes, found) = template.removals(&attached);
        assert_eq!(found, 3);
        assert_eq!(
            rewrite(&attached, &changes),
            src,
            "the hand-written, multi-line attribute stays"
        );
        // two whole lines go, one line is edited in place
        assert_eq!(changes.values().filter(|v| v.is_empty()).count(), 2);
        let diff = unified_diff("crates/x/src/lib.rs", &attached, &changes);
        assert_eq!(
            diff.lines()
                .filter(|l| l.starts_with('-') && !l.starts_with("---"))
                .count(),
            3
        );
        assert_eq!(
            diff.lines()
                .filter(|l| l.starts_with('+') && !l.starts_with("+++"))
                .count(),
            1
        );
        // nothing left to remove
        assert_eq!(template.removals(&src).1, 0);
    }

    #[test]
    fn a_template_that_cannot_be_recognised_is_refused() {
        assert!(Template::new(TEMPLATE).is_some());
        assert!(
            Template::new("#[cfg_attr(feature = \"deja\", deja::auto)]").is_none(),
            "no `deja::auto(` in it"
        );
        assert!(Template::new("#[inline]").is_none());
        assert!(Template::new("{site}").is_none());
    }
}
