//! The replace-boundary rule.
//!
//! A function is a replace boundary when it *uses* a secret:
//!
//! 1. it opens a secret and does more than move the value on (asking only about its shape does
//!    not count);
//! 2. it is a validating constructor of a secret type;
//! 3. it creates a secret from plain data: it wraps a plain value, or parses into a type that
//!    carries a secret.
//!
//! The unit is always the whole function. [`analyze`] is a pure function of the source files and
//! a [`Config`]; every name the rule looks for comes from the config.

mod config;
mod extract;
mod graph;
mod resolve;

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    fs, io,
    path::Path,
};

use syn::visit::Visit;

use config::Names;
pub use config::{
    Attach, Budget, Build, CallGraph, Check, Config, ConfigError, ParseTarget, Rule1, Rule2, Rule3,
    SecretTypes, Workspace,
};
pub use extract::{CreateKind, CreateSite, How, OpenSite};
use extract::{DefKind, FnFact, FnScan, TypeFacts, TypeScan};
pub use graph::Dark;
use graph::{Graph, Node};
use resolve::{DefIn, FileIn, Resolver, Status};

// ---------------------------------------------------------------------------------------------
// input
// ---------------------------------------------------------------------------------------------

/// One Rust source file. `path` is relative to the crates directory, with `/` separators; its
/// first component is the crate.
#[derive(Clone, Debug)]
pub struct SourceFile {
    pub path: String,
    pub text: String,
}

/// Everything [`analyze`] reads.
#[derive(Clone, Debug, Default)]
pub struct Sources {
    pub files: Vec<SourceFile>,
    /// every `Cargo.toml`: the workspace's and each crate's. They tell which path roots are
    /// outside the workspace, and what a crate with marked functions still lacks.
    pub manifests: Vec<Manifest>,
}

/// One `Cargo.toml`. `path` is relative to the workspace root, with `/` separators.
#[derive(Clone, Debug)]
pub struct Manifest {
    pub path: String,
    pub text: String,
}

/// Read the sources of the workspace rooted at `root` (the directory holding `deja.toml`).
pub fn load_sources(root: &Path, config: &Config) -> io::Result<Sources> {
    let crates = root.join(&config.workspace.crates_dir);
    let mut out = Sources::default();
    let mut stack = vec![crates.clone()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            let path = entry.path();
            let kind = entry.file_type()?;
            if kind.is_dir() {
                stack.push(path);
            } else if kind.is_file() && path.extension().is_some_and(|x| x == "rs") {
                let rel = path.strip_prefix(&crates).unwrap_or(&path);
                let rel: Vec<String> = rel
                    .components()
                    .map(|c| c.as_os_str().to_string_lossy().into_owned())
                    .collect();
                // a file that is not UTF-8 is kept, empty, so that it shows up as a parse failure
                let text = fs::read(&path)
                    .map(|b| String::from_utf8(b).unwrap_or_else(|_| "\u{0}".into()))?;
                out.files.push(SourceFile {
                    path: rel.join("/"),
                    text,
                });
            }
        }
    }
    out.files
        .sort_by(|a, b| a.path.split('/').cmp(b.path.split('/')));
    if let Ok(text) = fs::read_to_string(root.join("Cargo.toml")) {
        out.manifests.push(Manifest {
            path: "Cargo.toml".into(),
            text,
        });
    }
    if let Ok(entries) = fs::read_dir(&crates) {
        let mut dirs: Vec<_> = entries.filter_map(Result::ok).map(|e| e.path()).collect();
        dirs.sort();
        for d in dirs {
            if let Ok(text) = fs::read_to_string(d.join("Cargo.toml")) {
                let name = d
                    .file_name()
                    .map(|n| n.to_string_lossy().into_owned())
                    .unwrap_or_default();
                out.manifests.push(Manifest {
                    path: format!(
                        "{}/{name}/Cargo.toml",
                        config.workspace.crates_dir.trim_end_matches('/')
                    ),
                    text,
                });
            }
        }
    }
    Ok(out)
}

// ---------------------------------------------------------------------------------------------
// output
// ---------------------------------------------------------------------------------------------

/// Which rule picked a function.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum Rule {
    /// opens a secret and does more than move it on
    Uses = 1,
    /// validating constructor of a secret type
    Builds = 2,
    /// creates a secret from plain data
    Creates = 3,
}

impl Rule {
    pub fn number(self) -> u8 {
        self as u8
    }

    pub fn title(self) -> &'static str {
        match self {
            Self::Uses => "opens a secret and uses it",
            Self::Builds => "validating constructor of a secret type",
            Self::Creates => "creates a secret from plain data",
        }
    }
}

/// One reason a function is a boundary.
#[derive(Clone, Debug)]
pub struct Hit {
    pub rule: Rule,
    pub line: usize,
    pub reason: String,
}

/// Why a boundary is not marked. A function with several reasons is counted under the first.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum Skip {
    /// in a file listed in `[attach] exclude_files`
    ExcludedFile,
    /// in test code that the analysis still reads: a test directory, or the file of a
    /// `#[cfg(test)] mod name;`
    TestCode,
    /// already carries an attribute of deja's own, directly or inside `cfg_attr`
    AlreadyMarked,
    ConstFn,
    UnsafeOrExtern,
    ReturnsImplTrait,
}

impl Skip {
    pub const ALL: [Self; 6] = [
        Self::ExcludedFile,
        Self::TestCode,
        Self::AlreadyMarked,
        Self::ConstFn,
        Self::UnsafeOrExtern,
        Self::ReturnsImplTrait,
    ];

    pub fn key(self) -> &'static str {
        match self {
            Self::ExcludedFile => "excluded_file",
            Self::TestCode => "test_code",
            Self::AlreadyMarked => "already_carries_a_deja_attribute",
            Self::ConstFn => "const_fn",
            Self::UnsafeOrExtern => "unsafe_or_extern",
            Self::ReturnsImplTrait => "returns_impl_trait",
        }
    }

    pub fn title(self) -> &'static str {
        match self {
            Self::ExcludedFile => {
                "in a file listed in [attach] exclude_files (the recorder's own code)"
            }
            Self::TestCode => {
                "in test code (a test directory, or the file of a `#[cfg(test)] mod`)"
            }
            Self::AlreadyMarked => "already carries a `deja::` attribute",
            Self::ConstFn => "`const fn`: the attribute cannot wrap it",
            Self::UnsafeOrExtern => "`unsafe` or `extern` function",
            Self::ReturnsImplTrait => {
                "returns a type containing `impl Trait`: the attribute cannot wrap it"
            }
        }
    }
}

/// The rule's answer for one function.
#[derive(Clone, Debug, Default)]
pub struct Verdict {
    /// a replace boundary under the configured rule
    pub boundary: bool,
    /// every reason, in rule order; empty when `boundary` is false
    pub hits: Vec<Hit>,
    /// what else the rule saw and did not count, with the reason
    pub notes: Vec<String>,
    /// opens a secret only to copy it out as a plain value (the wider set)
    pub copy_out: bool,
    /// opens a secret only to wrap it again
    pub rewrap_only: bool,
    /// its signature names a type that carries a secret
    pub signature_carries_secret: bool,
    /// a boundary when a parse target only has to name a secret type itself
    pub by_secret_type: bool,
    /// a boundary when a parse target must resolve, through the imports, to types that carry a
    /// secret
    pub by_carrying_imports: bool,
    /// the same, and where the imports lead nowhere, every nearby definition of that name must
    /// carry a secret
    pub by_carrying: bool,
    /// a boundary when any same-named type carrying a secret is enough for a parse target
    pub by_carrying_loose: bool,
    /// a boundary under rules 1 and 2 alone
    pub by_rules_1_2: bool,
}

/// One function with a body, outside test code.
#[derive(Clone, Debug)]
pub struct Function {
    pub krate: String,
    /// path relative to the crates directory
    pub file: String,
    /// line of the signature
    pub line: usize,
    pub end_line: usize,
    /// lines from the signature to the closing brace
    pub lines: usize,
    pub name: String,
    pub qualified_name: String,
    /// byte offset of the first token after the function's attributes: where an attribute goes
    pub byte_offset: usize,
    /// text between the start of that line and the offset is only whitespace
    pub starts_line: bool,
    pub is_const: bool,
    pub is_async: bool,
    /// an attribute of deja's own is already on the function, directly or inside `cfg_attr`
    pub has_deja_attribute: bool,
    /// the call site's name, from the syntax around the function: `name`, `Type::name`,
    /// `<Type as Trait>::name` (generics as written, whitespace normalised)
    pub site: String,
    /// rule 2 or rule 3 picked it: it makes a protected value out of plain input
    pub makes: bool,
    /// why it would not be marked even as a boundary
    pub skip: Option<Skip>,
    /// a boundary that gets the attribute
    pub marked: bool,
    /// the function, or an impl or module around it, is under a `#[cfg(..)]`
    pub cfg_gated: bool,
    pub opens: Vec<OpenSite>,
    pub creates: Vec<CreateSite>,
    pub verdict: Verdict,
}

/// Boundaries and what goes dark behind them.
#[derive(Clone, Debug, Default)]
pub struct Scenario {
    pub boundaries: usize,
    pub boundary_lines: usize,
    pub dark: Dark,
}

/// A function the parser cannot see as an item, or that has no body to wrap.
#[derive(Clone, Debug)]
pub struct Unseen {
    pub file: String,
    pub line: usize,
    pub name: String,
    pub detail: String,
}

/// A parse target whose name does not settle whether it carries a secret.
#[derive(Clone, Debug)]
pub struct AmbiguousTarget {
    pub name: String,
    /// parse sites naming it that count only under loose matching
    pub sites: usize,
    /// definitions of that name in the workspace, and how many of them carry a secret
    pub definitions: usize,
    pub carrying: usize,
    pub why: String,
}

/// A configured name and how often the sources hit it.
#[derive(Clone, Debug)]
pub struct NameHits {
    pub section: &'static str,
    pub name: String,
    pub hits: usize,
    /// `check` fails when a required name has no hits
    pub required: bool,
    /// listed in `[check] allow_no_hits`
    pub allowed: bool,
}

/// Facts about the types of the workspace.
#[derive(Clone, Debug, Default)]
pub struct TypeStats {
    pub definitions: usize,
    /// secret types: the named seeds plus aliases and one-field tuple structs over a secret type
    pub secret_types: Vec<String>,
    /// definitions that carry a secret
    pub carrying: usize,
    /// names with more than one definition
    pub names_defined_more_than_once: usize,
    /// of those, names whose definitions disagree on carrying a secret
    pub names_that_disagree: usize,
}

/// The result of [`analyze`].
#[derive(Clone, Debug, Default)]
pub struct Analysis {
    pub files_read: usize,
    pub files_analysed: usize,
    /// (file, error) for every file that does not parse
    pub parse_failures: Vec<(String, String)>,
    pub functions: Vec<Function>,
    pub total_lines: usize,
    pub parse_target: ParseTarget,
    /// rules 1 and 2
    pub rules_1_2: Scenario,
    /// rules 1 to 3, a parse target must name a secret type itself
    pub secret_type: Scenario,
    /// rules 1 to 3, a parse target must resolve through the imports to types that carry a secret
    pub carrying_imports: Scenario,
    /// rules 1 to 3, the same or, where the imports lead nowhere, every nearby definition of the
    /// name carries a secret
    pub carrying: Scenario,
    /// rules 1 to 3, any same-named carrying type is enough
    pub carrying_loose: Scenario,
    /// the configured rule
    pub selected: Scenario,
    /// the configured rule, plus copying a secret out as a plain value
    pub with_copy_out: Scenario,
    /// functions of the configured set by rule; a function counts under every rule that hits
    pub by_rule: BTreeMap<u8, usize>,
    /// crate -> (functions, function lines, boundaries, dark lines floor, dark lines ceiling)
    pub by_crate: BTreeMap<String, CrateRow>,
    pub types: TypeStats,
    pub trait_declarations: Vec<Unseen>,
    pub macro_functions: Vec<Unseen>,
    pub ambiguous: Vec<AmbiguousTarget>,
    pub names: Vec<NameHits>,
    /// how call sites were resolved
    pub call_sites: Vec<(&'static str, usize)>,
    /// per function: the functions it surely calls, and the ones it may call (indexes into
    /// `functions`)
    pub callees: Vec<(Vec<u32>, Vec<u32>)>,
    /// the boundaries that get the attribute (the configured rule minus `skipped`)
    pub marked: Scenario,
    /// boundaries not marked, by reason
    pub skipped: BTreeMap<Skip, usize>,
    /// one entry per crate that holds a marked function: what its manifest has and lacks
    pub manifests: Vec<CrateManifest>,
    /// marked functions that share their site name with another marked function of the same
    /// file
    pub shared_sites: usize,
    /// of those, the ones in a group with two or more members outside any `#[cfg(..)]`: they
    /// compile together, so the site name does not tell them apart
    pub site_clashes: Vec<Unseen>,
}

/// The manifest of a crate that holds marked functions.
#[derive(Clone, Debug)]
pub struct CrateManifest {
    pub krate: String,
    /// path of its `Cargo.toml`, relative to the workspace root
    pub path: String,
    /// the manifest was found and parsed
    pub found: bool,
    pub marked: usize,
    /// it declares the `[build] feature`
    pub has_feature: bool,
    /// per `[build] dependencies` entry: is it among the crate's dependencies
    pub dependencies: Vec<Dependency>,
}

/// One needed dependency of a crate.
#[derive(Clone, Debug)]
pub struct Dependency {
    pub name: String,
    /// listed in a `dependencies` table (plain or target-specific)
    pub present: bool,
    pub optional: bool,
    /// the crate is this dependency
    pub is_self: bool,
}

/// Per-crate figures of the configured rule.
#[derive(Clone, Debug, Default)]
pub struct CrateRow {
    pub functions: usize,
    pub lines: usize,
    pub boundaries: usize,
    pub marked: usize,
    pub by_rule: BTreeMap<u8, usize>,
    pub dark_lines_floor: usize,
    pub dark_lines_ceiling: usize,
}

impl Analysis {
    /// The function whose signature or body covers `line` of `file`; the innermost one.
    pub fn function_at(&self, file: &str, line: usize) -> Option<&Function> {
        self.functions
            .iter()
            .filter(|f| paths_match(&f.file, file) && f.line <= line && line <= f.end_line)
            .min_by_key(|f| f.end_line - f.line)
    }

    /// Boundaries of the configured rule.
    pub fn boundaries(&self) -> impl Iterator<Item = &Function> {
        self.functions.iter().filter(|f| f.verdict.boundary)
    }
}

fn paths_match(have: &str, asked: &str) -> bool {
    let asked = asked.trim_start_matches("./");
    have == asked || asked.ends_with(&format!("/{have}")) || have.ends_with(&format!("/{asked}"))
}

// ---------------------------------------------------------------------------------------------
// classification of what is done with an opened value
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Class {
    Moved,
    Shape,
    Bound,
    Text,
    Handed,
    Bytes,
    Inspected,
    Parsed,
    Method,
}

fn classify(n: &Names, o: &OpenSite) -> Class {
    let last = o.what.rsplit("::").next().unwrap_or("");
    match o.how {
        How::Receiver => {
            if n.move_methods.contains(&o.what) {
                Class::Moved
            } else if n.shape_methods.contains(&o.what) {
                Class::Shape
            } else if n.bytes_methods.contains(&o.what) {
                Class::Bytes
            } else if n.inspect_methods.contains(&o.what) {
                Class::Inspected
            } else if n.parse_calls.contains(&o.what) {
                Class::Parsed
            } else {
                Class::Method
            }
        }
        How::Moved => {
            if o.what == "let" {
                Class::Bound
            } else {
                Class::Moved
            }
        }
        How::Macro => Class::Text,
        How::Compared | How::Branched | How::Operator | How::PartRead => Class::Inspected,
        How::FnArg => {
            if n.parse_calls.contains(last) {
                Class::Parsed
            } else if last.chars().next().is_some_and(char::is_uppercase)
                || n.move_functions.contains(last)
            {
                Class::Moved
            } else {
                Class::Handed
            }
        }
        How::MethodArg => {
            if n.move_methods.contains(&o.what) {
                Class::Moved
            } else {
                Class::Handed
            }
        }
    }
}

fn describe(o: &OpenSite, c: Class) -> String {
    let what = &o.what;
    let did = match (c, o.how) {
        (Class::Bound, _) => "binds the plain value to a variable".to_string(),
        (Class::Text, _) => format!("puts it into `{what}!`"),
        (Class::Handed, How::MethodArg) => format!("hands it to `.{what}()` as a plain value"),
        (Class::Handed, _) => format!("hands it to `{what}()` as a plain value"),
        (Class::Bytes, _) => format!("turns it into bytes with `.{what}()`"),
        (Class::Parsed, How::FnArg) => format!("parses it with `{what}()`"),
        (Class::Parsed, _) => format!("parses it with `.{what}()`"),
        (Class::Inspected, How::Receiver) => format!("inspects it with `.{what}()`"),
        (Class::Inspected, How::Compared) => "compares it".to_string(),
        (Class::Inspected, How::Operator) => "computes with it".to_string(),
        (Class::Inspected, How::Branched) => format!("branches on it (`{what}`)"),
        (Class::Inspected, How::PartRead) => "reads a part of it".to_string(),
        (Class::Method, _) => format!("calls `.{what}()` on it"),
        (Class::Shape, _) => format!("asks only about its shape (`.{what}()`)"),
        (Class::Moved, How::Receiver | How::MethodArg) => format!("only moves it on (`.{what}()`)"),
        (Class::Moved, How::FnArg) => format!("only moves it on (`{what}(..)`)"),
        (Class::Moved, _) => match what.as_str() {
            "struct field" => "only moves it on (into a struct field)".to_string(),
            "if" | "match" => format!("only moves it on (the value of an `{what}` arm)"),
            _ => "only moves it on (returned or passed on as it is)".to_string(),
        },
        (Class::Inspected, _) => "inspects it".to_string(),
    };
    format!("opens a secret with `.{}()` and {did}", o.method)
}

/// Identifiers in a type as written.
fn identifiers(text: &str) -> impl Iterator<Item = &str> {
    text.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .filter(|w| {
            w.chars()
                .next()
                .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        })
}

// ---------------------------------------------------------------------------------------------
// the analysis
// ---------------------------------------------------------------------------------------------

struct Parsed<'a> {
    text: &'a str,
    krate: String,
    skipped: bool,
    types: TypeFacts,
    fns: Vec<FnFact>,
    line_starts: Vec<usize>,
    bom: usize,
}

fn file_skipped(cfg: &Config, path: &str) -> bool {
    let comps: Vec<&str> = path.split('/').collect();
    let Some((name, dirs)) = comps.split_last() else {
        return false;
    };
    dirs.iter()
        .any(|d| cfg.workspace.skip_dirs.iter().any(|s| s == d))
        || cfg.workspace.skip_files.iter().any(|s| s == name)
        || cfg
            .workspace
            .skip_file_suffixes
            .iter()
            .any(|s| name.ends_with(s.as_str()))
}

fn line_starts(text: &str) -> Vec<usize> {
    let mut v = vec![0];
    v.extend(
        text.bytes()
            .enumerate()
            .filter(|(_, b)| *b == b'\n')
            .map(|(i, _)| i + 1),
    );
    v
}

/// Byte offset of (line, column), where the column counts characters, as the parser reports it.
fn byte_offset(text: &str, starts: &[usize], bom: usize, line: usize, column: usize) -> usize {
    let start = starts
        .get(line.saturating_sub(1))
        .copied()
        .unwrap_or(text.len());
    let start = if line == 1 { start + bom } else { start };
    let rest = &text[start.min(text.len())..];
    start
        + rest
            .char_indices()
            .nth(column)
            .map(|(i, _)| i)
            .unwrap_or(rest.len())
}

fn module_path(krate: &str, file: &str) -> Vec<String> {
    let mut out = vec![krate.replace('-', "_")];
    let rest = file.strip_prefix(&format!("{krate}/")).unwrap_or(file);
    let rest = rest.strip_prefix("src/").unwrap_or(rest);
    let rest = rest.strip_suffix(".rs").unwrap_or(rest);
    let mut parts: Vec<&str> = rest.split('/').collect();
    if matches!(parts.last(), Some(&"mod") | Some(&"lib") | Some(&"main")) {
        parts.pop();
    }
    out.extend(parts.into_iter().map(str::to_string));
    out
}

fn qualified_name(krate: &str, file: &str, f: &FnFact) -> String {
    let mut segs = module_path(krate, file);
    segs.extend(f.mods.iter().cloned());
    match (&f.impl_trait, f.impl_type.as_str()) {
        (Some(t), "") => segs.push(t.clone()),
        (Some(t), ty) => segs.push(format!("<{ty} as {t}>")),
        (None, "") => {}
        (None, ty) => segs.push(ty.to_string()),
    }
    segs.push(f.name.clone());
    segs.join("::")
}

/// Run the rule over the sources.
pub fn analyze(sources: &Sources, config: &Config) -> Analysis {
    // import chains recurse; give the walk room
    std::thread::scope(|s| {
        match std::thread::Builder::new()
            .stack_size(1 << 29)
            .spawn_scoped(s, || analyze_inner(sources, config))
        {
            Ok(handle) => match handle.join() {
                Ok(analysis) => analysis,
                Err(panic) => std::panic::resume_unwind(panic),
            },
            Err(_) => analyze_inner(sources, config),
        }
    })
}

fn analyze_inner(sources: &Sources, config: &Config) -> Analysis {
    let n = Names::new(config);
    let mut an = Analysis {
        files_read: sources.files.len(),
        parse_target: config.rule3.parse_target,
        ..Default::default()
    };

    // ---- read every file
    let mut order: Vec<usize> = (0..sources.files.len()).collect();
    order.sort_by(|a, b| {
        sources.files[*a]
            .path
            .split('/')
            .cmp(sources.files[*b].path.split('/'))
    });
    let mut parsed: Vec<Parsed<'_>> = Vec::with_capacity(order.len());
    let mut paths: Vec<&str> = Vec::with_capacity(order.len());
    for i in order {
        let src = &sources.files[i];
        let krate = src.path.split('/').next().unwrap_or("").to_string();
        let skipped = file_skipped(config, &src.path);
        let bom = if src.text.starts_with('\u{feff}') {
            '\u{feff}'.len_utf8()
        } else {
            0
        };
        let mut p = Parsed {
            text: &src.text,
            krate,
            skipped,
            types: TypeFacts::default(),
            fns: vec![],
            line_starts: line_starts(&src.text),
            bom,
        };
        match syn::parse_file(&src.text) {
            Ok(ast) => {
                let mut ts = TypeScan::new(&n, skipped);
                ts.visit_file(&ast);
                p.types = ts.out;
                if !skipped {
                    an.files_analysed += 1;
                    let mut fs = FnScan::new(&n, &p.types.sigs);
                    fs.visit_file(&ast);
                    p.fns = fs.out;
                }
            }
            Err(e) => {
                if !skipped {
                    an.files_analysed += 1;
                    let at = e.span().start();
                    an.parse_failures
                        .push((src.path.clone(), format!("line {}: {e}", at.line)));
                }
            }
        }
        paths.push(&src.path);
        parsed.push(p);
    }

    // ---- which types carry a secret
    struct Def<'a> {
        file: usize,
        krate: &'a str,
        name: &'a str,
        kind: DefKind,
        tuple_newtype: bool,
        idents: &'a [String],
    }
    let mut defs: Vec<Def<'_>> = vec![];
    for (fi, p) in parsed.iter().enumerate() {
        for d in p.types.defs.iter().filter(|d| !d.excluded) {
            defs.push(Def {
                file: fi,
                krate: &p.krate,
                name: &d.name,
                kind: d.kind,
                tuple_newtype: d.tuple_newtype,
                idents: &d.idents,
            });
        }
    }
    let mut external: HashSet<String> = ["std", "core", "alloc"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    for m in &sources.manifests {
        resolve::manifest_dependencies(&m.text, &mut external);
    }

    // ---- files whose functions are never marked
    let crates_dir = config.workspace.crates_dir.trim_end_matches('/');
    let excluded_files: HashSet<&str> = config
        .attach
        .exclude_files
        .iter()
        .filter_map(|f| f.strip_prefix(crates_dir).and_then(|f| f.strip_prefix('/')))
        .collect();
    let mut test_roots: Vec<String> = vec![];
    for (p, path) in parsed.iter().zip(&paths) {
        for (name, stack) in &p.types.test_mod_files {
            let (dir, base) = path.rsplit_once('/').unwrap_or(("", path));
            let stem = base.strip_suffix(".rs").unwrap_or(base);
            let mut parent: Vec<&str> = dir.split('/').filter(|c| !c.is_empty()).collect();
            if !matches!(stem, "mod" | "lib" | "main") {
                parent.push(stem);
            }
            parent.extend(stack.iter().map(String::as_str));
            parent.push(name);
            test_roots.push(parent.join("/"));
        }
    }
    let in_test_code = |path: &str| {
        let dirs = path.rsplit_once('/').map(|(d, _)| d).unwrap_or("");
        dirs.split('/')
            .any(|d| config.workspace.test_dirs.iter().any(|t| t == d))
            || test_roots.iter().any(|r| {
                path.strip_prefix(r.as_str())
                    .is_some_and(|rest| rest == ".rs" || rest.starts_with('/'))
            })
    };
    let mut renamed: HashSet<String> = HashSet::new();
    let files_in: Vec<FileIn<'_>> = parsed
        .iter()
        .zip(&paths)
        .map(|(p, path)| {
            let mut uses = vec![];
            for u in &p.types.uses {
                if !u.glob && u.path.last().is_some_and(|l| *l != u.name) {
                    renamed.insert(u.name.clone());
                }
                if u.excluded || u.name == "_" {
                    continue;
                }
                let mut path = u.path.clone();
                let supers = path.iter().take_while(|s| *s == "super").count();
                let strip = supers.min(u.depth);
                if strip > 0 {
                    path.drain(0..strip);
                    if path.first().map(String::as_str) != Some("super") {
                        path.insert(0, "self".into());
                    }
                }
                uses.push((u.name.clone(), path, u.glob));
            }
            let inline_mods = p
                .types
                .inline_mods
                .iter()
                .filter(|(_, ex)| !ex)
                .map(|(m, _)| m.clone())
                .collect();
            FileIn {
                path,
                krate: &p.krate,
                uses,
                inline_mods,
            }
        })
        .collect();
    let defs_in: Vec<DefIn<'_>> = defs
        .iter()
        .map(|d| DefIn {
            file: d.file,
            name: d.name,
        })
        .collect();
    let mut rs = Resolver::new(
        &files_in,
        &defs_in,
        external,
        renamed,
        config.workspace.type_unit_prefix.clone(),
    );

    // keys: a definition id, or an outside wrapper (numbered after the definitions)
    let wrapper_names: Vec<&String> = config.secret_types.wrappers.iter().collect();
    let wrapper_key = |name: &str| {
        wrapper_names
            .iter()
            .position(|w| *w == name)
            .map(|i| (defs.len() + i) as u32)
    };
    let mut wrapper_hits: HashMap<String, usize> = HashMap::new();
    let mut keys = |rs: &mut Resolver, file: usize, written: &[String]| -> BTreeSet<u32> {
        let mut out = BTreeSet::new();
        for p in written {
            if p.starts_with('<') {
                continue;
            }
            let last = p.rsplit("::").next().unwrap_or(p);
            if n.wrappers.contains(last) {
                *wrapper_hits.entry(last.to_string()).or_default() += 1;
            }
            let (ids, _) = rs.resolve(file, p);
            if !ids.is_empty() {
                out.extend(ids.iter().copied());
            } else if let Some(k) = wrapper_key(last) {
                out.insert(k);
            }
        }
        out
    };
    let def_keys: Vec<BTreeSet<u32>> = defs
        .iter()
        .map(|d| keys(&mut rs, d.file, d.idents))
        .collect();
    let named: HashSet<(&str, &str)> = config
        .secret_types
        .named
        .iter()
        .filter_map(|s| s.split_once("::"))
        .collect();
    let total_keys = defs.len() + wrapper_names.len();
    let mut direct = vec![false; total_keys];
    for slot in direct.iter_mut().skip(defs.len()) {
        *slot = true;
    }
    let mut named_hits: HashMap<String, usize> = HashMap::new();
    for (i, d) in defs.iter().enumerate() {
        if named.contains(&(d.krate, d.name)) {
            direct[i] = true;
            *named_hits
                .entry(format!("{}::{}", d.krate, d.name))
                .or_default() += 1;
        }
    }
    let touches = |set: &[bool], ks: &BTreeSet<u32>| ks.iter().any(|k| set[*k as usize]);
    loop {
        let mut changed = false;
        for (i, d) in defs.iter().enumerate() {
            if !direct[i]
                && (d.kind == DefKind::Alias || d.tuple_newtype)
                && touches(&direct, &def_keys[i])
            {
                direct[i] = true;
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }
    let mut marked = direct.clone();
    loop {
        let mut changed = false;
        for i in 0..defs.len() {
            if !marked[i] && touches(&marked, &def_keys[i]) {
                marked[i] = true;
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }
    let direct_names: HashSet<&str> = defs
        .iter()
        .enumerate()
        .filter(|(i, _)| direct[*i])
        .map(|(_, d)| d.name)
        .collect();
    let carrying_names: HashSet<&str> = defs
        .iter()
        .enumerate()
        .filter(|(i, _)| marked[*i])
        .map(|(_, d)| d.name)
        .collect();
    {
        let mut by_name: HashMap<&str, (usize, usize)> = HashMap::new();
        for (i, d) in defs.iter().enumerate() {
            let e = by_name.entry(d.name).or_default();
            e.0 += 1;
            e.1 += usize::from(marked[i]);
        }
        let mut secret_types: Vec<String> = defs
            .iter()
            .enumerate()
            .filter(|(i, _)| direct[*i])
            .map(|(_, d)| format!("{}::{}", d.krate, d.name))
            .collect();
        secret_types.sort();
        secret_types.dedup();
        an.types = TypeStats {
            definitions: defs.len(),
            secret_types,
            carrying: (0..defs.len()).filter(|i| marked[*i]).count(),
            names_defined_more_than_once: by_name.values().filter(|v| v.0 > 1).count(),
            names_that_disagree: by_name
                .values()
                .filter(|v| v.0 > 1 && v.1 > 0 && v.1 < v.0)
                .count(),
        };
    }
    let def_count_by_name = |name: &str| -> (usize, usize) {
        let mut out = (0, 0);
        for (i, d) in defs.iter().enumerate() {
            if d.name == name {
                out.0 += 1;
                out.1 += usize::from(marked[i]);
            }
        }
        out
    };

    // ---- every function, and the rule
    struct Loc {
        file: usize,
        idx: usize,
    }
    let mut locs: Vec<Loc> = vec![];
    for (fi, p) in parsed.iter().enumerate() {
        for idx in 0..p.fns.len() {
            locs.push(Loc { file: fi, idx });
        }
    }
    let fact = |l: &Loc| &parsed[l.file].fns[l.idx];
    let count = locs.len();
    let (mut users, mut builders) = (vec![false; count], vec![false; count]);
    let mut ambiguous: BTreeMap<String, (usize, String)> = BTreeMap::new();
    let mut hits: HashMap<(&'static str, String), usize> = HashMap::new();
    let mut hit = |section: &'static str, name: &str| {
        *hits.entry((section, name.to_string())).or_default() += 1
    };

    for (id, l) in locs.iter().enumerate() {
        let f = fact(l);
        let p = &parsed[l.file];
        let text = p.text;
        let offset = byte_offset(text, &p.line_starts, p.bom, f.insert_at.0, f.insert_at.1);
        let line_start = p
            .line_starts
            .get(f.insert_at.0.saturating_sub(1))
            .copied()
            .unwrap_or(0);
        let starts_line = text.get(line_start..offset).is_some_and(|s| {
            s.trim_start_matches('\u{feff}')
                .chars()
                .all(char::is_whitespace)
        });
        let mut v = Verdict::default();

        // rule 1
        let ins = keys(&mut rs, l.file, &f.sig.ins);
        let outs = keys(&mut rs, l.file, &f.sig.outs);
        v.signature_carries_secret = touches(&marked, &ins) || touches(&marked, &outs);
        let always = f
            .opens
            .iter()
            .filter(|o| n.open_always.contains(&o.method))
            .count();
        let gated = f.opens.len() - always;
        for o in &f.opens {
            hit(
                if n.open_always.contains(&o.method) {
                    "rule1.open_methods"
                } else {
                    "rule1.open_methods_when_signature_carries_secret"
                },
                &o.method,
            );
        }
        let open = always > 0 || (gated > 0 && v.signature_carries_secret);
        let mut rule1: Vec<Hit> = vec![];
        if open {
            let mut moved = 0;
            for o in &f.opens {
                let c = classify(&n, o);
                match (o.how, c) {
                    (How::Receiver | How::MethodArg, Class::Moved) => {
                        hit("rule1.move_methods", &o.what)
                    }
                    (How::FnArg, Class::Moved) => hit(
                        "rule1.move_functions",
                        o.what.rsplit("::").next().unwrap_or(""),
                    ),
                    (_, Class::Shape) => hit("rule1.shape_methods", &o.what),
                    (How::Receiver, Class::Inspected) => hit("rule1.inspect_methods", &o.what),
                    (_, Class::Bytes) => hit("rule1.bytes_methods", &o.what),
                    (_, Class::Parsed) => hit(
                        "rule1.parse_calls",
                        o.what.rsplit("::").next().unwrap_or(""),
                    ),
                    _ => {}
                }
                match c {
                    Class::Moved => {
                        moved += 1;
                        v.notes
                            .push(format!("line {}: {} (not a use)", o.line, describe(o, c)));
                    }
                    Class::Shape => {
                        v.notes
                            .push(format!("line {}: {} (not a use)", o.line, describe(o, c)))
                    }
                    _ => rule1.push(Hit {
                        rule: Rule::Uses,
                        line: o.line,
                        reason: describe(o, c),
                    }),
                }
            }
            let rewraps = f.creates.iter().filter(|c| c.from_open).count();
            if rule1.is_empty() && !f.opens.is_empty() {
                if moved > rewraps {
                    v.copy_out = true;
                } else if moved > 0 {
                    v.rewrap_only = true;
                }
            }
        } else if gated > 0 {
            for o in &f.opens {
                v.notes.push(format!(
                    "line {}: `.{}()` is not taken to open a secret here: the signature names no type that carries a secret",
                    o.line, o.method
                ));
            }
        }
        users[id] = !rule1.is_empty();

        // rule 2
        let mut rule2: Vec<Hit> = vec![];
        if direct_names.contains(f.impl_type.as_str()) {
            let by_trait = f.impl_trait.as_ref().filter(|t| n.r2_traits.contains(*t));
            let by_name = n.r2_functions.contains(&f.name);
            if let Some(t) = by_trait {
                hit("rule2.traits", t);
            }
            if by_name {
                hit("rule2.functions", &f.name);
            }
            if by_trait.is_some() || by_name {
                let what = match &f.impl_trait {
                    Some(t) => format!("`<{} as {t}>::{}`", f.impl_type, f.name),
                    None => format!("`{}::{}`", f.impl_type, f.name),
                };
                if f.stmts > config.rule2.plain_max_statements
                    || f.calls > config.rule2.plain_max_calls
                {
                    rule2.push(Hit {
                        rule: Rule::Builds,
                        line: f.line,
                        reason: format!(
                            "{what} is a validating constructor of the secret type `{}`",
                            f.impl_type
                        ),
                    });
                } else {
                    v.notes.push(format!(
                        "line {}: {what} builds the secret type `{}` but does no work ({} statement(s), {} call(s)): not a validating constructor",
                        f.line, f.impl_type, f.stmts, f.calls
                    ));
                }
            }
        }
        builders[id] = !rule2.is_empty();

        // rule 3
        let (mut r3_type, mut r3_imports, mut r3_carry, mut r3_loose): (
            Vec<Hit>,
            Vec<Hit>,
            Vec<Hit>,
            Vec<Hit>,
        ) = (vec![], vec![], vec![], vec![]);
        for c in &f.creates {
            match c.kind {
                CreateKind::Wrap => {
                    if let Some((ty, func)) = c.what.split_once("::") {
                        hit("rule3.wrap_types", ty);
                        hit("rule3.wrap_functions", func);
                    }
                }
                CreateKind::Mask => hit("rule3.wrap_methods", &c.what),
                CreateKind::Parse => match c.what.split_once("::") {
                    Some((module, func)) => {
                        hit("rule3.parse_modules", module);
                        hit("rule3.parse_functions", func);
                    }
                    None => hit("rule3.parse_methods", &c.what),
                },
            }
            if c.from_open {
                v.notes.push(format!(
                    "line {}: `{}` wraps a value that was just opened (a re-wrap, not a creation)",
                    c.line, c.what
                ));
                continue;
            }
            match c.kind {
                CreateKind::Wrap | CreateKind::Mask => {
                    let reason = match c.kind {
                        CreateKind::Wrap => {
                            format!("wraps plain data into a secret with `{}(..)`", c.what)
                        }
                        _ => format!("wraps plain data into a secret with `.{}()`", c.what),
                    };
                    let h = Hit {
                        rule: Rule::Creates,
                        line: c.line,
                        reason,
                    };
                    r3_type.push(h.clone());
                    r3_imports.push(h.clone());
                    r3_carry.push(h.clone());
                    r3_loose.push(h);
                }
                CreateKind::Parse => {
                    let written: BTreeSet<&str> =
                        c.ty_text.iter().flat_map(|t| identifiers(t)).collect();
                    let target = c.ty_text.join(", ");
                    let by_type = written.iter().find(|w| direct_names.contains(**w));
                    let by_loose = written.iter().find(|w| carrying_names.contains(**w));
                    // through the imports / by a nearby definition of that name
                    let (mut by_imports, mut by_nearby): (Option<String>, Option<String>) =
                        (None, None);
                    let mut why_not: Option<(String, String)> = None;
                    for path in &c.ty_paths {
                        if path.starts_with('<') {
                            continue;
                        }
                        let last = path.rsplit("::").next().unwrap_or(path);
                        let (ids, status) = rs.resolve(l.file, path);
                        let all = !ids.is_empty() && ids.iter().all(|i| marked[*i as usize]);
                        let some = ids.iter().any(|i| marked[*i as usize]);
                        if (status == Status::Resolved && all)
                            || (ids.is_empty() && n.wrappers.contains(last))
                        {
                            by_imports = Some(last.to_string());
                            break;
                        }
                        if status == Status::Fallback && all {
                            by_nearby.get_or_insert_with(|| last.to_string());
                            continue;
                        }
                        if carrying_names.contains(last) && why_not.is_none() {
                            let why = match status {
                                Status::Resolved | Status::Fallback if some => "the definitions it can mean here disagree on carrying a secret",
                                Status::Resolved => "it resolves here to a definition that carries no secret; a namesake elsewhere does",
                                Status::Fallback if ids.is_empty() => "it is not imported here and its definitions are in another unit",
                                Status::Fallback => "it is not imported here and the nearby definitions of that name carry no secret; a namesake elsewhere does",
                                Status::ModuleFoundItemNot => "its module is found but the item is not (made by a macro)",
                                Status::External => "the path leads out of the workspace",
                                _ => "it does not resolve",
                            };
                            why_not = Some((last.to_string(), why.to_string()));
                        }
                    }
                    let by_carry = by_imports.clone().or_else(|| by_nearby.clone());
                    let say = |name: &str, how: &str| Hit {
                        rule: Rule::Creates,
                        line: c.line,
                        reason: format!(
                            "parses outside data into `{target}` with `{}`: `{name}` {how}",
                            c.what
                        ),
                    };
                    if let Some(name) = by_type {
                        r3_type.push(say(name, "is a secret type"));
                    }
                    if let Some(name) = &by_imports {
                        r3_imports.push(say(
                            name,
                            "resolves through the imports to a type that carries a secret",
                        ));
                        r3_carry.push(say(
                            name,
                            "resolves through the imports to a type that carries a secret",
                        ));
                    } else if let Some(name) = &by_nearby {
                        r3_carry.push(say(name, "is not imported here, and every nearby definition of that name carries a secret"));
                    }
                    if let Some(name) = by_loose {
                        r3_loose.push(say(name, "is the name of a type that carries a secret"));
                        if by_carry.is_none() {
                            let (name, why) = why_not.unwrap_or_else(|| (name.to_string(), "the string argument is a label in free text, not a type; a word in it is the name of a carrying type".to_string()));
                            let e = ambiguous.entry(name).or_insert((0, why));
                            e.0 += 1;
                        }
                    }
                    let counted = match config.rule3.parse_target {
                        ParseTarget::SecretType => by_type.is_some(),
                        ParseTarget::CarryingImports => by_imports.is_some(),
                        ParseTarget::Carrying => by_carry.is_some(),
                        ParseTarget::CarryingLoose => by_loose.is_some(),
                    };
                    if !counted {
                        let other: Vec<&str> = [
                            (by_type.is_some(), "secret-type"),
                            (by_imports.is_some(), "carrying-imports"),
                            (by_carry.is_some(), "carrying"),
                            (by_loose.is_some(), "carrying-loose"),
                        ]
                        .iter()
                        .filter(|(yes, _)| *yes)
                        .map(|(_, label)| *label)
                        .collect();
                        let tail = if other.is_empty() {
                            String::new()
                        } else {
                            format!(
                                "; it would count with parse_target = {}",
                                other.join(" or ")
                            )
                        };
                        let shown = if target.is_empty() {
                            "a type the call does not name".to_string()
                        } else {
                            format!("`{target}`")
                        };
                        v.notes.push(format!(
                            "line {}: `{}` parses into {shown}: not counted with parse_target = {}{tail}",
                            c.line,
                            c.what,
                            config.rule3.parse_target.label()
                        ));
                    }
                }
            }
        }
        v.by_rules_1_2 = users[id] || builders[id];
        v.by_secret_type = v.by_rules_1_2 || !r3_type.is_empty();
        v.by_carrying_imports = v.by_rules_1_2 || !r3_imports.is_empty();
        v.by_carrying = v.by_rules_1_2 || !r3_carry.is_empty();
        v.by_carrying_loose = v.by_rules_1_2 || !r3_loose.is_empty();
        let rule3 = match config.rule3.parse_target {
            ParseTarget::SecretType => r3_type,
            ParseTarget::CarryingImports => r3_imports,
            ParseTarget::Carrying => r3_carry,
            ParseTarget::CarryingLoose => r3_loose,
        };
        v.hits = rule1.into_iter().chain(rule2).chain(rule3).collect();
        v.boundary = !v.hits.is_empty();
        let skip = if excluded_files.contains(paths[l.file]) {
            Some(Skip::ExcludedFile)
        } else if in_test_code(paths[l.file]) {
            Some(Skip::TestCode)
        } else if f.has_deja_attribute {
            Some(Skip::AlreadyMarked)
        } else if f.is_const {
            Some(Skip::ConstFn)
        } else if f.is_unsafe_or_extern {
            Some(Skip::UnsafeOrExtern)
        } else if f.returns_impl_trait {
            Some(Skip::ReturnsImplTrait)
        } else {
            None
        };
        let makes = v.hits.iter().any(|h| h.rule != Rule::Uses);
        let is_marked = v.boundary && skip.is_none();
        if !v.boundary && v.copy_out {
            v.notes.push("opens a secret only to copy it out as a plain value: not a use (counted in the wider copy-out set)".into());
        }
        if !v.boundary && v.rewrap_only {
            v.notes
                .push("opens a secret only to wrap it again: not a use".into());
        }
        an.functions.push(Function {
            krate: p.krate.clone(),
            file: paths[l.file].to_string(),
            line: f.line,
            end_line: f.end,
            lines: (f.end + 1).saturating_sub(f.line),
            name: f.name.clone(),
            qualified_name: qualified_name(&p.krate, paths[l.file], f),
            byte_offset: offset,
            starts_line,
            is_const: f.is_const,
            is_async: f.is_async,
            has_deja_attribute: f.has_deja_attribute,
            site: f.site.clone(),
            makes,
            skip,
            marked: is_marked,
            cfg_gated: f.cfg_gated,
            opens: f.opens.clone(),
            creates: f.creates.clone(),
            verdict: v,
        });
    }
    an.total_lines = an.functions.iter().map(|f| f.lines).sum();

    // ---- what goes dark
    let nodes: Vec<Node<'_>> = locs
        .iter()
        .zip(&an.functions)
        .map(|(l, func)| {
            let f = fact(l);
            Node {
                name: &f.name,
                krate: &parsed[l.file].krate,
                file: paths[l.file],
                impl_trait: f.impl_trait.as_deref(),
                impl_type: &f.impl_type,
                recv: f.recv,
                params: f.params,
                edges: &f.edges,
                lines: func.lines,
            }
        })
        .collect();
    for node in &nodes {
        for e in node.edges {
            if let extract::Edge::Method { name, .. } = e {
                if n.stop_list.contains(name) {
                    hit("call_graph.stop_list", name);
                }
            }
        }
    }
    let graph = Graph::build(
        &nodes,
        &n.stop_list,
        config.workspace.unit_marker.as_deref(),
    );
    an.call_sites = graph.stats.clone();
    an.callees = (0..nodes.len())
        .map(|i| {
            let (sure, maybe) = graph.callees(i);
            (sure.to_vec(), maybe.to_vec())
        })
        .collect();
    let lines_of: Vec<usize> = an.functions.iter().map(|f| f.lines).collect();
    let scenario = |set: &[bool]| Scenario {
        boundaries: set.iter().filter(|b| **b).count(),
        boundary_lines: set
            .iter()
            .zip(&lines_of)
            .filter(|(b, _)| **b)
            .map(|(_, l)| *l)
            .sum(),
        dark: graph.dark(set),
    };
    let pick = |f: fn(&Verdict) -> bool| -> Vec<bool> {
        an.functions.iter().map(|x| f(&x.verdict)).collect()
    };
    let selected_set = pick(|v| v.boundary);
    an.rules_1_2 = scenario(&pick(|v| v.by_rules_1_2));
    an.secret_type = scenario(&pick(|v| v.by_secret_type));
    an.carrying_imports = scenario(&pick(|v| v.by_carrying_imports));
    an.carrying = scenario(&pick(|v| v.by_carrying));
    an.carrying_loose = scenario(&pick(|v| v.by_carrying_loose));
    an.selected = scenario(&selected_set);
    an.with_copy_out = scenario(&pick(|v| v.boundary || v.copy_out));
    an.marked = scenario(&an.functions.iter().map(|f| f.marked).collect::<Vec<_>>());

    for f in &an.functions {
        let row = an.by_crate.entry(f.krate.clone()).or_default();
        row.functions += 1;
        row.lines += f.lines;
        row.marked += usize::from(f.marked);
        if let (true, Some(skip)) = (f.verdict.boundary, f.skip) {
            *an.skipped.entry(skip).or_default() += 1;
        }
        if f.verdict.boundary {
            row.boundaries += 1;
            let rules: BTreeSet<u8> = f.verdict.hits.iter().map(|h| h.rule.number()).collect();
            for r in rules {
                *row.by_rule.entry(r).or_default() += 1;
                *an.by_rule.entry(r).or_default() += 1;
            }
        }
    }
    for i in &an.selected.dark.floor {
        if let Some(row) = an.by_crate.get_mut(&an.functions[*i].krate) {
            row.dark_lines_floor += an.functions[*i].lines;
        }
    }
    for i in &an.selected.dark.ceiling {
        if let Some(row) = an.by_crate.get_mut(&an.functions[*i].krate) {
            row.dark_lines_ceiling += an.functions[*i].lines;
        }
    }

    // ---- site names shared inside one module
    {
        let mut by_site: HashMap<(&str, &str), (usize, usize)> = HashMap::new();
        for f in an.functions.iter().filter(|f| f.marked) {
            let e = by_site
                .entry((f.file.as_str(), f.site.as_str()))
                .or_default();
            e.0 += 1;
            e.1 += usize::from(!f.cfg_gated);
        }
        an.shared_sites = by_site.values().filter(|c| c.0 > 1).map(|c| c.0).sum();
        // twins under `cfg` never compile together; a group with two members outside any `cfg` does
        let clash: HashSet<(&str, &str)> = by_site
            .iter()
            .filter(|(_, c)| c.0 > 1 && c.1 > 1)
            .map(|(k, _)| *k)
            .collect();
        an.site_clashes = an
            .functions
            .iter()
            .filter(|f| f.marked && clash.contains(&(f.file.as_str(), f.site.as_str())))
            .map(|f| Unseen { file: f.file.clone(), line: f.line, name: f.site.clone(), detail: "shares its site name with another marked function of the file, and neither is under a `cfg`".into() })
            .collect();
    }

    // ---- what the marked crates need in their manifests
    for (krate, row) in an.by_crate.iter().filter(|(_, row)| row.marked > 0) {
        let path = format!("{crates_dir}/{krate}/Cargo.toml");
        let table = sources
            .manifests
            .iter()
            .find(|m| m.path == path)
            .and_then(|m| m.text.parse::<toml::Table>().ok());
        let has_feature = match (&table, &config.build.feature) {
            (Some(t), Some(feature)) => t
                .get("features")
                .and_then(|f| f.as_table())
                .is_some_and(|f| f.contains_key(feature)),
            _ => false,
        };
        let dependencies = config
            .build
            .dependencies
            .iter()
            .map(|name| {
                let found = table
                    .as_ref()
                    .and_then(|t| resolve::find_dependency(t, name));
                Dependency {
                    name: name.clone(),
                    present: found.is_some(),
                    optional: found.unwrap_or(false),
                    is_self: krate.replace('-', "_") == name.replace('-', "_"),
                }
            })
            .collect();
        an.manifests.push(CrateManifest {
            krate: krate.clone(),
            path,
            found: table.is_some(),
            marked: row.marked,
            has_feature,
            dependencies,
        });
    }

    // ---- what the tool cannot mark
    for (fi, (p, path)) in parsed.iter().zip(&paths).enumerate() {
        if p.skipped {
            continue;
        }
        for t in p.types.trait_decls.iter().filter(|t| !t.excluded) {
            let ins = keys(&mut rs, fi, &t.sig.ins);
            let outs = keys(&mut rs, fi, &t.sig.outs);
            if touches(&marked, &ins) || touches(&marked, &outs) {
                an.trait_declarations.push(Unseen {
                    file: path.to_string(),
                    line: t.line,
                    name: format!("{}::{}", t.trait_name, t.name),
                    detail: "trait method without a body; its signature names a type that carries a secret".into(),
                });
            }
        }
        for m in p
            .types
            .macros
            .iter()
            .filter(|m| !m.excluded && m.secret_tokens > 0)
        {
            an.macro_functions.push(Unseen {
                file: path.to_string(),
                line: m.line,
                name: if m.is_definition {
                    format!("macro_rules! {}", m.name)
                } else {
                    format!("{}!", m.name)
                },
                detail: format!(
                    "{} `fn` written inside {}, with {} token(s) that open or create a secret",
                    m.fn_tokens,
                    if m.is_definition {
                        "a macro_rules! body"
                    } else {
                        "a macro invocation"
                    },
                    m.secret_tokens
                ),
            });
        }
    }

    an.ambiguous = ambiguous
        .into_iter()
        .map(|(name, (sites, why))| {
            let (definitions, carrying) = def_count_by_name(&name);
            AmbiguousTarget {
                name,
                sites,
                definitions,
                carrying,
                why,
            }
        })
        .collect();
    an.ambiguous
        .sort_by(|a, b| b.sites.cmp(&a.sites).then(a.name.cmp(&b.name)));

    // ---- configured names and their hits
    for (name, c) in &wrapper_hits {
        *hits
            .entry(("secret_types.wrappers", name.clone()))
            .or_default() += *c;
    }
    for (name, c) in &named_hits {
        *hits
            .entry(("secret_types.named", name.clone()))
            .or_default() += *c;
    }
    let mut section = |name: &'static str, list: &[String], required: bool| {
        for item in list {
            let allowed = config
                .check
                .allow_no_hits
                .iter()
                .any(|a| a == item || *a == format!("{name}:{item}"));
            an.names.push(NameHits {
                section: name,
                name: item.clone(),
                hits: hits.get(&(name, item.clone())).copied().unwrap_or(0),
                required,
                allowed,
            });
        }
    };
    section("secret_types.wrappers", &config.secret_types.wrappers, true);
    section("secret_types.named", &config.secret_types.named, true);
    section("rule1.open_methods", &config.rule1.open_methods, true);
    section(
        "rule1.open_methods_when_signature_carries_secret",
        &config.rule1.open_methods_when_signature_carries_secret,
        true,
    );
    section("rule2.traits", &config.rule2.traits, true);
    section("rule2.functions", &config.rule2.functions, true);
    section("rule3.wrap_types", &config.rule3.wrap_types, true);
    section("rule3.wrap_functions", &config.rule3.wrap_functions, true);
    section("rule3.wrap_methods", &config.rule3.wrap_methods, true);
    section("rule3.parse_methods", &config.rule3.parse_methods, true);
    section("rule3.parse_modules", &config.rule3.parse_modules, true);
    section("rule3.parse_functions", &config.rule3.parse_functions, true);
    section("rule1.move_methods", &config.rule1.move_methods, false);
    section("rule1.move_functions", &config.rule1.move_functions, false);
    section("rule1.shape_methods", &config.rule1.shape_methods, false);
    section(
        "rule1.inspect_methods",
        &config.rule1.inspect_methods,
        false,
    );
    section("rule1.bytes_methods", &config.rule1.bytes_methods, false);
    section("rule1.parse_calls", &config.rule1.parse_calls, false);
    section("call_graph.stop_list", &config.call_graph.stop_list, false);
    an
}

#[cfg(test)]
mod tests;
