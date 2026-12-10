//! The rule's configuration (`deja.toml`).
//!
//! Every type, method and function name the rule looks for comes from here. The code of this
//! crate names none of the host's items; the defaults below are generic Rust only.

use std::collections::HashSet;

use serde::Deserialize;

/// Error returned when a config cannot be read.
#[derive(Debug)]
pub struct ConfigError(pub String);

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "deja.toml: {}", self.0)
    }
}

impl std::error::Error for ConfigError {}

/// The whole of `deja.toml`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub workspace: Workspace,
    #[serde(default)]
    pub attach: Attach,
    #[serde(default)]
    pub build: Build,
    #[serde(default)]
    pub budget: Budget,
    #[serde(default)]
    pub check: Check,
    #[serde(default)]
    pub secret_types: SecretTypes,
    #[serde(default)]
    pub rule1: Rule1,
    #[serde(default)]
    pub rule2: Rule2,
    #[serde(default)]
    pub rule3: Rule3,
    #[serde(default)]
    pub call_graph: CallGraph,
}

impl Config {
    /// Parse a config from TOML text.
    pub fn from_toml(text: &str) -> Result<Self, ConfigError> {
        toml::from_str(text).map_err(|e| ConfigError(e.to_string()))
    }
}

/// Which sources are read and what counts as test code.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Workspace {
    /// Directory, relative to the config, whose children are the crates.
    #[serde(default = "d_crates_dir")]
    pub crates_dir: String,
    /// A file below a directory with one of these names is not analysed.
    #[serde(default = "d_skip_dirs")]
    pub skip_dirs: Vec<String>,
    /// Files with one of these names are not analysed.
    #[serde(default = "d_skip_files")]
    pub skip_files: Vec<String>,
    /// Files whose name ends in one of these are not analysed.
    #[serde(default = "d_skip_suffixes")]
    pub skip_file_suffixes: Vec<String>,
    /// Attributes that make a function, impl or module test code. `cfg(test)` always does.
    #[serde(default = "d_test_attrs")]
    pub test_attributes: Vec<String>,
    /// Inline modules with one of these names are test code.
    #[serde(default = "d_test_mods")]
    pub test_modules: Vec<String>,
    /// A function in a file below a directory with one of these names is test code: it is never
    /// marked. (Unlike `skip_dirs`, the file is still analysed and counted.)
    #[serde(default = "d_test_dirs")]
    pub test_dirs: Vec<String>,
    /// A path fragment after which the next path component names a unit of code (for example
    /// one integration). Used to choose between same-named call targets.
    #[serde(default)]
    pub unit_marker: Option<String>,
    /// A path prefix after which the next component names a unit. A type name that cannot be
    /// resolved through imports is looked up among the definitions outside every unit and the
    /// ones in the same unit.
    #[serde(default)]
    pub type_unit_prefix: Option<String>,
}

impl Default for Workspace {
    fn default() -> Self {
        Self {
            crates_dir: d_crates_dir(),
            skip_dirs: d_skip_dirs(),
            skip_files: d_skip_files(),
            skip_file_suffixes: d_skip_suffixes(),
            test_attributes: d_test_attrs(),
            test_modules: d_test_mods(),
            test_dirs: d_test_dirs(),
            unit_marker: None,
            type_unit_prefix: None,
        }
    }
}

fn d_crates_dir() -> String {
    "crates".into()
}
fn d_skip_dirs() -> Vec<String> {
    vec!["tests".into(), "target".into()]
}
fn d_skip_files() -> Vec<String> {
    vec!["tests.rs".into(), "build.rs".into()]
}
fn d_skip_suffixes() -> Vec<String> {
    vec!["_test.rs".into()]
}
fn d_test_attrs() -> Vec<String> {
    vec![
        "test".into(),
        "rstest".into(),
        "test_case".into(),
        "bench".into(),
    ]
}
fn d_test_dirs() -> Vec<String> {
    vec!["tests".into(), "benches".into()]
}
fn d_test_mods() -> Vec<String> {
    vec!["tests".into()]
}

/// What `cargo deja attach` writes.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Attach {
    /// The attribute line put before each marked function. Placeholders: `{site}` (the call
    /// site's name, escaped for a string literal), `{makes}` (`, makes` when rule 2 or rule 3
    /// picked the function, else nothing) and `{host}` (the `host` below).
    #[serde(default = "d_attribute")]
    pub attribute: String,
    /// Path of the host's `deja::auto::Host`, for the `{host}` placeholder.
    #[serde(default)]
    pub host: Option<String>,
    /// Files, relative to the workspace root, whose functions are never marked (the recorder's
    /// own code).
    #[serde(default)]
    pub exclude_files: Vec<String>,
}

impl Default for Attach {
    fn default() -> Self {
        Self {
            attribute: d_attribute(),
            host: None,
            exclude_files: Vec::new(),
        }
    }
}

fn d_attribute() -> String {
    "#[cfg_attr(feature = \"deja\", deja::auto(host = {host}, site = \"{site}\"{makes}))]".into()
}

impl Attach {
    /// The attribute line for one function.
    pub fn render(&self, site: &str, makes: bool) -> String {
        let mut escaped = String::with_capacity(site.len());
        for c in site.chars() {
            if c == '"' || c == '\\' {
                escaped.push('\\');
            }
            escaped.push(c);
        }
        self.attribute
            .trim()
            .replace("{host}", self.host.as_deref().unwrap_or("{host}"))
            .replace("{makes}", if makes { ", makes" } else { "" })
            .replace("{site}", &escaped)
    }
}

/// What the marked crates need in their manifests. Only reported.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Build {
    /// The cargo feature the attribute is gated on.
    #[serde(default)]
    pub feature: Option<String>,
    /// Dependencies a crate with a marked function needs.
    #[serde(default)]
    pub dependencies: Vec<String>,
}

/// Limits `cargo deja check` enforces.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Budget {
    /// Largest share of function lines, in percent, that may go dark (upper end of the range).
    #[serde(default)]
    pub max_dark_share_percent: Option<f64>,
}

/// What `cargo deja check` tolerates.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Check {
    /// Configured names that may have no hits (kept for when the code starts using them). Either
    /// the bare name or `section:name`.
    #[serde(default)]
    pub allow_no_hits: Vec<String>,
}

/// The seeds of "a type that carries a secret". Everything else is derived: an alias or a
/// one-field tuple struct over a secret type is itself a secret type, and any type with a field
/// of a secret-carrying type carries a secret.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SecretTypes {
    /// Wrapper types defined outside the workspace, matched by their last path segment.
    #[serde(default)]
    pub wrappers: Vec<String>,
    /// Types defined in the workspace that are secrets by themselves, as `crate::Name`.
    #[serde(default)]
    pub named: Vec<String>,
    /// Generic types whose arguments are not looked into (markers that hold no value).
    #[serde(default)]
    pub ignore_arguments_of: Vec<String>,
}

/// Rule 1: the function opens a secret and does more than move the value on.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rule1 {
    /// Zero-argument methods that always open a secret.
    #[serde(default)]
    pub open_methods: Vec<String>,
    /// Zero-argument methods that open a secret, but share their name with unrelated methods:
    /// they count only in a function whose signature names a secret-carrying type.
    #[serde(default)]
    pub open_methods_when_signature_carries_secret: Vec<String>,
    /// Methods called on, or handed, an opened value that only move it on (copy, convert,
    /// re-wrap, unwrap).
    #[serde(default)]
    pub move_methods: Vec<String>,
    /// Functions and constructors that only move their argument on. Any call whose last path
    /// segment starts with an upper-case letter is treated the same way.
    #[serde(default)]
    pub move_functions: Vec<String>,
    /// Methods that ask only about the shape of the value (length, emptiness, trimming, case).
    #[serde(default)]
    pub shape_methods: Vec<String>,
    /// Methods that inspect the value. Only used to word the reason.
    #[serde(default)]
    pub inspect_methods: Vec<String>,
    /// Methods that turn the value into bytes. Only used to word the reason.
    #[serde(default)]
    pub bytes_methods: Vec<String>,
    /// Methods and functions that parse the value. Only used to word the reason.
    #[serde(default)]
    pub parse_calls: Vec<String>,
}

/// Rule 2: the function is a validating constructor of a secret type.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rule2 {
    /// Trait impls on a secret type whose methods build it.
    #[serde(default)]
    pub traits: Vec<String>,
    /// Function names on a secret type that build it.
    #[serde(default)]
    pub functions: Vec<String>,
    /// A constructor counts as validating when it has more statements than this ...
    #[serde(default = "d_one")]
    pub plain_max_statements: usize,
    /// ... or more calls than this.
    #[serde(default = "d_two")]
    pub plain_max_calls: usize,
}

impl Default for Rule2 {
    fn default() -> Self {
        Self {
            traits: Vec::new(),
            functions: Vec::new(),
            plain_max_statements: 1,
            plain_max_calls: 2,
        }
    }
}

fn d_one() -> usize {
    1
}
fn d_two() -> usize {
    2
}

/// How a parse call's target type is matched against the types that carry a secret.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ParseTarget {
    /// The target names a secret type itself (a named seed, or an alias or one-field tuple
    /// struct over one), matched by its last path segment.
    #[default]
    SecretType,
    /// The target resolves through the file's imports to definitions that all carry a secret.
    CarryingImports,
    /// The same; and where the imports do not lead to a definition, every definition of that
    /// name nearby (same crate, not in another unit) carries a secret.
    Carrying,
    /// Any type of that name, anywhere in the workspace, carries a secret.
    CarryingLoose,
}

impl ParseTarget {
    pub fn label(self) -> &'static str {
        match self {
            Self::SecretType => "secret-type",
            Self::CarryingImports => "carrying-imports",
            Self::Carrying => "carrying",
            Self::CarryingLoose => "carrying-loose",
        }
    }
}

/// Rule 3: the function creates a secret from plain data.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rule3 {
    /// Types whose constructors wrap plain data (`Type::function(..)`).
    #[serde(default)]
    pub wrap_types: Vec<String>,
    /// The constructor names on those types.
    #[serde(default)]
    pub wrap_functions: Vec<String>,
    /// Methods that wrap their receiver.
    #[serde(default)]
    pub wrap_methods: Vec<String>,
    /// Methods that parse their receiver into a type (named by turbofish or a string argument).
    #[serde(default)]
    pub parse_methods: Vec<String>,
    /// Modules whose functions parse into a type (`module::function::<T>(..)`).
    #[serde(default)]
    pub parse_modules: Vec<String>,
    /// The parse function names in those modules.
    #[serde(default)]
    pub parse_functions: Vec<String>,
    /// How a parse target is matched.
    #[serde(default)]
    pub parse_target: ParseTarget,
}

/// Call-graph settings for the dark share.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CallGraph {
    /// Method names so common in libraries that a call to one is never taken to be a call to a
    /// same-named workspace function (unless it is called on `self`).
    #[serde(default)]
    pub stop_list: Vec<String>,
}

/// The config as lookup sets.
pub(crate) struct Names {
    pub test_attrs: HashSet<String>,
    pub test_mods: HashSet<String>,
    pub wrappers: HashSet<String>,
    pub ignore_args_of: HashSet<String>,
    pub open_always: HashSet<String>,
    pub open_gated: HashSet<String>,
    pub move_methods: HashSet<String>,
    pub move_functions: HashSet<String>,
    pub shape_methods: HashSet<String>,
    pub inspect_methods: HashSet<String>,
    pub bytes_methods: HashSet<String>,
    pub parse_calls: HashSet<String>,
    pub r2_traits: HashSet<String>,
    pub r2_functions: HashSet<String>,
    pub wrap_types: HashSet<String>,
    pub wrap_functions: HashSet<String>,
    pub wrap_methods: HashSet<String>,
    pub parse_methods: HashSet<String>,
    pub parse_modules: HashSet<String>,
    pub parse_functions: HashSet<String>,
    pub stop_list: HashSet<String>,
}

fn set(v: &[String]) -> HashSet<String> {
    v.iter().cloned().collect()
}

impl Names {
    pub fn new(c: &Config) -> Self {
        Self {
            test_attrs: set(&c.workspace.test_attributes),
            test_mods: set(&c.workspace.test_modules),
            wrappers: set(&c.secret_types.wrappers),
            ignore_args_of: set(&c.secret_types.ignore_arguments_of),
            open_always: set(&c.rule1.open_methods),
            open_gated: set(&c.rule1.open_methods_when_signature_carries_secret),
            move_methods: set(&c.rule1.move_methods),
            move_functions: set(&c.rule1.move_functions),
            shape_methods: set(&c.rule1.shape_methods),
            inspect_methods: set(&c.rule1.inspect_methods),
            bytes_methods: set(&c.rule1.bytes_methods),
            parse_calls: set(&c.rule1.parse_calls),
            r2_traits: set(&c.rule2.traits),
            r2_functions: set(&c.rule2.functions),
            wrap_types: set(&c.rule3.wrap_types),
            wrap_functions: set(&c.rule3.wrap_functions),
            wrap_methods: set(&c.rule3.wrap_methods),
            parse_methods: set(&c.rule3.parse_methods),
            parse_modules: set(&c.rule3.parse_modules),
            parse_functions: set(&c.rule3.parse_functions),
            stop_list: set(&c.call_graph.stop_list),
        }
    }

    pub fn is_open(&self, method: &str) -> bool {
        self.open_always.contains(method) || self.open_gated.contains(method)
    }
}
