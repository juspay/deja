//! The rule on small sources. The config here uses invented names (`Sealed`, `.open()`), which
//! also shows that the code knows none of a host's names.

use super::*;

const CONFIG: &str = r#"
[workspace]
unit_marker = "/units/"

[budget]
max_dark_share_percent = 50.0

[secret_types]
wrappers = ["Sealed"]
named = ["app::Pin"]
ignore_arguments_of = ["PhantomData"]

[rule1]
open_methods = ["open", "open_opt"]
open_methods_when_signature_carries_secret = ["glance"]
move_methods = ["clone", "to_string", "to_owned", "into", "as_str", "map"]
move_functions = ["Some", "Ok", "new", "from"]
shape_methods = ["len", "is_empty", "trim", "to_lowercase"]
inspect_methods = ["len", "is_empty", "trim", "to_lowercase", "contains", "starts_with"]
bytes_methods = ["as_bytes"]
parse_calls = ["decode_into"]

[rule2]
traits = ["FromStr", "TryFrom"]
functions = ["new", "checked"]

[rule3]
wrap_types = ["Sealed"]
wrap_functions = ["wrap"]
wrap_methods = ["seal"]
parse_methods = ["decode_into", "decode_labelled"]
parse_modules = ["wire"]
parse_functions = ["read"]
parse_target = "carrying"

[call_graph]
stop_list = ["len", "clone"]
"#;

fn config() -> Config {
    Config::from_toml(CONFIG).expect("test config")
}

fn run_with(config: &Config, files: &[(&str, &str)]) -> Analysis {
    let sources = Sources {
        files: files
            .iter()
            .map(|(p, t)| SourceFile {
                path: p.to_string(),
                text: t.to_string(),
            })
            .collect(),
        manifests: vec![],
    };
    analyze(&sources, config)
}

fn run(files: &[(&str, &str)]) -> Analysis {
    run_with(&config(), files)
}

fn func<'a>(a: &'a Analysis, name: &str) -> &'a Function {
    a.functions
        .iter()
        .find(|f| f.name == name)
        .unwrap_or_else(|| panic!("no function `{name}`"))
}

fn rules(f: &Function) -> Vec<u8> {
    f.verdict.hits.iter().map(|h| h.rule.number()).collect()
}

const MODEL: &str = r#"
use masking::Sealed;
pub struct Pin(String);
pub struct Account { pub pin: Sealed<String>, pub name: String }
pub struct Reply { pub token: Sealed<String> }
pub struct Plain { pub n: u32 }
"#;

// ---------------------------------------------------------------------------------------------
// rule 1
// ---------------------------------------------------------------------------------------------

#[test]
fn rule1_opening_and_handing_the_value_on_is_a_use() {
    let a = run(&[("app/src/lib.rs", "fn check(s: &Sealed<String>) -> bool {\n    let ok = true;\n    verify(s.open()) && ok\n}\n")]);
    let f = func(&a, "check");
    assert!(f.verdict.boundary);
    assert_eq!(rules(f), vec![1]);
    assert_eq!(f.verdict.hits[0].line, 3);
    assert!(
        f.verdict.hits[0].reason.contains("hands it to `verify()`"),
        "{}",
        f.verdict.hits[0].reason
    );
    assert_eq!((f.line, f.end_line, f.lines), (1, 4, 4));
}

#[test]
fn rule1_other_uses_count() {
    let a = run(&[(
        "app/src/lib.rs",
        r#"
fn bound(s: &Sealed<String>) { let p = s.open(); drop(p); }
fn text(s: &Sealed<String>) -> String { format!("Bearer {}", s.open()) }
fn compared(s: &Sealed<String>) -> bool { s.open() == "x" }
fn branched(s: &Sealed<Option<u8>>) -> u8 { match s.open() { Some(v) => *v, None => 0 } }
fn bytes(s: &Sealed<String>) -> usize { digest(s.open().as_bytes()) }
fn inspected(s: &Sealed<String>) -> bool { s.open().contains("x") }
fn method(s: &Sealed<String>) -> u64 { s.open().checksum() }
fn method_arg(s: &Sealed<String>, h: &mut Hasher) { h.feed(s.open()); }
fn through_ref(s: &Sealed<String>) -> bool { verify(&*s.open()) }
fn optional(s: &Option<Sealed<String>>) -> bool { verify(s.open_opt()) }
"#,
    )]);
    for name in [
        "bound",
        "text",
        "compared",
        "branched",
        "bytes",
        "inspected",
        "method",
        "method_arg",
        "through_ref",
        "optional",
    ] {
        let f = func(&a, name);
        assert_eq!(rules(f), vec![1], "{name}: {:?}", f.verdict);
    }
    assert!(func(&a, "text").verdict.hits[0]
        .reason
        .contains("`format!`"));
    assert!(func(&a, "bytes").verdict.hits[0].reason.contains("bytes"));
}

#[test]
fn rule1_shape_only_questions_are_not_a_use() {
    let a = run(&[(
        "app/src/lib.rs",
        r#"
fn empty(s: &Sealed<String>) -> bool { s.open().is_empty() }
fn length(s: &Sealed<String>) -> usize { s.open().len() }
fn trimmed(s: &Sealed<String>) -> bool { s.open().trim().is_empty() }
fn lower(s: &Sealed<String>) -> String { s.open().to_lowercase() }
"#,
    )]);
    for name in ["empty", "length", "trimmed", "lower"] {
        let f = func(&a, name);
        assert!(!f.verdict.boundary, "{name}");
        assert!(!f.verdict.copy_out, "{name}");
        assert!(
            f.verdict.notes.iter().any(|n| n.contains("shape")),
            "{name}: {:?}",
            f.verdict.notes
        );
    }
}

#[test]
fn rule1_only_moving_the_value_on_is_not_a_use() {
    let a = run(&[(
        "app/src/lib.rs",
        r#"
fn copy(s: &Sealed<String>) -> String { s.open().clone() }
fn returned(s: &Sealed<String>) -> &String { s.open() }
fn in_field(s: &Sealed<String>) -> Other { Other { pin: s.open().to_string() } }
fn in_variant(s: &Sealed<String>) -> Option<String> { Some(s.open().clone()) }
fn in_constructor(s: &Sealed<String>) -> Token { Token::Bearer(s.open().to_owned()) }
fn rewrap(s: &Sealed<String>) -> Sealed<String> { Sealed::wrap(s.open().clone()) }
"#,
    )]);
    for name in [
        "copy",
        "returned",
        "in_field",
        "in_variant",
        "in_constructor",
    ] {
        let f = func(&a, name);
        assert!(!f.verdict.boundary, "{name}: {:?}", f.verdict.hits);
        assert!(f.verdict.copy_out, "{name} is in the wider copy-out set");
    }
    let f = func(&a, "rewrap");
    assert!(
        !f.verdict.boundary,
        "a re-wrap is neither a use nor a creation: {:?}",
        f.verdict.hits
    );
    assert!(f.verdict.rewrap_only && !f.verdict.copy_out);
    // the wider set is reported, not marked
    assert_eq!(a.selected.boundaries, 0);
    assert_eq!(a.with_copy_out.boundaries, 5);
}

#[test]
fn rule1_a_shared_method_name_opens_only_where_the_signature_carries_a_secret() {
    let a = run(&[
        ("app/src/model.rs", MODEL),
        (
            "app/src/lib.rs",
            r#"
use crate::model::Account;
fn direct(s: &Sealed<String>) -> bool { verify(s.glance()) }
fn through_a_field(a: &Account) -> bool { verify(a.pin.glance()) }
fn returns_one(raw: &Raw) -> Account { build(raw.inner.glance()) }
fn iterator<I: Iterator<Item = u8>>(it: &mut std::iter::Peekable<I>) -> bool { verify(it.glance()) }
impl Account { fn on_self(&self) -> bool { verify(self.pin.glance()) } }
"#,
        ),
    ]);
    for name in ["direct", "through_a_field", "returns_one", "on_self"] {
        assert!(func(&a, name).verdict.signature_carries_secret, "{name}");
        assert_eq!(rules(func(&a, name)), vec![1], "{name}");
    }
    let f = func(&a, "iterator");
    assert!(!f.verdict.signature_carries_secret && !f.verdict.boundary);
    assert!(
        f.verdict.notes[0].contains("not taken to open a secret"),
        "{:?}",
        f.verdict.notes
    );
}

// ---------------------------------------------------------------------------------------------
// rule 2
// ---------------------------------------------------------------------------------------------

#[test]
fn rule2_validating_constructors_of_secret_types() {
    let a = run(&[(
        "app/src/lib.rs",
        r#"
pub struct Pin(String);
pub struct UserPin(Pin);
pub type MaybePin = Option<Pin>;
pub struct NotSecret(String);
impl std::str::FromStr for Pin {
    type Err = ();
    fn from_str(s: &str) -> Result<Self, ()> {
        if s.len() != 4 { return Err(()); }
        Ok(Self(s.to_string()))
    }
}
impl Pin {
    pub fn new(s: String) -> Self { Self(s) }
    pub fn checked(s: String) -> Option<Self> { let ok = luhn(&s); ok.then(|| Self(s)) }
    pub fn digits(&self) -> usize { 4 }
}
impl TryFrom<String> for UserPin {
    type Error = ();
    fn try_from(s: String) -> Result<Self, ()> { let p: Pin = s.parse().map_err(|_| ())?; Ok(Self(p)) }
}
impl std::str::FromStr for NotSecret {
    type Err = ();
    fn from_str(s: &str) -> Result<Self, ()> { if s.is_empty() { return Err(()); } Ok(Self(s.to_string())) }
}
"#,
    )]);
    assert_eq!(
        a.types.secret_types,
        vec!["app::MaybePin", "app::Pin", "app::UserPin"]
    );
    let from_str: Vec<&Function> = a
        .functions
        .iter()
        .filter(|f| f.name == "from_str")
        .collect();
    assert_eq!(rules(from_str[0]), vec![2], "FromStr for Pin");
    assert!(from_str[0].verdict.hits[0]
        .reason
        .contains("<Pin as FromStr>::from_str"));
    assert!(
        !from_str[1].verdict.boundary,
        "FromStr for a type that is no secret"
    );
    assert_eq!(rules(func(&a, "checked")), vec![2]);
    assert_eq!(
        rules(func(&a, "try_from")),
        vec![2],
        "a one-field tuple struct over a secret type is a secret type"
    );
    let plain = func(&a, "new");
    assert!(
        !plain.verdict.boundary,
        "a constructor that only stores its argument validates nothing"
    );
    assert!(plain.verdict.notes[0].contains("not a validating constructor"));
    assert!(!func(&a, "digits").verdict.boundary);
    assert_eq!(a.by_rule.get(&2), Some(&3));
}

// ---------------------------------------------------------------------------------------------
// rule 3
// ---------------------------------------------------------------------------------------------

#[test]
fn rule3_wrapping_plain_data_creates_a_secret() {
    let a = run(&[(
        "app/src/lib.rs",
        r#"
fn wrap(s: String) -> Sealed<String> {
    Sealed::wrap(s)
}
fn mask(s: String) -> Sealed<String> { s.seal() }
fn other_constructor(s: String) -> Sealed<String> { Sealed::default_for(s) }
fn rewrap(s: &Sealed<String>) -> Sealed<String> { s.open().clone().seal() }
"#,
    )]);
    assert_eq!(rules(func(&a, "wrap")), vec![3]);
    assert_eq!(func(&a, "wrap").verdict.hits[0].line, 3);
    assert_eq!(rules(func(&a, "mask")), vec![3]);
    assert!(!func(&a, "other_constructor").verdict.boundary);
    assert!(
        !func(&a, "rewrap").verdict.boundary,
        "wrapping a value that was just opened creates nothing"
    );
}

#[test]
fn rule3_parse_targets_under_each_way_of_matching() {
    let a = run(&[
        ("app/src/model.rs", MODEL),
        ("app/src/other.rs", "pub struct Reply { pub code: u32 }\n"),
        (
            "app/src/a.rs",
            r#"
use crate::model::{Account, Pin, Reply};
fn secret_type(s: &str) { let _ = s.decode_into::<Pin>(); }
fn imported(s: &str) { let _ = s.decode_into::<Vec<Account>>(); }
fn imported_label(s: &str) { let _r: Reply = s.decode_labelled("Reply"); }
fn by_function(s: &str) { let _ = wire::read::<Account>(s); }
fn plain(s: &str) { let _ = wire::read::<crate::model::Plain>(s); }
fn wrapper(s: &str) { let _ = wire::read::<Sealed<String>>(s); }
"#,
        ),
        ("app/src/b.rs", "use crate::other::Reply;\nfn namesake(s: &str) { let _ = s.decode_into::<Reply>(); }\n"),
        (
            "app/src/c.rs",
            r#"
fn nearby(s: &str) { let _ = s.decode_labelled("Account"); }
fn disagree(s: &str) { let _ = s.decode_labelled("Reply"); }
fn free_text(s: &str) { let _ = s.decode_labelled("the Account reply"); }
fn unnamed(s: &str) { let _: Account = s.decode_into(); }
"#,
        ),
    ]);
    // (secret-type, carrying-imports, carrying, carrying-loose)
    let modes = |name: &str| {
        let v = &func(&a, name).verdict;
        (
            v.by_secret_type,
            v.by_carrying_imports,
            v.by_carrying,
            v.by_carrying_loose,
        )
    };
    assert_eq!(modes("secret_type"), (true, true, true, true));
    assert_eq!(modes("imported"), (false, true, true, true));
    assert_eq!(modes("imported_label"), (false, true, true, true));
    assert_eq!(modes("by_function"), (false, true, true, true));
    assert_eq!(modes("plain"), (false, false, false, false));
    assert_eq!(
        modes("wrapper"),
        (false, true, true, false),
        "an outside wrapper named as the target"
    );
    assert_eq!(
        modes("namesake"),
        (false, false, false, true),
        "resolves to the definition without a secret"
    );
    assert_eq!(
        modes("nearby"),
        (false, false, true, true),
        "not imported, but the only definition nearby carries one"
    );
    assert_eq!(
        modes("disagree"),
        (false, false, false, true),
        "two definitions nearby that disagree"
    );
    assert_eq!(
        modes("free_text"),
        (false, false, false, true),
        "a label is not a type"
    );
    assert_eq!(
        modes("unnamed"),
        (false, false, false, false),
        "the call names no type"
    );

    // the configured way decides the verdict and the reason
    assert!(func(&a, "nearby").verdict.boundary);
    assert!(func(&a, "nearby").verdict.hits[0]
        .reason
        .contains("every nearby definition"));
    assert!(!func(&a, "namesake").verdict.boundary);
    assert!(
        func(&a, "namesake").verdict.notes[0].contains("carrying-loose"),
        "{:?}",
        func(&a, "namesake").verdict.notes
    );
    assert_eq!(a.parse_target, ParseTarget::Carrying);
    assert_eq!(
        (
            a.secret_type.boundaries,
            a.carrying_imports.boundaries,
            a.carrying.boundaries,
            a.carrying_loose.boundaries
        ),
        (1, 5, 6, 8)
    );
    assert_eq!(a.selected.boundaries, 6);

    // names that count only by name are listed with the cause
    let names: Vec<(&str, usize)> = a
        .ambiguous
        .iter()
        .map(|x| (x.name.as_str(), x.sites))
        .collect();
    assert_eq!(names, vec![("Reply", 2), ("Account", 1)]);
    assert_eq!(a.ambiguous[0].definitions, 2);
    assert_eq!(a.ambiguous[0].carrying, 1);
    assert_eq!(a.types.names_defined_more_than_once, 1);
    assert_eq!(a.types.names_that_disagree, 1);

    let mut strict = config();
    strict.rule3.parse_target = ParseTarget::SecretType;
    let b = run_with(&strict, &[("app/src/model.rs", MODEL), ("app/src/a.rs", "use crate::model::{Account, Pin};\nfn one(s: &str) { let _ = s.decode_into::<Pin>(); }\nfn two(s: &str) { let _ = s.decode_into::<Account>(); }\n")]);
    assert!(func(&b, "one").verdict.boundary && !func(&b, "two").verdict.boundary);
}

#[test]
fn carrying_a_secret_follows_fields_aliases_reexports_and_globs() {
    let a = run(&[
        ("app/src/lib.rs", "pub mod model;\npub mod api;\npub use model::Inner as Renamed;\n"),
        ("app/src/model.rs", "pub struct Inner { pub key: masking::Sealed<String> }\npub type Shared = std::sync::Arc<Inner>;\npub enum Either { A(Shared), B }\npub struct Marker<T>(std::marker::PhantomData<T>);\npub struct OnlyMarker { m: Marker<Inner>, p: std::marker::PhantomData<Inner> }\n"),
        (
            "app/src/api.rs",
            r#"
use crate::model::*;
use crate::Renamed;
fn glob(e: &Either) -> bool { verify(e.glance()) }
fn reexport(r: &Renamed) -> bool { verify(r.glance()) }
fn generic<T: AsRef<Inner>>(t: T) -> bool { verify(t.glance()) }
fn marker_only(p: std::marker::PhantomData<Inner>) -> bool { verify(p.glance()) }
fn unrelated(n: u32) -> bool { verify(n.glance()) }
"#,
        ),
    ]);
    assert!(func(&a, "glob").verdict.signature_carries_secret);
    assert!(func(&a, "reexport").verdict.signature_carries_secret);
    assert!(
        func(&a, "generic").verdict.signature_carries_secret,
        "a bound's type arguments count"
    );
    assert!(
        !func(&a, "marker_only").verdict.signature_carries_secret,
        "a marker holds no value"
    );
    assert!(!func(&a, "unrelated").verdict.signature_carries_secret);
    // Inner, Shared, Either, Marker<Inner>'s user OnlyMarker (through Marker's own argument)
    assert_eq!(a.types.definitions, 5);
}

// ---------------------------------------------------------------------------------------------
// what is analysed
// ---------------------------------------------------------------------------------------------

#[test]
fn test_code_and_skipped_files_are_not_analysed() {
    let body = "fn hidden(s: &Sealed<String>) -> bool { verify(s.open()) }\n";
    let a = run(&[
        (
            "app/src/lib.rs",
            r#"
fn seen(s: &Sealed<String>) -> bool { verify(s.open()) }
#[cfg(test)]
mod checks { fn in_cfg_test(s: &Sealed<String>) -> bool { verify(s.open()) } }
mod tests { fn in_tests_mod(s: &Sealed<String>) -> bool { verify(s.open()) } }
#[test]
fn a_test() { let s = Sealed::wrap(String::new()); verify(s.open()); }
#[cfg(any(test, feature = "x"))]
impl X { fn in_test_impl(s: &Sealed<String>) -> bool { verify(s.open()) } }
"#,
        ),
        ("app/tests/it.rs", body),
        ("app/src/tests.rs", body),
        ("app/src/thing_test.rs", body),
        ("app/build.rs", body),
    ]);
    let names: Vec<&str> = a.functions.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(names, vec!["seen"]);
    assert_eq!((a.files_read, a.files_analysed), (5, 1));
}

#[test]
fn nested_functions_closures_and_macro_arguments() {
    let a = run(&[(
        "app/src/lib.rs",
        r#"
fn outer(s: &Sealed<String>) -> bool {
    fn inner(s: &Sealed<String>) -> bool { verify(s.open()) }
    inner(s)
}
fn closure(v: &[Sealed<String>]) -> bool { v.iter().any(|s| verify(s.open())) }
fn in_macro(s: &Sealed<String>) { log!("{}", digest(s.open())); }
"#,
    )]);
    assert!(
        !func(&a, "outer").verdict.boundary,
        "a nested function is judged on its own"
    );
    assert!(func(&a, "inner").verdict.boundary);
    assert!(func(&a, "closure").verdict.boundary);
    assert!(func(&a, "in_macro").verdict.boundary);
}

#[test]
fn a_file_that_does_not_parse_is_reported() {
    let a = run(&[
        ("app/src/lib.rs", "fn ok() {}\n"),
        ("app/src/bad.rs", "fn ok() {}\nfn (broken {\n"),
    ]);
    assert_eq!(a.parse_failures.len(), 1);
    assert_eq!(a.parse_failures[0].0, "app/src/bad.rs");
    assert!(
        a.parse_failures[0].1.starts_with("line 2"),
        "{}",
        a.parse_failures[0].1
    );
    assert_eq!(a.functions.len(), 1);
}

// ---------------------------------------------------------------------------------------------
// marking
// ---------------------------------------------------------------------------------------------

#[test]
fn byte_offset_is_where_the_attribute_goes() {
    let src = "// h\u{e9}llo \u{2713}\nimpl X {\n    /// d\u{f4}c\n    #[inline]\n    pub fn a(&self, s: &Sealed<String>) -> bool { verify(s.open()) }\n}\nimpl Y { fn \u{e9}(&self) {} pub(crate) async fn b(s: &Sealed<String>) -> bool { verify(s.open()) } }\n";
    let a = run(&[("app/src/lib.rs", src)]);
    let f = func(&a, "a");
    assert_eq!(f.byte_offset, src.find("pub fn a").expect("a"));
    assert!(f.starts_line);
    assert_eq!(f.line, 5);
    let f = func(&a, "b");
    assert_eq!(f.byte_offset, src.find("pub(crate) async fn b").expect("b"));
    assert!(!f.starts_line);
    assert!(f.is_async);

    let bom = "\u{feff}fn first(s: &Sealed<String>) -> bool { verify(s.open()) }\ntrait T {\n    fn dflt(&self, s: &Sealed<String>) -> bool { verify(s.open()) }\n}\n";
    let a = run(&[("app/src/lib.rs", bom)]);
    assert_eq!(func(&a, "first").byte_offset, 3);
    assert!(func(&a, "first").starts_line);
    assert_eq!(
        func(&a, "dflt").byte_offset,
        bom.find("fn dflt").expect("dflt")
    );
    assert_eq!(func(&a, "dflt").qualified_name, "app::T::dflt");
}

#[test]
fn qualified_names_and_lookup_by_place() {
    let a = run(&[(
        "app/src/core/pay.rs",
        "pub struct P;\nimpl P {\n    fn run(&self, s: &Sealed<String>) -> bool {\n        verify(s.open())\n    }\n}\nimpl From<Q> for P { fn from(q: Q) -> Self { P } }\nmod inner { fn free() {} }\n",
    )]);
    assert_eq!(func(&a, "run").qualified_name, "app::core::pay::P::run");
    assert_eq!(
        func(&a, "from").qualified_name,
        "app::core::pay::<P as From>::from"
    );
    assert_eq!(
        func(&a, "free").qualified_name,
        "app::core::pay::inner::free"
    );
    assert_eq!(
        a.function_at("app/src/core/pay.rs", 4)
            .map(|f| f.name.as_str()),
        Some("run")
    );
    assert_eq!(
        a.function_at("crates/app/src/core/pay.rs", 3)
            .map(|f| f.name.as_str()),
        Some("run")
    );
    assert!(a.function_at("app/src/core/pay.rs", 1).is_none());
}

#[test]
fn what_is_not_marked_is_listed_with_the_reason() {
    let body = "fn in_it(s: &Sealed<u8>) -> bool { verify(s.open()) }\n";
    let mut cfg = config();
    cfg.attach.exclude_files = vec!["crates/app/src/recorder.rs".into()];
    let a = run_with(
        &cfg,
        &[
            (
                "app/src/lib.rs",
                r#"
#[cfg(test)]
mod checks;
fn plain(s: &Sealed<u8>) -> bool { verify(s.open()) }
const fn fixed(s: &Sealed<u8>) -> bool { verify(s.open()) }
unsafe fn raw(s: &Sealed<u8>) -> bool { verify(s.open()) }
extern "C" fn abi(s: &Sealed<u8>) -> bool { verify(s.open()) }
fn opaque(s: &Sealed<u8>) -> Result<impl Iterator<Item = u8>, ()> { walk(s.open()) }
#[cfg_attr(feature = "deja", deja::auto(host = app::Host, site = "already", makes))]
fn already(s: &Sealed<u8>) -> bool { verify(s.open()) }
#[deja::instrument]
fn instrumented(s: &Sealed<u8>) -> bool { verify(s.open()) }
#[tracing::instrument]
fn traced(s: &Sealed<u8>) -> bool { verify(s.open()) }
trait Store {
    fn put(&self, s: Sealed<String>);
    fn count(&self) -> usize;
}
macro_rules! make {
    ($name:ident) => { fn $name(s: &Sealed<String>) -> bool { verify(s.open()) } };
}
macro_rules! harmless { () => { fn nothing() {} }; }
"#,
            ),
            ("app/src/checks.rs", body),
            ("app/src/checks/deep.rs", body),
            ("app/benches/speed.rs", body),
            ("app/src/recorder.rs", body),
        ],
    );
    let skip = |name: &str| func(&a, name).skip;
    for name in ["plain", "traced"] {
        assert!(func(&a, name).marked, "{name}");
        assert_eq!(skip(name), None);
    }
    assert_eq!(skip("fixed"), Some(Skip::ConstFn));
    assert_eq!(skip("raw"), Some(Skip::UnsafeOrExtern));
    assert_eq!(skip("abi"), Some(Skip::UnsafeOrExtern));
    assert_eq!(skip("opaque"), Some(Skip::ReturnsImplTrait));
    assert_eq!(skip("already"), Some(Skip::AlreadyMarked));
    assert_eq!(skip("instrumented"), Some(Skip::AlreadyMarked));
    // every one of them is still a boundary of the rule; only the mark is withheld
    assert_eq!(a.selected.boundaries, 12);
    assert_eq!(a.marked.boundaries, 2);
    let count = |reason| a.skipped.get(&reason).copied().unwrap_or(0);
    assert_eq!(
        count(Skip::TestCode),
        3,
        "the files of `#[cfg(test)] mod checks;` and the benches directory"
    );
    assert_eq!(count(Skip::ExcludedFile), 1);
    assert_eq!(count(Skip::AlreadyMarked), 2);
    assert_eq!(count(Skip::UnsafeOrExtern), 2);
    assert_eq!(a.by_crate["app"].marked, 2);
    assert_eq!(
        a.trait_declarations
            .iter()
            .map(|t| t.name.as_str())
            .collect::<Vec<_>>(),
        vec!["Store::put"]
    );
    assert_eq!(
        a.macro_functions
            .iter()
            .map(|m| m.name.as_str())
            .collect::<Vec<_>>(),
        vec!["macro_rules! make"]
    );
}

#[test]
fn site_names_come_from_the_syntax_around_the_function() {
    let a = run(&[(
        "app/src/lib.rs",
        r#"
pub struct Pin(String);
fn free(s: &Sealed<u8>) -> bool { verify(s.open()) }
mod inner { fn in_module(s: &Sealed<u8>) -> bool { verify(s.open()) } }
impl Wallet { fn inherent(&self, s: &Sealed<u8>) -> bool { verify(s.open()) } }
impl<T> Wallet<T> where T: Clone { fn generic(&self, s: &Sealed<u8>) -> bool { verify(s.open()) } }
impl TryFrom<&Request> for Wallet { fn try_from(r: &Request) -> Result<Self, ()> { build(r.key.open()) } }
impl<'a, F, T> TryFrom < ( &'a   Request<F>, T ) > for crate :: model :: Wallet<T> {
    fn try_from(r: (&'a Request<F>, T)) -> Result<Self, ()> { build(r.0.key.open()) }
}
impl Shape<"quo\"te"> for Wallet { fn odd(&self, s: &Sealed<u8>) -> bool { verify(s.open()) } }
trait Named { fn dflt(&self, s: &Sealed<u8>) -> bool { verify(s.open()) } }
impl Wallet { fn outer(&self) { fn nested(s: &Sealed<u8>) -> bool { verify(s.open()) } } }
impl Pin { fn checked(s: String) -> Option<Self> { let ok = luhn(&s); ok.then(|| Self(s)) } }
fn wraps(s: String) -> Sealed<String> { Sealed::wrap(s) }
fn both(s: &Sealed<String>, salt: String) -> Sealed<String> { audit(s.open()); Sealed::wrap(salt) }
"#,
    )]);
    let sites: Vec<&str> = a.functions.iter().map(|f| f.site.as_str()).collect();
    assert_eq!(
        sites,
        vec![
            "free",
            "in_module",
            "Wallet::inherent",
            "Wallet<T>::generic",
            "<Wallet as TryFrom<&Request>>::try_from",
            "<crate::model::Wallet<T> as TryFrom<(&'a Request<F>, T)>>::try_from",
            "<Wallet as Shape<\"quo\\\"te\">>::odd",
            "Named::dflt",
            "Wallet::outer",
            "Wallet::outer::nested",
            "Pin::checked",
            "wraps",
            "both",
        ]
    );
    assert_eq!(a.shared_sites, 0);

    // `makes`: rule 2 or rule 3 picked it
    let makes = |name: &str| func(&a, name).makes;
    assert!(!makes("free") && !makes("inherent"), "rule 1 only");
    assert!(makes("checked"), "rule 2");
    assert!(makes("wraps"), "rule 3");
    assert!(makes("both"), "rules 1 and 3");

    let mut cfg = config();
    cfg.attach.host = Some("app::Host".into());
    assert_eq!(
        cfg.attach.render("free", false),
        "#[cfg_attr(feature = \"deja\", deja::auto(host = app::Host, site = \"free\"))]"
    );
    assert_eq!(
        cfg.attach.render("wraps", true),
        "#[cfg_attr(feature = \"deja\", deja::auto(host = app::Host, site = \"wraps\", makes))]"
    );
    // a quote or a backslash in the name is escaped: the attribute stays one valid string literal
    let odd = cfg.attach.render(&func(&a, "odd").site, false);
    assert!(
        odd.contains(r#"site = "<Wallet as Shape<\"quo\\\"te\">>::odd""#),
        "{odd}"
    );
    assert!(syn::parse_str::<syn::ItemFn>(&format!("{odd} fn f() {{}}")).is_ok());
}

#[test]
fn manifests_of_marked_crates_say_what_they_lack() {
    let mut cfg = config();
    cfg.build.feature = Some("deja".into());
    cfg.build.dependencies = vec!["deja".into(), "host-env".into()];
    let body = "fn check(s: &Sealed<u8>) -> bool { verify(s.open()) }\n";
    let files = [
        ("ready/src/lib.rs", body),
        ("bare/src/lib.rs", body),
        ("host_env/src/lib.rs", body),
        ("idle/src/lib.rs", "fn nothing() {}\n"),
    ];
    let manifest = |krate: &str, text: &str| Manifest {
        path: format!("crates/{krate}/Cargo.toml"),
        text: text.to_string(),
    };
    let sources = Sources {
        files: files.iter().map(|(p, t)| SourceFile { path: p.to_string(), text: t.to_string() }).collect(),
        manifests: vec![
            manifest("ready", "[features]\ndeja = [\"dep:deja\"]\n[dependencies]\ndeja = { version = \"1\", optional = true }\n[target.'cfg(unix)'.dependencies]\nhost_env = \"1\"\n"),
            manifest("bare", "[features]\nv1 = []\n[dependencies]\nserde = \"1\"\n[dev-dependencies]\ndeja = \"1\"\n"),
            manifest("host_env", "[features]\ndeja = []\n[dependencies]\ndeja = \"1\"\n"),
            manifest("idle", "[package]\nname = \"idle\"\n"),
        ],
    };
    let a = analyze(&sources, &cfg);
    let row = |krate: &str| {
        a.manifests.iter().find(|m| m.krate == krate).map(|m| {
            (
                m.marked,
                m.has_feature,
                m.dependencies
                    .iter()
                    .map(|d| (d.present, d.optional, d.is_self))
                    .collect::<Vec<_>>(),
            )
        })
    };
    assert_eq!(
        row("ready"),
        Some((1, true, vec![(true, true, false), (true, false, false)])),
        "a target-specific table counts"
    );
    assert_eq!(
        row("bare"),
        Some((1, false, vec![(false, false, false), (false, false, false)])),
        "a dev-dependency does not"
    );
    assert_eq!(
        row("host_env"),
        Some((1, true, vec![(true, false, false), (false, false, true)])),
        "the crate is the dependency itself"
    );
    assert_eq!(
        row("idle"),
        None,
        "a crate without marked functions is not listed"
    );
    assert_eq!(
        a.manifests
            .iter()
            .find(|m| m.krate == "bare")
            .map(|m| m.path.as_str()),
        Some("crates/bare/Cargo.toml")
    );
}

// ---------------------------------------------------------------------------------------------
// dark share
// ---------------------------------------------------------------------------------------------

#[test]
fn dark_is_the_boundary_and_what_is_reached_only_through_it() {
    let a = run(&[(
        "app/src/lib.rs",
        r#"
pub fn entry(s: &Sealed<String>) { boundary(s); shared(); }
fn boundary(s: &Sealed<String>) -> bool {
    only_below();
    shared();
    verify(s.open())
}
fn only_below() { deeper(); }
fn deeper() {}
fn shared() {}
fn verify(_: &String) -> bool { true }
"#,
    )]);
    let dark: Vec<&str> = a
        .selected
        .dark
        .floor
        .iter()
        .map(|i| a.functions[*i].name.as_str())
        .collect();
    assert_eq!(dark, vec!["boundary", "only_below", "deeper", "verify"]);
    assert_eq!(a.selected.dark.floor, a.selected.dark.ceiling);
    assert_eq!(a.selected.boundaries, 1);
    assert_eq!(a.selected.dark.lines(), (8, 8));
    assert_eq!(a.total_lines, 10);
    assert_eq!(a.by_crate["app"].dark_lines_floor, 8);
}

#[test]
fn ambiguous_calls_widen_the_range() {
    // `x.step()` could be either type's method, and neither is near the caller: a possible edge,
    // not a sure one
    let a = run(&[
        ("app/src/lib.rs", "pub fn entry(s: &Sealed<String>, x: &dyn Step) { boundary(s, x); }\nfn boundary(s: &Sealed<String>, x: &dyn Step) -> bool { x.step(); s.open() == \"x\" }\n"),
        ("app/src/x/one.rs", "impl Step for One { fn step(&self) {} }\n"),
        ("app/src/y/two.rs", "impl Step for Two { fn step(&self) {} }\n"),
    ]);
    assert_eq!(a.selected.boundaries, 1);
    // floor: nobody surely calls `step`, so both are entry points and stay lit
    assert_eq!(a.selected.dark.floor.len(), 1);
    // ceiling: both are reached only through the boundary
    assert_eq!(a.selected.dark.ceiling.len(), 3);
    assert_eq!(a.selected.dark.functions(), (1, 3));
}

#[test]
fn stop_list_keeps_library_method_names_from_linking_to_workspace_functions() {
    let files = [("app/src/lib.rs", "struct Bag;\nimpl Bag { fn len(&self) -> usize { 0 } fn weigh(&self) -> usize { self.len() } }\nfn user(v: &Vec<u8>) -> usize { v.len() }\nfn odd(v: &Thing) -> usize { v.weigh() }\n")];
    let a = run(&files);
    let id = |name: &str| {
        a.functions
            .iter()
            .position(|f| f.name == name)
            .expect("function") as u32
    };
    let callees = |name: &str| a.callees[id(name) as usize].0.clone();
    assert!(
        callees("user").is_empty(),
        "`.len()` on some value is not a call to Bag::len"
    );
    assert_eq!(
        callees("weigh"),
        vec![id("len")],
        "but `self.len()` inside Bag is"
    );
    assert_eq!(
        callees("odd"),
        vec![id("weigh")],
        "an uncommon name with one candidate links"
    );

    let mut open = config();
    open.call_graph.stop_list.clear();
    let b = run_with(&open, &files);
    assert_eq!(b.callees[id("user") as usize].0, vec![id("len")]);
}

#[test]
fn same_named_targets_are_chosen_by_unit() {
    let a = run(&[
        (
            "app/src/units/alpha.rs",
            "fn caller(x: &X) { x.convert(); }\n",
        ),
        (
            "app/src/units/alpha/parts.rs",
            "impl A { fn convert(&self) {} }\n",
        ),
        (
            "app/src/units/beta/parts.rs",
            "impl B { fn convert(&self) {} }\n",
        ),
    ]);
    let caller = a
        .functions
        .iter()
        .position(|f| f.name == "caller")
        .expect("caller");
    let sure: Vec<&str> = a.callees[caller]
        .0
        .iter()
        .map(|i| a.functions[*i as usize].file.as_str())
        .collect();
    assert_eq!(sure, vec!["app/src/units/alpha/parts.rs"]);
    assert!(a.callees[caller].1.is_empty());
}

// ---------------------------------------------------------------------------------------------
// config
// ---------------------------------------------------------------------------------------------

#[test]
fn configured_names_report_their_hits() {
    let a = run(&[(
        "app/src/lib.rs",
        "pub struct Pin(String);\nfn check(s: &Sealed<String>) -> bool { verify(s.open()) }\n",
    )]);
    let hits = |section: &str, name: &str| {
        a.names
            .iter()
            .find(|n| n.section == section && n.name == name)
            .map(|n| (n.hits, n.required))
    };
    assert_eq!(hits("rule1.open_methods", "open"), Some((1, true)));
    assert_eq!(
        hits("rule1.open_methods", "open_opt"),
        Some((0, true)),
        "a rule name with no hits: check fails"
    );
    assert_eq!(hits("secret_types.wrappers", "Sealed"), Some((1, true)));
    assert_eq!(hits("secret_types.named", "app::Pin"), Some((1, true)));
    assert_eq!(hits("rule3.wrap_methods", "seal"), Some((0, true)));
    assert_eq!(
        hits("rule1.shape_methods", "len"),
        Some((0, false)),
        "list entries are not checked"
    );

    let mut allowing = config();
    allowing.check.allow_no_hits = vec!["open_opt".into(), "rule3.wrap_methods:seal".into()];
    let b = run_with(&allowing, &[("app/src/lib.rs", "fn f() {}\n")]);
    assert!(b
        .names
        .iter()
        .filter(|n| n.allowed)
        .map(|n| n.name.as_str())
        .eq(["open_opt", "seal"]));
}

#[test]
fn the_config_holds_every_name_and_rejects_unknown_keys() {
    assert!(Config::from_toml("[rule1]\nopen_metods = [\"x\"]\n").is_err());
    assert!(Config::from_toml("[rule3]\nparse_target = \"exactly\"\n").is_err());
    // an empty config knows no names: nothing is a boundary
    let empty = Config::from_toml("").expect("empty config");
    assert_eq!(
        empty.attach.attribute,
        "#[cfg_attr(feature = \"deja\", deja::auto(host = {host}, site = \"{site}\"{makes}))]"
    );
    let a = run_with(&empty, &[("app/src/lib.rs", "fn check(s: &Sealed<String>) -> bool { verify(s.open()) }\nfn wrap(s: String) -> Sealed<String> { Sealed::wrap(s) }\n")]);
    assert_eq!(a.functions.len(), 2);
    assert_eq!(a.selected.boundaries, 0);
}
