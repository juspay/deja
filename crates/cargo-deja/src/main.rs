//! `cargo deja`: report, explain, check and attach the replace boundaries picked by `deja-rule`.

mod attach;

use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    process::ExitCode,
};

use deja_rule::{Analysis, Config, Function, ParseTarget, Scenario};
use serde_json::json;

const USAGE: &str = "\
cargo deja: the replace boundaries of a workspace (functions that use a secret)

USAGE:
    cargo deja <COMMAND> [OPTIONS]

COMMANDS:
    report [--json]                    boundaries by crate and by rule, the dark share, other ways
                                       of counting, what cannot be marked, ambiguous names
    why <file>:<line>                  the verdict and its reason for the function at that place
    check                              fail on a file that does not parse, a configured name with
                                       no hits, or a dark share over the budget
    attach [--write] [--patch <file>] [--crates a,b,c] [--revert]
                                       put the attribute before every marked function; without
                                       --write only the patch is produced. --crates restricts the
                                       run to the named crates. --revert removes the attribute
                                       lines a previous attach inserted.

OPTIONS:
    --root <dir>      workspace root (default: the nearest directory upwards with a deja.toml)
    --config <file>   config file (default: <root>/deja.toml)
";

struct Args {
    command: String,
    root: Option<PathBuf>,
    config: Option<PathBuf>,
    json: bool,
    write: bool,
    revert: bool,
    crates: Option<Vec<String>>,
    patch: Option<PathBuf>,
    rest: Vec<String>,
}

fn parse_args() -> Result<Args, String> {
    let mut argv: Vec<String> = std::env::args().skip(1).collect();
    if argv.first().map(String::as_str) == Some("deja") {
        argv.remove(0); // invoked as `cargo deja`
    }
    let mut args = Args {
        command: String::new(),
        root: None,
        config: None,
        json: false,
        write: false,
        revert: false,
        crates: None,
        patch: None,
        rest: vec![],
    };
    let mut it = argv.into_iter();
    while let Some(a) = it.next() {
        let mut value = |name: &str| it.next().ok_or_else(|| format!("{name} needs a value"));
        match a.as_str() {
            "--root" => args.root = Some(PathBuf::from(value("--root")?)),
            "--config" => args.config = Some(PathBuf::from(value("--config")?)),
            "--patch" => args.patch = Some(PathBuf::from(value("--patch")?)),
            "--json" => args.json = true,
            "--write" => args.write = true,
            "--revert" => args.revert = true,
            "--crates" => {
                args.crates = Some(
                    value("--crates")?
                        .split(',')
                        .map(|c| c.trim().to_string())
                        .filter(|c| !c.is_empty())
                        .collect(),
                )
            }
            "-h" | "--help" => args.command = "help".into(),
            other if other.starts_with("--") => return Err(format!("unknown option {other}")),
            other if args.command.is_empty() => args.command = other.to_string(),
            other => args.rest.push(other.to_string()),
        }
    }
    Ok(args)
}

fn find_root(start: &Path) -> Option<PathBuf> {
    let mut dir = Some(start);
    while let Some(d) = dir {
        if d.join("deja.toml").is_file() {
            return Some(d.to_path_buf());
        }
        dir = d.parent();
    }
    None
}

fn main() -> ExitCode {
    match run() {
        Ok(code) => code,
        Err(e) => {
            eprintln!("cargo deja: {e}");
            ExitCode::from(2)
        }
    }
}

fn run() -> Result<ExitCode, String> {
    let args = parse_args()?;
    if args.command.is_empty() || args.command == "help" {
        print!("{USAGE}");
        return Ok(ExitCode::SUCCESS);
    }
    if !matches!(
        args.command.as_str(),
        "report" | "why" | "check" | "attach" | "dump"
    ) {
        return Err(format!("unknown command `{}`\n\n{USAGE}", args.command));
    }
    let cwd = std::env::current_dir().map_err(|e| e.to_string())?;
    let root = match (&args.root, &args.config) {
        (Some(r), _) => r.clone(),
        (None, Some(_)) => cwd.clone(),
        (None, None) => find_root(&cwd)
            .ok_or("no deja.toml here or in any parent directory (use --root or --config)")?,
    };
    let config_path = args
        .config
        .clone()
        .unwrap_or_else(|| root.join("deja.toml"));
    let text =
        fs::read_to_string(&config_path).map_err(|e| format!("{}: {e}", config_path.display()))?;
    let config = Config::from_toml(&text).map_err(|e| e.to_string())?;
    let sources =
        deja_rule::load_sources(&root, &config).map_err(|e| format!("{}: {e}", root.display()))?;
    let analysis = deja_rule::analyze(&sources, &config);
    match args.command.as_str() {
        "report" => {
            if args.json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&report_json(&analysis, &config))
                        .map_err(|e| e.to_string())?
                );
            } else {
                print!("{}", report_text(&analysis, &config, &root));
            }
            Ok(ExitCode::SUCCESS)
        }
        "why" => why(&analysis, &config, &root, &args.rest),
        "check" => Ok(check(&analysis, &config)),
        "attach" => attach::run(
            &analysis,
            &config,
            &root,
            &sources,
            &attach::Options {
                write: args.write,
                patch: args.patch.as_deref(),
                crates: args.crates.as_deref(),
                revert: args.revert,
            },
        ),
        _ => {
            dump(&analysis);
            Ok(ExitCode::SUCCESS)
        }
    }
}

// ---------------------------------------------------------------------------------------------
// formatting
// ---------------------------------------------------------------------------------------------

fn num(n: usize) -> String {
    let s = n.to_string();
    let mut out = String::new();
    for (i, c) in s.chars().enumerate() {
        if i > 0 && (s.len() - i) % 3 == 0 {
            out.push(',');
        }
        out.push(c);
    }
    out
}

fn pct(part: usize, whole: usize) -> f64 {
    if whole == 0 {
        0.0
    } else {
        100.0 * part as f64 / whole as f64
    }
}

fn range(lo: usize, hi: usize) -> String {
    if lo == hi {
        num(lo)
    } else {
        format!("{}-{}", num(lo), num(hi))
    }
}

fn dark_text(s: &Scenario, total: usize) -> String {
    let (flo, fhi) = s.dark.functions();
    let (llo, lhi) = s.dark.lines();
    format!(
        "{} functions, {:.1}%-{:.1}% of function lines",
        range(flo, fhi),
        pct(llo, total),
        pct(lhi, total)
    )
}

fn selected_label(t: ParseTarget) -> &'static str {
    match t {
        ParseTarget::SecretType => "a parse target must name a secret type itself",
        ParseTarget::CarryingImports => "a parse target must resolve through the imports to a type that carries a secret",
        ParseTarget::Carrying => "a parse target must resolve, through the imports or by a nearby unambiguous name, to a type that carries a secret",
        ParseTarget::CarryingLoose => "any same-named type that carries a secret is enough for a parse target",
    }
}

fn rule_title(rule: u8) -> &'static str {
    match rule {
        1 => "opens a secret and does more than move it on",
        2 => "validating constructor of a secret type",
        _ => "creates a secret from plain data",
    }
}

/// A source path as shown to the user: relative to the workspace root.
fn shown(config: &Config, file: &str) -> String {
    format!(
        "{}/{file}",
        config.workspace.crates_dir.trim_end_matches('/')
    )
}

fn first_hit(f: &Function) -> (u8, usize, String) {
    f.verdict
        .hits
        .first()
        .map(|h| (h.rule.number(), h.line, h.reason.clone()))
        .unwrap_or((0, f.line, String::new()))
}

// ---------------------------------------------------------------------------------------------
// report
// ---------------------------------------------------------------------------------------------

fn report_text(a: &Analysis, config: &Config, root: &Path) -> String {
    use std::fmt::Write;
    let mut o = String::new();
    let total = a.total_lines;
    let _ = writeln!(o, "cargo deja report  {}", root.display());
    let _ = writeln!(
        o,
        "files: {} read, {} analysed, {} failed to parse",
        num(a.files_read),
        num(a.files_analysed),
        a.parse_failures.len()
    );
    for (file, err) in &a.parse_failures {
        let _ = writeln!(o, "  does not parse: {}: {err}", shown(config, file));
    }
    let _ = writeln!(
        o,
        "functions: {}   function lines: {}",
        num(a.functions.len()),
        num(total)
    );
    let _ = writeln!(
        o,
        "types: {} definitions, {} carry a secret; {} secret types (seeds, aliases and one-field tuple structs over them)",
        num(a.types.definitions),
        num(a.types.carrying),
        a.types.secret_types.len()
    );

    let s = &a.selected;
    let _ = writeln!(
        o,
        "\n== Replace boundaries (rules 1, 2 and 3; parse_target = {}: {})",
        a.parse_target.label(),
        selected_label(a.parse_target)
    );
    let _ = writeln!(
        o,
        "  {} functions, own lines {} ({:.1}%)",
        num(s.boundaries),
        num(s.boundary_lines),
        pct(s.boundary_lines, total)
    );
    let _ = writeln!(
        o,
        "  by rule (a function counts under every rule that picks it):"
    );
    for rule in 1..=3u8 {
        let _ = writeln!(
            o,
            "    rule {rule}  {:<46} {:>6}",
            rule_title(rule),
            num(a.by_rule.get(&rule).copied().unwrap_or(0))
        );
    }
    let _ = writeln!(
        o,
        "  dark (the boundaries and the code reached only through them): {}",
        dark_text(s, total)
    );
    if let Some(budget) = config.budget.max_dark_share_percent {
        let hi = pct(s.dark.lines().1, total);
        let _ = writeln!(
            o,
            "  budget: at most {budget:.1}% of function lines dark: {}",
            if hi > budget { "OVER" } else { "ok" }
        );
    }

    let _ = writeln!(o, "\n== Other ways to count");
    let rows: [(&str, &Scenario); 6] = [
        ("rules 1 and 2", &a.rules_1_2),
        (
            "rules 1-3, parse target names a secret type itself (secret-type)",
            &a.secret_type,
        ),
        (
            "rules 1-3, target resolves through imports to a carrying type (carrying-imports)",
            &a.carrying_imports,
        ),
        (
            "rules 1-3, the same or an unambiguous nearby name (carrying)",
            &a.carrying,
        ),
        (
            "rules 1-3, any same-named carrying type (carrying-loose)",
            &a.carrying_loose,
        ),
        (
            "configured rule + copying a secret out as plain counts as a use",
            &a.with_copy_out,
        ),
    ];
    for (label, sc) in rows {
        let _ = writeln!(
            o,
            "  {label:<82} {:>6} boundaries | dark {}",
            num(sc.boundaries),
            dark_text(sc, total)
        );
    }
    let lost = |keep: fn(&deja_rule::Verdict) -> bool| {
        a.functions
            .iter()
            .filter(|f| f.verdict.by_secret_type && !keep(&f.verdict))
            .count()
    };
    let _ = writeln!(
        o,
        "  the rows are not nested: of the secret-type set, {} are not in carrying-imports and {} not in carrying (the secret type they parse into has a namesake that carries no secret)",
        lost(|v| v.by_carrying_imports),
        lost(|v| v.by_carrying)
    );
    let copy_out = a
        .functions
        .iter()
        .filter(|f| f.verdict.copy_out && !f.verdict.boundary)
        .count();
    let rewrap = a
        .functions
        .iter()
        .filter(|f| f.verdict.rewrap_only && !f.verdict.boundary)
        .count();
    let _ = writeln!(
        o,
        "  not boundaries: {} open a secret only to copy it out as plain, {} only to wrap it again",
        num(copy_out),
        num(rewrap)
    );

    let _ = writeln!(o, "\n== By crate (configured rule)");
    let _ = writeln!(
        o,
        "  {:<30} {:>9} {:>9} {:>10} {:>6} {:>6} {:>6}  dark share of lines",
        "crate", "functions", "lines", "boundaries", "rule1", "rule2", "rule3"
    );
    let mut crates: Vec<_> = a.by_crate.iter().collect();
    crates.sort_by(|x, y| y.1.boundaries.cmp(&x.1.boundaries).then(x.0.cmp(y.0)));
    for (name, row) in crates {
        if row.boundaries == 0 && row.dark_lines_ceiling == 0 {
            continue;
        }
        let (lo, hi) = (
            row.dark_lines_floor.min(row.dark_lines_ceiling),
            row.dark_lines_floor.max(row.dark_lines_ceiling),
        );
        let _ = writeln!(
            o,
            "  {:<30} {:>9} {:>9} {:>10} {:>6} {:>6} {:>6}  {:.1}%-{:.1}%",
            name,
            num(row.functions),
            num(row.lines),
            num(row.boundaries),
            row.by_rule.get(&1).copied().unwrap_or(0),
            row.by_rule.get(&2).copied().unwrap_or(0),
            row.by_rule.get(&3).copied().unwrap_or(0),
            pct(lo, row.lines),
            pct(hi, row.lines)
        );
    }

    let _ = writeln!(o, "\n== Manifests of the crates with marked functions");
    let feature = config
        .build
        .feature
        .as_deref()
        .unwrap_or("(no [build] feature configured)");
    let deps: Vec<&str> = config
        .build
        .dependencies
        .iter()
        .map(String::as_str)
        .collect();
    let mut header = format!(
        "  {:<28} {:<46} {:>6}  {:<14}",
        "crate",
        "manifest",
        "marked",
        format!("feature {feature}")
    );
    for d in &deps {
        header.push_str(&format!(" {:<14}", format!("dep {d}")));
    }
    let _ = writeln!(o, "{header}  needs editing");
    let mut rows: Vec<_> = a.manifests.iter().collect();
    rows.sort_by(|x, y| y.marked.cmp(&x.marked).then(x.krate.cmp(&y.krate)));
    for m in rows {
        let mut line = format!(
            "  {:<28} {:<46} {:>6}  {:<14}",
            m.krate,
            m.path,
            num(m.marked),
            if m.has_feature { "yes" } else { "NO" }
        );
        let mut needs = !m.has_feature;
        for d in &m.dependencies {
            let cell = match (d.is_self, d.present, d.optional) {
                (true, _, _) => "itself",
                (_, true, true) => "yes, optional",
                (_, true, false) => "yes",
                _ => "NO",
            };
            needs |= !d.present && !d.is_self;
            line.push_str(&format!(" {cell:<14}"));
        }
        let _ = writeln!(
            o,
            "{line}  {}",
            if !m.found {
                "manifest not found"
            } else if needs {
                "yes"
            } else {
                "no"
            }
        );
    }

    let _ = writeln!(o, "\n== Not marked, and what cannot be marked");
    let skipped: usize = a.skipped.values().sum();
    let _ = writeln!(
        o,
        "  of the {} boundaries, {} are not marked and {} are marked",
        num(a.selected.boundaries),
        num(skipped),
        num(a.marked.boundaries)
    );
    for reason in deja_rule::Skip::ALL {
        let _ = writeln!(
            o,
            "    {:>5}  {}",
            a.skipped.get(&reason).copied().unwrap_or(0),
            reason.title()
        );
    }
    let _ = writeln!(o, "        0  no body (a function without a body is never a boundary; see the trait methods below)");
    let _ = writeln!(o, "    test functions, `#[cfg(test)]` modules and skipped directories are not analysed at all, so they are never among the boundaries");
    for f in a.boundaries().filter(|f| f.skip.is_some()).take(30) {
        let _ = writeln!(
            o,
            "    {}:{}  {}  [{}]",
            shown(config, &f.file),
            f.line,
            f.qualified_name,
            f.skip.map(|k| k.key()).unwrap_or("")
        );
    }
    let _ = writeln!(
        o,
        "  dark if only the marked functions are replaced: {}",
        dark_text(&a.marked, total)
    );
    let _ = writeln!(
        o,
        "  site names: {} marked functions share theirs with another marked function of the same file; {} of them are not `cfg` twins and would compile together",
        a.shared_sites,
        a.site_clashes.len()
    );
    for c in a.site_clashes.iter().take(20) {
        let _ = writeln!(o, "    {}:{}  {}", shown(config, &c.file), c.line, c.name);
    }
    let _ = writeln!(
        o,
        "  trait methods without a body whose signature names a secret-carrying type: {} (nothing to wrap; each implementation is judged on its own)",
        num(a.trait_declarations.len())
    );
    let defs: Vec<_> = a
        .macro_functions
        .iter()
        .filter(|m| m.name.starts_with("macro_rules!"))
        .collect();
    let invs: Vec<_> = a
        .macro_functions
        .iter()
        .filter(|m| !m.name.starts_with("macro_rules!"))
        .collect();
    let _ = writeln!(o, "  `fn` written inside macro_rules! bodies that open or create a secret (not items to the parser): {} macros", defs.len());
    for m in &defs {
        let _ = writeln!(
            o,
            "    {}:{}  {}: {}",
            shown(config, &m.file),
            m.line,
            m.name,
            m.detail
        );
    }
    let _ = writeln!(o, "  `fn` written inside other macro invocations that open or create a secret: {} invocations", invs.len());
    for m in invs.iter().take(20) {
        let _ = writeln!(
            o,
            "    {}:{}  {}: {}",
            shown(config, &m.file),
            m.line,
            m.name,
            m.detail
        );
    }

    let _ = writeln!(o, "\n== Ambiguous names");
    let _ = writeln!(
        o,
        "  type names with more than one definition: {}; of those, {} have definitions that disagree on carrying a secret",
        num(a.types.names_defined_more_than_once),
        num(a.types.names_that_disagree)
    );
    let sites: usize = a.ambiguous.iter().map(|x| x.sites).sum();
    let _ = writeln!(
        o,
        "  parse targets that count only under carrying-loose (a same-named type somewhere carries a secret): {} names at {} parse sites",
        num(a.ambiguous.len()),
        num(sites)
    );
    let mut why: BTreeMap<&str, (usize, usize)> = BTreeMap::new();
    for x in &a.ambiguous {
        let e = why.entry(x.why.as_str()).or_default();
        e.0 += 1;
        e.1 += x.sites;
    }
    for (reason, (names, sites)) in &why {
        let _ = writeln!(o, "    {names:>5} names, {sites:>5} sites: {reason}");
    }
    for x in a.ambiguous.iter().take(15) {
        let _ = writeln!(
            o,
            "    {:<44} {:>4} sites, {} of {} definitions carry a secret",
            x.name, x.sites, x.carrying, x.definitions
        );
    }
    if a.ambiguous.len() > 15 {
        let _ = writeln!(o, "    ... {} more (see --json)", a.ambiguous.len() - 15);
    }

    let dead: Vec<_> = a
        .names
        .iter()
        .filter(|n| n.hits == 0 && n.required)
        .collect();
    let _ = writeln!(o, "\n== Configured names with no hits");
    if dead.is_empty() {
        let _ = writeln!(o, "  none among the names the rule depends on");
    }
    for n in dead {
        let _ = writeln!(
            o,
            "  [{}] {}  ({})",
            n.section,
            n.name,
            if n.allowed {
                "allowed by [check] allow_no_hits"
            } else {
                "check fails on this"
            }
        );
    }
    let idle: Vec<&str> = a
        .names
        .iter()
        .filter(|n| n.hits == 0 && !n.required)
        .map(|n| n.name.as_str())
        .collect();
    if !idle.is_empty() {
        let _ = writeln!(o, "  {} names in the move, shape, wording and stop lists have no hits (not checked; see --json)", idle.len());
    }
    o
}

fn function_json(config: &Config, f: &Function) -> serde_json::Value {
    let (rule, line, reason) = first_hit(f);
    json!({
        "crate": f.krate,
        "file": shown(config, &f.file),
        "line": f.line,
        "byte_offset": f.byte_offset,
        "qualified_name": f.qualified_name,
        "rule": rule,
        "reason": reason,
        "reason_line": line,
        "rules": f.verdict.hits.iter().map(|h| json!({"rule": h.rule.number(), "line": h.line, "reason": h.reason})).collect::<Vec<_>>(),
        "site": f.site,
        "makes": f.makes,
        "attribute": config.attach.render(&f.site, f.makes),
    })
}

fn scenario_json(s: &Scenario, total: usize) -> serde_json::Value {
    let (flo, fhi) = s.dark.functions();
    let (llo, lhi) = s.dark.lines();
    json!({
        "boundaries": s.boundaries,
        "boundary_lines": s.boundary_lines,
        "dark_functions": [flo, fhi],
        "dark_lines": [llo, lhi],
        "dark_share_percent": [pct(llo, total), pct(lhi, total)],
    })
}

fn report_json(a: &Analysis, config: &Config) -> serde_json::Value {
    let total = a.total_lines;
    let unseen = |v: &[deja_rule::Unseen]| {
        v.iter().map(|u| json!({"file": shown(config, &u.file), "line": u.line, "name": u.name, "detail": u.detail})).collect::<Vec<_>>()
    };
    json!({
        "parse_target": a.parse_target.label(),
        "files": {"read": a.files_read, "analysed": a.files_analysed, "parse_failures": a.parse_failures.iter().map(|(f, e)| json!({"file": shown(config, f), "error": e})).collect::<Vec<_>>()},
        "functions": a.functions.len(),
        "function_lines": total,
        "configured": scenario_json(&a.selected, total),
        "dark_share_budget_percent": config.budget.max_dark_share_percent,
        "by_rule": a.by_rule.iter().map(|(k, v)| (format!("rule{k}"), json!(v))).collect::<serde_json::Map<_, _>>(),
        "by_crate": a.by_crate.iter().map(|(k, r)| (k.clone(), json!({
            "functions": r.functions, "lines": r.lines, "boundaries": r.boundaries,
            "by_rule": r.by_rule.iter().map(|(k, v)| (format!("rule{k}"), json!(v))).collect::<serde_json::Map<_, _>>(),
            "dark_lines": [r.dark_lines_floor.min(r.dark_lines_ceiling), r.dark_lines_floor.max(r.dark_lines_ceiling)],
        }))).collect::<serde_json::Map<_, _>>(),
        "other_counts": {
            "rules_1_2": scenario_json(&a.rules_1_2, total),
            "secret_type": scenario_json(&a.secret_type, total),
            "carrying_imports": scenario_json(&a.carrying_imports, total),
            "carrying": scenario_json(&a.carrying, total),
            "carrying_loose": scenario_json(&a.carrying_loose, total),
            "with_copy_out": scenario_json(&a.with_copy_out, total),
            "secret_type_not_in_carrying_imports": a.functions.iter().filter(|f| f.verdict.by_secret_type && !f.verdict.by_carrying_imports).count(),
            "secret_type_not_in_carrying": a.functions.iter().filter(|f| f.verdict.by_secret_type && !f.verdict.by_carrying).count(),
        },
        "types": {
            "definitions": a.types.definitions,
            "carrying": a.types.carrying,
            "secret_types": a.types.secret_types,
            "names_defined_more_than_once": a.types.names_defined_more_than_once,
            "names_that_disagree": a.types.names_that_disagree,
        },
        "marked": a.functions.iter().filter(|f| f.marked).map(|f| function_json(config, f)).collect::<Vec<_>>(),
        "marked_count": a.marked.boundaries,
        "marked_dark": scenario_json(&a.marked, total),
        "not_marked": {
            "counts": deja_rule::Skip::ALL.iter().map(|k| (k.key().to_string(), json!(a.skipped.get(k).copied().unwrap_or(0)))).chain([("no_body".to_string(), json!(0))]).collect::<serde_json::Map<_, _>>(),
            "functions": a.boundaries().filter(|f| f.skip.is_some()).map(|f| {
                let mut v = function_json(config, f);
                v["not_marked_because"] = json!(f.skip.map(|k| k.key()));
                v["attribute"] = serde_json::Value::Null;
                v
            }).collect::<Vec<_>>(),
        },
        "shared_sites": a.shared_sites,
        "site_clashes": unseen(&a.site_clashes),
        "manifests": a.manifests.iter().map(|m| json!({
            "crate": m.krate,
            "manifest": m.path,
            "manifest_found": m.found,
            "marked": m.marked,
            "feature": config.build.feature,
            "declares_feature": m.has_feature,
            "dependencies": m.dependencies.iter().map(|d| (d.name.clone(), json!({"present": d.present || d.is_self, "optional": d.optional, "is_the_crate_itself": d.is_self}))).collect::<serde_json::Map<_, _>>(),
            "needs_editing": !m.has_feature || m.dependencies.iter().any(|d| !d.present && !d.is_self),
        })).collect::<Vec<_>>(),
        "copy_out": a.functions.iter().filter(|f| f.verdict.copy_out && !f.verdict.boundary)
            .map(|f| json!({"crate": f.krate, "file": shown(config, &f.file), "line": f.line, "qualified_name": f.qualified_name})).collect::<Vec<_>>(),
        "cannot_be_marked": {
            "trait_methods_without_body": unseen(&a.trait_declarations),
            "inside_macros": unseen(&a.macro_functions),
        },
        "ambiguous_names": a.ambiguous.iter().map(|x| json!({
            "name": x.name, "parse_sites": x.sites, "definitions": x.definitions, "definitions_carrying": x.carrying, "why": x.why,
        })).collect::<Vec<_>>(),
        "configured_names": a.names.iter().map(|n| json!({"section": n.section, "name": n.name, "hits": n.hits, "required": n.required, "allowed_no_hits": n.allowed})).collect::<Vec<_>>(),
    })
}

// ---------------------------------------------------------------------------------------------
// why
// ---------------------------------------------------------------------------------------------

/// The path as the analysis knows it (relative to the crates directory), when `file` names an
/// existing file below it; taken from the current directory if it is relative.
fn crates_relative(root: &Path, config: &Config, file: &str) -> Option<String> {
    let crates = root
        .join(&config.workspace.crates_dir)
        .canonicalize()
        .ok()?;
    let asked = Path::new(file);
    let from_cwd = std::env::current_dir().ok().map(|d| d.join(asked));
    let from_root = Some(root.join(asked));
    [from_cwd, from_root].into_iter().flatten().find_map(|p| {
        let abs = p.canonicalize().ok()?;
        let rel = abs.strip_prefix(&crates).ok()?;
        Some(
            rel.components()
                .map(|c| c.as_os_str().to_string_lossy().into_owned())
                .collect::<Vec<_>>()
                .join("/"),
        )
    })
}

fn why(a: &Analysis, config: &Config, root: &Path, rest: &[String]) -> Result<ExitCode, String> {
    let place = rest.first().ok_or("usage: cargo deja why <file>:<line>")?;
    let (file, line) = place
        .rsplit_once(':')
        .ok_or("usage: cargo deja why <file>:<line>")?;
    let line: usize = line
        .parse()
        .map_err(|_| format!("`{line}` is not a line number"))?;
    let exact = crates_relative(root, config, file);
    let file = exact.as_deref().unwrap_or(file);
    let Some(f) = a.function_at(file, line) else {
        if let Some((_, err)) = a
            .parse_failures
            .iter()
            .find(|(p, _)| file.ends_with(p.as_str()))
        {
            return Err(format!("{file} does not parse: {err}"));
        }
        println!("no analysed function covers {file}:{line} (test code, a skipped file, a function inside a macro, or not inside a function)");
        return Ok(ExitCode::from(1));
    };
    let v = &f.verdict;
    println!("{}", f.qualified_name);
    println!(
        "  {}:{}-{}  ({} lines; an attribute goes at byte offset {})",
        shown(config, &f.file),
        f.line,
        f.end_line,
        f.lines,
        f.byte_offset
    );
    if v.boundary {
        println!("  verdict: REPLACE BOUNDARY");
        for h in &v.hits {
            println!(
                "    rule {} at line {}: {}",
                h.rule.number(),
                h.line,
                h.reason
            );
        }
        match f.skip {
            Some(reason) => println!("  not marked: {}", reason.title()),
            None => println!("  attribute: {}", config.attach.render(&f.site, f.makes)),
        }
    } else {
        println!("  verdict: not a boundary");
        if let Some(reason) = f.skip {
            println!("  it would not be marked in any case: {}", reason.title());
        }
        if v.notes.is_empty() {
            println!(
                "    it opens no secret, is no constructor of a secret type and creates no secret"
            );
        }
    }
    for note in &v.notes {
        println!("    note: {note}");
    }
    println!(
        "  signature names a type that carries a secret: {}",
        if v.signature_carries_secret {
            "yes"
        } else {
            "no"
        }
    );
    let modes = [
        ("rules 1 and 2", v.by_rules_1_2),
        ("secret-type", v.by_secret_type),
        ("carrying-imports", v.by_carrying_imports),
        ("carrying", v.by_carrying),
        ("carrying-loose", v.by_carrying_loose),
    ];
    let text: Vec<String> = modes
        .iter()
        .map(|(m, yes)| format!("{m}: {}", if *yes { "yes" } else { "no" }))
        .collect();
    println!(
        "  boundary under: {}  (configured: {})",
        text.join(", "),
        a.parse_target.label()
    );
    if let Some(id) = a.functions.iter().position(|x| std::ptr::eq(x, f)) {
        let (floor, ceiling) = (
            a.selected.dark.floor.contains(&id),
            a.selected.dark.ceiling.contains(&id),
        );
        if !v.boundary {
            println!(
                "  dark under the configured rule: {}",
                match (floor, ceiling) {
                    (true, true) => "yes (reached only through boundaries)",
                    (false, false) => "no",
                    _ => "depends on how ambiguous calls resolve",
                }
            );
        }
    }
    Ok(ExitCode::SUCCESS)
}

// ---------------------------------------------------------------------------------------------
// check
// ---------------------------------------------------------------------------------------------

fn check(a: &Analysis, config: &Config) -> ExitCode {
    let mut failures = 0;
    for (file, err) in &a.parse_failures {
        println!("FAIL  {} does not parse: {err}", shown(config, file));
        failures += 1;
    }
    for n in a
        .names
        .iter()
        .filter(|n| n.required && n.hits == 0 && n.allowed)
    {
        println!(
            "note  [{}] \"{}\" has no hits (allowed by [check] allow_no_hits)",
            n.section, n.name
        );
    }
    for n in a
        .names
        .iter()
        .filter(|n| n.required && n.hits == 0 && !n.allowed)
    {
        println!(
            "FAIL  [{}] \"{}\" has no hits: a rename may have emptied the rule",
            n.section, n.name
        );
        failures += 1;
    }
    let total = a.total_lines;
    let (lo, hi) = a.selected.dark.lines();
    let (lo, hi) = (pct(lo, total), pct(hi, total));
    match config.budget.max_dark_share_percent {
        Some(budget) if hi > budget => {
            println!("FAIL  dark share {lo:.1}%-{hi:.1}% of function lines is over the budget of {budget:.1}%");
            failures += 1;
        }
        Some(budget) => {
            println!("ok    dark share {lo:.1}%-{hi:.1}% of function lines (budget {budget:.1}%)")
        }
        None => println!("note  no dark-share budget configured; dark share {lo:.1}%-{hi:.1}%"),
    }
    let idle: Vec<&str> = a
        .names
        .iter()
        .filter(|n| !n.required && n.hits == 0)
        .map(|n| n.name.as_str())
        .collect();
    if !idle.is_empty() {
        println!("note  {} names in the move, shape, wording and stop lists have no hits (not a failure)", idle.len());
    }
    println!(
        "{} functions, {} boundaries (parse_target = {}), {} files analysed",
        num(a.functions.len()),
        num(a.selected.boundaries),
        a.parse_target.label(),
        num(a.files_analysed)
    );
    if failures > 0 {
        println!("check failed: {failures} problem(s)");
        ExitCode::from(1)
    } else {
        println!("check passed");
        ExitCode::SUCCESS
    }
}

// ---------------------------------------------------------------------------------------------
// dump (for comparing against other measurements)
// ---------------------------------------------------------------------------------------------

fn dump(a: &Analysis) {
    let key = |f: &Function| format!("{}:{}:{}", f.file, f.line, f.name);
    let in_set = |v: &[usize]| v.iter().map(|i| key(&a.functions[*i])).collect::<Vec<_>>();
    for (i, f) in a.functions.iter().enumerate() {
        let v = &f.verdict;
        println!(
            "{}",
            json!({
                "key": key(f), "lines": f.lines,
                "rules": v.hits.iter().map(|h| h.rule.number()).collect::<Vec<_>>(),
                "r12": v.by_rules_1_2, "type": v.by_secret_type, "imports": v.by_carrying_imports, "carry": v.by_carrying, "loose": v.by_carrying_loose,
                "copy_out": v.copy_out, "rewrap_only": v.rewrap_only, "sig": v.signature_carries_secret,
                "opens": f.opens.iter().map(|o| json!([o.method, format!("{:?}", o.how), o.what])).collect::<Vec<_>>(),
                "creates": f.creates.iter().map(|c| json!([format!("{:?}", c.kind), c.what, c.from_open, c.ty_text])).collect::<Vec<_>>(),
                "sure": a.callees.get(i).map(|c| c.0.iter().map(|j| key(&a.functions[*j as usize])).collect::<Vec<_>>()),
                "maybe": a.callees.get(i).map(|c| c.1.iter().map(|j| key(&a.functions[*j as usize])).collect::<Vec<_>>()),
            })
        );
    }
    println!(
        "{}",
        json!({
            "summary": true,
            "dark12": {"floor": in_set(&a.rules_1_2.dark.floor), "ceiling": in_set(&a.rules_1_2.dark.ceiling)},
            "dark_type": {"floor": in_set(&a.secret_type.dark.floor), "ceiling": in_set(&a.secret_type.dark.ceiling)},
            "secret_types": a.types.secret_types,
        })
    );
}
