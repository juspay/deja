//! Import-aware resolution of a written type path to the definition(s) it names: file scope,
//! `use` statements, re-exports and glob imports. No type checking; when the imports do not
//! lead to a definition, a locality-filtered lookup by name is the fallback and is flagged.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    rc::Rc,
};

pub(crate) type DefId = u32;
type ModId = u32;
type FileId = u32;
type Closure = Rc<Vec<(FileId, ModId)>>;
type Resolved = (Rc<BTreeSet<DefId>>, Status);

/// How a path was resolved.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub(crate) enum Status {
    /// a generic parameter, an associated type, a type macro
    Placeholder,
    /// no definition of that name in the workspace
    NoDef,
    /// found through the file's scope and imports
    Resolved,
    /// the module exists but holds no parsed definition of that name (macro-made)
    ModuleFoundItemNot,
    /// the path leads out of the workspace
    External,
    /// a standard prelude name
    Prelude,
    /// imports did not lead anywhere: every same-named definition nearby
    Fallback,
}

const PRELUDE: &[&str] = &[
    "Option", "Result", "Vec", "String", "Box", "str", "bool", "char", "usize", "isize", "u8",
    "u16", "u32", "u64", "u128", "i8", "i16", "i32", "i64", "i128", "f32", "f64",
];

/// One source file as the resolver sees it.
pub(crate) struct FileIn<'a> {
    pub path: &'a str,
    pub krate: &'a str,
    /// (name, path, is glob) of each `use` outside test code, `super` already normalised
    pub uses: Vec<(String, Vec<String>, bool)>,
    pub inline_mods: Vec<String>,
}

/// One definition as the resolver sees it.
pub(crate) struct DefIn<'a> {
    pub file: usize,
    pub name: &'a str,
}

pub(crate) struct Resolver {
    mods: Vec<(String, Vec<String>)>,
    mod_ids: HashMap<(String, Vec<String>), ModId>,
    crate_by_name: HashMap<String, String>,
    external: HashSet<String>,
    file_module: Vec<ModId>,
    file_path: Vec<String>,
    file_crate: Vec<String>,
    mod_file: HashMap<ModId, FileId>,
    defs_in_file: Vec<HashMap<String, Vec<DefId>>>,
    def_file: Vec<FileId>,
    defs_by_name: HashMap<String, Vec<DefId>>,
    uses: Vec<HashMap<String, Vec<Vec<String>>>>,
    globs: Vec<Vec<Vec<String>>>,
    inline_mods: Vec<HashSet<String>>,
    use_index: HashMap<String, HashSet<FileId>>,
    def_index: HashMap<String, HashSet<FileId>>,
    mod_index: HashMap<String, HashSet<FileId>>,
    renamed: HashSet<String>,
    type_unit_prefix: Option<String>,
    // memo tables; `None` marks a lookup in progress (an import cycle yields "not found")
    desc_cache: HashMap<(ModId, String, bool), Option<Option<ModId>>>,
    item_cache: HashMap<(ModId, String), Option<Rc<BTreeSet<DefId>>>>,
    closure_cache: HashMap<ModId, Option<Closure>>,
    usage_cache: HashMap<(FileId, String), Resolved>,
}

impl Resolver {
    /// `files` must be in path order. `renamed` holds every name bound by `use .. as name`.
    pub fn new(
        files: &[FileIn<'_>],
        defs: &[DefIn<'_>],
        external: HashSet<String>,
        renamed: HashSet<String>,
        type_unit_prefix: Option<String>,
    ) -> Self {
        let mut r = Self {
            mods: vec![],
            mod_ids: HashMap::new(),
            crate_by_name: HashMap::new(),
            external,
            file_module: vec![],
            file_path: files.iter().map(|f| f.path.to_string()).collect(),
            file_crate: files.iter().map(|f| f.krate.to_string()).collect(),
            mod_file: HashMap::new(),
            defs_in_file: vec![HashMap::new(); files.len()],
            def_file: defs.iter().map(|d| d.file as FileId).collect(),
            defs_by_name: HashMap::new(),
            uses: vec![HashMap::new(); files.len()],
            globs: vec![vec![]; files.len()],
            inline_mods: vec![HashSet::new(); files.len()],
            use_index: HashMap::new(),
            def_index: HashMap::new(),
            mod_index: HashMap::new(),
            renamed,
            type_unit_prefix,
            desc_cache: HashMap::new(),
            item_cache: HashMap::new(),
            closure_cache: HashMap::new(),
            usage_cache: HashMap::new(),
        };
        for f in files {
            r.crate_by_name
                .insert(f.krate.replace('-', "_"), f.krate.to_string());
        }
        let names: Vec<String> = r.crate_by_name.keys().cloned().collect();
        for n in names {
            r.external.remove(&n);
        }
        let has_lib: HashSet<&str> = files
            .iter()
            .filter(|f| f.path == format!("{}/src/lib.rs", f.krate))
            .map(|f| f.krate)
            .collect();
        for (i, f) in files.iter().enumerate() {
            let pre = format!("{}/src/", f.krate);
            let stem = f.path.strip_suffix(".rs").unwrap_or(f.path);
            let Some(rest) = stem.strip_prefix(&pre) else {
                let mut mp = vec!["<nonsrc>".to_string()];
                mp.extend(stem.split('/').skip(1).map(str::to_string));
                let m = r.module(f.krate, mp);
                r.file_module.push(m);
                continue;
            };
            let rel: Vec<String> = rest.split('/').map(str::to_string).collect();
            let mp = if rel == ["lib"] || (rel == ["main"] && !has_lib.contains(f.krate)) {
                vec![]
            } else if rel.last().map(String::as_str) == Some("mod") {
                rel[..rel.len() - 1].to_vec()
            } else {
                rel
            };
            let m = r.module(f.krate, mp);
            r.file_module.push(m);
            r.mod_file.entry(m).or_insert(i as FileId);
        }
        for (id, d) in defs.iter().enumerate() {
            r.defs_in_file[d.file]
                .entry(d.name.to_string())
                .or_default()
                .push(id as DefId);
            r.defs_by_name
                .entry(d.name.to_string())
                .or_default()
                .push(id as DefId);
        }
        for (i, f) in files.iter().enumerate() {
            for (name, path, glob) in &f.uses {
                if *glob {
                    if !r.globs[i].contains(path) {
                        r.globs[i].push(path.clone());
                    }
                } else {
                    let slot = r.uses[i].entry(name.clone()).or_default();
                    if !slot.contains(path) {
                        slot.push(path.clone());
                    }
                }
            }
            r.inline_mods[i] = f.inline_mods.iter().cloned().collect();
        }
        r.build_indexes();
        r
    }

    fn module(&mut self, krate: &str, mp: Vec<String>) -> ModId {
        let key = (krate.to_string(), mp);
        if let Some(id) = self.mod_ids.get(&key) {
            return *id;
        }
        let id = self.mods.len() as ModId;
        self.mods.push(key.clone());
        self.mod_ids.insert(key, id);
        id
    }

    fn child(&mut self, m: ModId, seg: &str) -> ModId {
        let (c, mut mp) = self.mods[m as usize].clone();
        mp.push(seg.to_string());
        self.module(&c, mp)
    }

    fn parent(&mut self, m: ModId) -> Option<ModId> {
        let (c, mut mp) = self.mods[m as usize].clone();
        mp.pop()?;
        Some(self.module(&c, mp))
    }

    fn file_of(&self, m: ModId) -> Option<FileId> {
        self.mod_file.get(&m).copied()
    }

    fn build_indexes(&mut self) {
        for (f, d) in self.uses.iter().enumerate() {
            for n in d.keys() {
                self.use_index
                    .entry(n.clone())
                    .or_default()
                    .insert(f as FileId);
            }
        }
        for (f, d) in self.defs_in_file.iter().enumerate() {
            for n in d.keys() {
                self.def_index
                    .entry(n.clone())
                    .or_default()
                    .insert(f as FileId);
            }
        }
        let with_file: Vec<ModId> = self.mod_file.keys().copied().collect();
        for m in with_file {
            let last = self.mods[m as usize].1.last().cloned();
            if let Some(last) = last {
                if let Some(pf) = self.parent(m).and_then(|p| self.file_of(p)) {
                    self.mod_index.entry(last).or_default().insert(pf);
                }
            }
        }
        for (f, names) in self.inline_mods.iter().enumerate() {
            for n in names {
                self.mod_index
                    .entry(n.clone())
                    .or_default()
                    .insert(f as FileId);
            }
        }
    }

    /// file -> module for every module reachable from `m` through chains of glob imports.
    fn glob_closure(&mut self, m: ModId) -> Rc<Vec<(FileId, ModId)>> {
        match self.closure_cache.get(&m) {
            Some(None) => return Rc::new(vec![]),
            Some(Some(hit)) => return hit.clone(),
            None => {}
        }
        self.closure_cache.insert(m, None);
        let mut out: Vec<(FileId, ModId)> = vec![];
        let mut todo = vec![m];
        let mut seen: HashSet<ModId> = HashSet::from([m]);
        while let Some(x) = todo.pop() {
            let Some(fxf) = self.file_of(x) else { continue };
            let globs = self.globs[fxf as usize].clone();
            for g in globs {
                if let Some(gm) = self.resolve_module(x, &g) {
                    if seen.insert(gm) {
                        if let Some(gf) = self.file_of(gm) {
                            if !out.iter().any(|(f, _)| *f == gf) {
                                out.push((gf, gm));
                            }
                            todo.push(gm);
                        }
                    }
                }
            }
        }
        let out = Rc::new(out);
        self.closure_cache.insert(m, Some(out.clone()));
        out
    }

    fn descend(&mut self, cur: ModId, seg: &str, first: bool) -> Option<ModId> {
        let key = (cur, seg.to_string(), first);
        match self.desc_cache.get(&key) {
            Some(None) => return None,
            Some(Some(hit)) => return *hit,
            None => {}
        }
        self.desc_cache.insert(key.clone(), None);
        let r = self.descend_uncached(cur, seg, first);
        self.desc_cache.insert(key, Some(r));
        r
    }

    fn descend_local(&mut self, cur: ModId, seg: &str) -> Option<ModId> {
        let child = self.child(cur, seg);
        if self.mod_file.contains_key(&child) {
            return Some(child);
        }
        let f = self.file_of(cur)?;
        if self.inline_mods[f as usize].contains(seg) {
            return Some(cur); // inline modules share their file's namespace in this model
        }
        let paths = self.uses[f as usize].get(seg).cloned().unwrap_or_default();
        for p in paths {
            if p.len() == 1 && p[0] == seg {
                continue;
            }
            if let Some(m) = self.resolve_module(cur, &p) {
                return Some(m);
            }
        }
        None
    }

    fn descend_uncached(&mut self, cur: ModId, seg: &str, first: bool) -> Option<ModId> {
        if let Some(m) = self.descend_local(cur, seg) {
            return Some(m);
        }
        if first {
            if let Some(c) = self.crate_by_name.get(seg).cloned() {
                return Some(self.module(&c, vec![]));
            }
        }
        let has_mi = self.mod_index.get(seg).is_some_and(|s| !s.is_empty());
        let has_ui = self.use_index.get(seg).is_some_and(|s| !s.is_empty());
        if !has_mi && !has_ui {
            return None;
        }
        let closure = self.glob_closure(cur);
        for (f, x) in closure.iter() {
            let in_mi = self.mod_index.get(seg).is_some_and(|s| s.contains(f));
            let in_ui = self.use_index.get(seg).is_some_and(|s| s.contains(f));
            if *x != cur && (in_mi || in_ui) {
                if let Some(m) = self.descend_local(*x, seg) {
                    return Some(m);
                }
            }
        }
        None
    }

    fn resolve_module(&mut self, cur: ModId, segs: &[String]) -> Option<ModId> {
        let Some(s0) = segs.first() else {
            return Some(cur);
        };
        let mut m = match s0.as_str() {
            "crate" => {
                let c = self.mods[cur as usize].0.clone();
                Some(self.module(&c, vec![]))
            }
            "self" => Some(cur),
            "super" => self.parent(cur),
            other => self.descend(cur, other, true),
        };
        for seg in &segs[1..] {
            let cur_m = m?;
            m = if seg == "super" {
                self.parent(cur_m)
            } else {
                self.descend(cur_m, seg, false)
            };
        }
        m
    }

    fn lookup_local(&mut self, m: ModId, f: FileId, name: &str) -> BTreeSet<DefId> {
        if let Some(ids) = self.defs_in_file[f as usize].get(name) {
            if !ids.is_empty() {
                return ids.iter().copied().collect();
            }
        }
        let mut out = BTreeSet::new();
        let paths = self.uses[f as usize].get(name).cloned().unwrap_or_default();
        for p in paths {
            if p.len() == 1 {
                continue;
            }
            if let Some(mm) = self.resolve_module(m, &p[..p.len() - 1]) {
                out.extend(self.lookup_item(mm, &p[p.len() - 1]).iter().copied());
            }
        }
        out
    }

    fn lookup_item(&mut self, m: ModId, name: &str) -> Rc<BTreeSet<DefId>> {
        let Some(f) = self.file_of(m) else {
            return Rc::new(BTreeSet::new());
        };
        let key = (m, name.to_string());
        match self.item_cache.get(&key) {
            Some(None) => return Rc::new(BTreeSet::new()),
            Some(Some(hit)) => return hit.clone(),
            None => {}
        }
        self.item_cache.insert(key.clone(), None);
        let mut out = self.lookup_local(m, f, name);
        if out.is_empty() {
            let has_di = self.def_index.get(name).is_some_and(|s| !s.is_empty());
            let has_ui = self.use_index.get(name).is_some_and(|s| !s.is_empty());
            if has_di || has_ui {
                let closure = self.glob_closure(m);
                for (cf, x) in closure.iter() {
                    let in_di = self.def_index.get(name).is_some_and(|s| s.contains(cf));
                    let in_ui = self.use_index.get(name).is_some_and(|s| s.contains(cf));
                    if *x != m && (in_di || in_ui) {
                        out.extend(self.lookup_local(*x, *cf, name));
                    }
                }
            }
        }
        let out = Rc::new(out);
        self.item_cache.insert(key, Some(out.clone()));
        out
    }

    fn root_external(&mut self, file: FileId, p: &[String], depth: usize) -> bool {
        let Some(first) = p.first() else { return false };
        if matches!(first.as_str(), "crate" | "self" | "super")
            || self.crate_by_name.contains_key(first)
        {
            return false;
        }
        let m = self.file_module[file as usize];
        let child = self.child(m, first);
        if self.mod_file.contains_key(&child) || self.inline_mods[file as usize].contains(first) {
            return false;
        }
        let ups: Vec<Vec<String>> = self.uses[file as usize]
            .get(first)
            .map(|v| {
                v.iter()
                    .filter(|u| !(u.len() == 1 && u[0] == *first))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        if !ups.is_empty() && depth < 5 {
            return ups.iter().all(|u| self.root_external(file, u, depth + 1));
        }
        self.external.contains(first)
    }

    /// The unit a file belongs to, if the workspace has units.
    fn unit_of(&self, path: &str) -> Option<String> {
        let rest = path.strip_prefix(self.type_unit_prefix.as_deref()?)?;
        let head = rest.split('/').next().unwrap_or("");
        Some(head.strip_suffix(".rs").unwrap_or(head).to_string())
    }

    fn fallback(&self, file: FileId, name: &str) -> BTreeSet<DefId> {
        let unit = self.unit_of(&self.file_path[file as usize]);
        let krate = &self.file_crate[file as usize];
        let cands: Vec<DefId> = self
            .defs_by_name
            .get(name)
            .map(|v| {
                v.iter()
                    .copied()
                    .filter(|d| {
                        let du = self.unit_of(&self.file_path[self.def_file[*d as usize] as usize]);
                        du.is_none() || du == unit
                    })
                    .collect()
            })
            .unwrap_or_default();
        let same: Vec<DefId> = cands
            .iter()
            .copied()
            .filter(|d| &self.file_crate[self.def_file[*d as usize] as usize] == krate)
            .collect();
        if same.is_empty() { cands } else { same }
            .into_iter()
            .collect()
    }

    /// The definitions a path written in `file` names.
    pub fn resolve(&mut self, file: usize, path: &str) -> (Rc<BTreeSet<DefId>>, Status) {
        let key = (file as FileId, path.to_string());
        if let Some(hit) = self.usage_cache.get(&key) {
            return hit.clone();
        }
        let (ids, status) = self.resolve_uncached(file as FileId, path);
        let r = (Rc::new(ids), status);
        self.usage_cache.insert(key, r.clone());
        r
    }

    fn resolve_uncached(&mut self, file: FileId, path: &str) -> (BTreeSet<DefId>, Status) {
        let none = BTreeSet::new;
        if path.starts_with('<') {
            return (none(), Status::Placeholder);
        }
        let segs: Vec<String> = path.split("::").map(str::to_string).collect();
        let name = segs[segs.len() - 1].clone();
        let has_def = self.defs_by_name.contains_key(&name);
        if !has_def && !self.renamed.contains(&name) {
            return (none(), Status::NoDef);
        }
        let cur = self.file_module[file as usize];
        let mut mod_ok = false;
        let found: Rc<BTreeSet<DefId>> = if segs.len() == 1 {
            self.lookup_item(cur, &name)
        } else {
            match self.resolve_module(cur, &segs[..segs.len() - 1]) {
                Some(m) => {
                    mod_ok = true;
                    self.lookup_item(m, &name)
                }
                None => Rc::new(none()),
            }
        };
        if !found.is_empty() {
            return ((*found).clone(), Status::Resolved);
        }
        if !has_def {
            return (none(), Status::NoDef);
        }
        if mod_ok {
            return (none(), Status::ModuleFoundItemNot);
        }
        if segs.len() == 1 {
            let ups = self.uses[file as usize]
                .get(&name)
                .cloned()
                .unwrap_or_default();
            if !ups.is_empty() {
                if ups.iter().all(|p| self.root_external(file, p, 0)) {
                    return (none(), Status::External);
                }
                if ups
                    .iter()
                    .all(|p| p.len() > 1 && self.resolve_module(cur, &p[..p.len() - 1]).is_some())
                {
                    return (none(), Status::ModuleFoundItemNot);
                }
            } else if PRELUDE.contains(&name.as_str()) {
                return (none(), Status::Prelude);
            }
        } else if self.root_external(file, &segs, 0) {
            return (none(), Status::External);
        }
        (self.fallback(file, &name), Status::Fallback)
    }
}

/// Dependency names declared in a `Cargo.toml`, with `-` turned into `_`.
pub(crate) fn manifest_dependencies(text: &str, out: &mut HashSet<String>) {
    let Ok(value) = text.parse::<toml::Table>() else {
        return;
    };
    fn walk(t: &toml::Table, out: &mut HashSet<String>) {
        for (k, v) in t {
            let toml::Value::Table(inner) = v else {
                continue;
            };
            if matches!(
                k.as_str(),
                "dependencies" | "dev-dependencies" | "build-dependencies"
            ) {
                for name in inner.keys() {
                    out.insert(name.replace('-', "_"));
                }
            } else {
                walk(inner, out);
            }
        }
    }
    walk(&value, out);
}

/// Whether `name` is in a `dependencies` table of the manifest, plain or target-specific;
/// `Some(optional)` when it is.
pub(crate) fn find_dependency(manifest: &toml::Table, name: &str) -> Option<bool> {
    let same = |a: &str| a.replace('-', "_") == name.replace('-', "_");
    for (key, value) in manifest {
        let toml::Value::Table(inner) = value else {
            continue;
        };
        if key == "dependencies" {
            if let Some((_, dep)) = inner.iter().find(|(k, _)| same(k)) {
                return Some(
                    dep.get("optional")
                        .and_then(toml::Value::as_bool)
                        .unwrap_or(false),
                );
            }
        } else if key == "target" {
            for target in inner.values().filter_map(toml::Value::as_table) {
                if let Some(found) = find_dependency(target, name) {
                    return Some(found);
                }
            }
        }
    }
    None
}
