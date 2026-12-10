//! The call graph, as far as names tell, and the code that goes dark behind a set of replaced
//! functions.
//!
//! A call is resolved by name, arity and the caller's surroundings. A call with one clear target
//! is a sure edge; a call that could reach several same-named functions is a "maybe" edge to all
//! of them. The floor graph holds the sure edges only, the ceiling graph both. A function is
//! dark when it is replaced, or when every path to it from an entry point passes through a
//! replaced function.

use std::collections::{BTreeMap, HashMap, HashSet};

use crate::extract::Edge;

/// What the graph needs to know about a function.
pub(crate) struct Node<'a> {
    pub name: &'a str,
    pub krate: &'a str,
    pub file: &'a str,
    pub impl_trait: Option<&'a str>,
    pub impl_type: &'a str,
    pub recv: bool,
    pub params: usize,
    pub edges: &'a [Edge],
    pub lines: usize,
}

pub(crate) struct Graph {
    sure: Vec<Vec<u32>>,
    maybe: Vec<Vec<u32>>,
    lines: Vec<usize>,
    /// how call sites were resolved, most common first
    pub stats: Vec<(&'static str, usize)>,
    floor: Reach,
    ceiling: Reach,
}

struct Reach {
    adj: Vec<Vec<u32>>,
    entries: Vec<u32>,
    live: Vec<bool>,
}

/// The functions that go dark behind a set of replaced functions.
#[derive(Clone, Debug, Default)]
pub struct Dark {
    /// with sure call edges only
    pub floor: Vec<usize>,
    /// with every possible call edge
    pub ceiling: Vec<usize>,
    pub floor_lines: usize,
    pub ceiling_lines: usize,
}

impl Dark {
    /// Fewest and most dark functions.
    pub fn functions(&self) -> (usize, usize) {
        let (a, b) = (self.floor.len(), self.ceiling.len());
        (a.min(b), a.max(b))
    }

    /// Fewest and most dark function lines.
    pub fn lines(&self) -> (usize, usize) {
        (
            self.floor_lines.min(self.ceiling_lines),
            self.floor_lines.max(self.ceiling_lines),
        )
    }
}

fn unit(marker: Option<&str>, krate: &str, file: &str) -> (String, String) {
    if let Some(marker) = marker.filter(|m| !m.is_empty()) {
        let mut from = 0;
        while let Some(at) = file[from..].find(marker) {
            let start = from + at + marker.len();
            let name: String = file[start..]
                .chars()
                .take_while(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == '_')
                .collect();
            if !name.is_empty() {
                return (krate.to_string(), name);
            }
            from += at + 1;
        }
    }
    let dir = file.rsplit_once('/').map(|(d, _)| d).unwrap_or(file);
    (krate.to_string(), dir.to_string())
}

fn first_upper(s: &str) -> bool {
    s.chars().next().is_some_and(char::is_uppercase)
}

fn first_lower(s: &str) -> bool {
    s.chars().next().is_some_and(char::is_lowercase)
}

/// `q` is a directory of the path, or the file's own name without `.rs`.
fn in_module(file: &str, q: &str) -> bool {
    let mut parts = file.split('/').peekable();
    while let Some(p) = parts.next() {
        if parts.peek().is_some() {
            if p == q {
                return true;
            }
        } else if p.strip_suffix(".rs") == Some(q) {
            return true;
        }
    }
    false
}

impl Graph {
    pub fn build(
        nodes: &[Node<'_>],
        stop_list: &HashSet<String>,
        unit_marker: Option<&str>,
    ) -> Self {
        let n = nodes.len();
        let mut by_name: HashMap<&str, Vec<u32>> = HashMap::new();
        for (i, f) in nodes.iter().enumerate() {
            by_name.entry(f.name).or_default().push(i as u32);
        }
        let units: Vec<(String, String)> = nodes
            .iter()
            .map(|f| unit(unit_marker, f.krate, f.file))
            .collect();
        let mut stats: BTreeMap<&'static str, usize> = BTreeMap::new();
        let mut sure: Vec<Vec<u32>> = vec![vec![]; n];
        let mut maybe: Vec<Vec<u32>> = vec![vec![]; n];
        let none: Vec<u32> = vec![];

        // several candidates: the ones in the caller's file, else in its unit
        let near = |caller: usize, cands: &[u32]| -> Vec<u32> {
            let same: Vec<u32> = cands
                .iter()
                .copied()
                .filter(|g| nodes[*g as usize].file == nodes[caller].file)
                .collect();
            if !same.is_empty() {
                return same;
            }
            cands
                .iter()
                .copied()
                .filter(|g| units[*g as usize] == units[caller])
                .collect()
        };

        for (i, caller) in nodes.iter().enumerate() {
            let mut s: HashSet<u32> = HashSet::new();
            let mut m: HashSet<u32> = HashSet::new();
            for e in caller.edges {
                let mut hit = |label: &'static str| *stats.entry(label).or_default() += 1;
                match e {
                    Edge::Method {
                        name,
                        args,
                        on_self,
                    } => {
                        let cands: Vec<u32> = by_name
                            .get(name.as_str())
                            .unwrap_or(&none)
                            .iter()
                            .copied()
                            .filter(|g| {
                                nodes[*g as usize].recv && nodes[*g as usize].params == *args
                            })
                            .collect();
                        if cands.is_empty() {
                            hit("method: not in the workspace");
                            continue;
                        }
                        if *on_self {
                            let same: Vec<u32> = cands
                                .iter()
                                .copied()
                                .filter(|g| {
                                    let g = &nodes[*g as usize];
                                    if !caller.impl_type.is_empty() {
                                        g.impl_type == caller.impl_type
                                    } else {
                                        g.impl_trait.is_some_and(|t| !t.is_empty())
                                            && g.impl_trait == caller.impl_trait
                                    }
                                })
                                .collect();
                            if !same.is_empty() {
                                hit("method on self: resolved by type");
                                s.extend(same);
                                continue;
                            }
                            let tr: Vec<u32> = cands
                                .iter()
                                .copied()
                                .filter(|g| {
                                    nodes[*g as usize].impl_trait.is_some_and(|t| !t.is_empty())
                                        && nodes[*g as usize].impl_type.is_empty()
                                })
                                .collect();
                            if tr.len() == 1 {
                                hit("method on self: trait default");
                                s.extend(tr);
                                continue;
                            }
                        }
                        if stop_list.contains(name) {
                            hit("method: common library name, skipped");
                            continue;
                        }
                        if cands.len() == 1 {
                            hit("method: one candidate");
                            s.extend(cands);
                            continue;
                        }
                        let close = near(i, &cands);
                        if !close.is_empty() {
                            hit("method: several candidates, one nearby");
                            s.extend(close);
                        } else {
                            hit("method: several candidates");
                            m.extend(cands);
                        }
                    }
                    Edge::Path { .. } | Edge::Value { .. } => {
                        let (segs, args, qself) = match e {
                            Edge::Path { segs, args, qself } => {
                                (segs, Some(*args), qself.as_deref())
                            }
                            Edge::Value { segs } => (segs, None, None),
                            Edge::Method { .. } => continue,
                        };
                        let Some(name) = segs.last() else { continue };
                        if first_upper(name) {
                            continue;
                        }
                        let pool = by_name.get(name.as_str()).unwrap_or(&none);
                        if pool.is_empty() {
                            hit("path: not in the workspace");
                            continue;
                        }
                        let free_fits = |g: &u32| {
                            let g = &nodes[*g as usize];
                            g.impl_type.is_empty()
                                && g.impl_trait.is_none()
                                && args.is_none_or(|a| g.params == a)
                        };
                        if segs.len() == 1 {
                            let cands: Vec<u32> = pool.iter().copied().filter(free_fits).collect();
                            let local: Vec<u32> = cands
                                .iter()
                                .copied()
                                .filter(|g| nodes[*g as usize].file == caller.file)
                                .collect();
                            if !local.is_empty() {
                                hit("bare call: same file");
                                s.extend(local);
                            } else if cands.len() == 1 {
                                hit("bare call: one candidate");
                                s.extend(cands);
                            } else if !cands.is_empty() {
                                let same_crate: Vec<u32> = cands
                                    .iter()
                                    .copied()
                                    .filter(|g| nodes[*g as usize].krate == caller.krate)
                                    .collect();
                                hit("bare call: several candidates");
                                m.extend(if same_crate.is_empty() {
                                    cands
                                } else {
                                    same_crate
                                });
                            }
                            continue;
                        }
                        let mut q: &str = &segs[segs.len() - 2];
                        if q == "Self" {
                            q = if !caller.impl_type.is_empty() {
                                caller.impl_type
                            } else {
                                caller.impl_trait.unwrap_or("")
                            };
                        }
                        if let Some(qs) = qself.filter(|q| !q.is_empty()) {
                            q = qs;
                        }
                        let fits = |g: &u32| {
                            let g = &nodes[*g as usize];
                            match args {
                                None => true,
                                Some(a) => {
                                    (g.params == a && !g.recv) || (g.recv && g.params + 1 == a)
                                }
                            }
                        };
                        let typed: Vec<u32> = pool
                            .iter()
                            .copied()
                            .filter(|g| nodes[*g as usize].impl_type == q && fits(g))
                            .collect();
                        if typed.len() == 1 {
                            hit("path: type-qualified");
                            s.extend(typed);
                            continue;
                        }
                        if !typed.is_empty() {
                            let close = near(i, &typed);
                            if !close.is_empty() {
                                hit("path: type-qualified, several, nearby");
                                s.extend(close);
                            } else {
                                hit("path: type-qualified, several");
                                m.extend(typed);
                            }
                            continue;
                        }
                        if first_lower(q) {
                            let free: Vec<u32> = pool.iter().copied().filter(free_fits).collect();
                            let in_mod: Vec<u32> = free
                                .iter()
                                .copied()
                                .filter(|g| in_module(nodes[*g as usize].file, q))
                                .collect();
                            if !in_mod.is_empty() {
                                hit("path: module-qualified");
                                s.extend(in_mod);
                            } else if free.len() == 1 {
                                hit("path: one free candidate");
                                s.extend(free);
                            } else if !free.is_empty() {
                                hit("path: several free candidates");
                                m.extend(free);
                            }
                            continue;
                        }
                        let by_trait: Vec<u32> = pool
                            .iter()
                            .copied()
                            .filter(|g| nodes[*g as usize].impl_trait == Some(q) && fits(g))
                            .collect();
                        if !by_trait.is_empty() {
                            hit("path: trait-qualified (any implementor)");
                            m.extend(by_trait);
                        } else {
                            hit("path: type not in the workspace or generic");
                        }
                    }
                }
            }
            sure[i] = s.into_iter().collect();
            maybe[i] = m.into_iter().collect();
            sure[i].sort_unstable();
            maybe[i].sort_unstable();
        }
        let lines: Vec<usize> = nodes.iter().map(|f| f.lines).collect();
        let floor = Reach::new(sure.clone());
        let ceiling = Reach::new(
            sure.iter()
                .zip(&maybe)
                .map(|(a, b)| {
                    let mut all: HashSet<u32> = a.iter().copied().collect();
                    all.extend(b.iter().copied());
                    all.into_iter().collect()
                })
                .collect(),
        );
        let mut stats: Vec<(&'static str, usize)> = stats.into_iter().collect();
        stats.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
        Self {
            sure,
            maybe,
            lines,
            stats,
            floor,
            ceiling,
        }
    }

    /// Sure and possible callees of a function.
    pub fn callees(&self, f: usize) -> (&[u32], &[u32]) {
        (&self.sure[f], &self.maybe[f])
    }

    /// What goes dark when `replaced` are replaced where they stand.
    pub fn dark(&self, replaced: &[bool]) -> Dark {
        let floor = self.floor.dark(replaced);
        let ceiling = self.ceiling.dark(replaced);
        let sum = |v: &[usize]| v.iter().map(|i| self.lines[*i]).sum();
        Dark {
            floor_lines: sum(&floor),
            ceiling_lines: sum(&ceiling),
            floor,
            ceiling,
        }
    }
}

impl Reach {
    fn new(adj: Vec<Vec<u32>>) -> Self {
        let n = adj.len();
        let mut called = vec![false; n];
        for outs in &adj {
            for y in outs {
                called[*y as usize] = true;
            }
        }
        let entries: Vec<u32> = (0..n as u32).filter(|i| !called[*i as usize]).collect();
        let mut r = Self {
            adj,
            entries,
            live: vec![],
        };
        r.live = r.reach(&vec![false; n]);
        r
    }

    fn reach(&self, blocked: &[bool]) -> Vec<bool> {
        let mut seen = vec![false; self.adj.len()];
        let mut stack: Vec<u32> = self
            .entries
            .iter()
            .copied()
            .filter(|s| !blocked[*s as usize])
            .collect();
        while let Some(x) = stack.pop() {
            if seen[x as usize] {
                continue;
            }
            seen[x as usize] = true;
            for y in &self.adj[x as usize] {
                if !seen[*y as usize] && !blocked[*y as usize] {
                    stack.push(*y);
                }
            }
        }
        seen
    }

    fn dark(&self, replaced: &[bool]) -> Vec<usize> {
        let still = self.reach(replaced);
        (0..self.adj.len())
            .filter(|i| replaced[*i] || (self.live[*i] && !still[*i]))
            .collect()
    }
}
