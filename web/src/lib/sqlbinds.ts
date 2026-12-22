/**
 * A database call's numbered binds under their column names. `$15` names
 * nothing, and one added column renumbers every bind after it, so one change
 * would read as a dozen. Read from the captured SQL; a bind it does not name
 * keeps its number. Null when the value is not a database call.
 */
export function namedBinds(args: unknown): Record<string, unknown> | null {
  const a = args as { sql?: unknown; inputs?: { binds?: Record<string, unknown> } } | null | undefined;
  const binds = a?.inputs?.binds;
  if (typeof a?.sql !== "string" || !binds || typeof binds !== "object") return null;
  const sql = a.sql;
  const names = new Map<string, string>();
  // One row only: with several, a column name stands for more than one bind.
  const insert = /^INSERT INTO "\w+" \(([^)]*)\) VALUES \(([^)]*)\)(?!\s*,)/i.exec(sql);
  if (insert) {
    const columns = insert[1].split(",").map((c) => c.trim().replace(/"/g, ""));
    insert[2].split(",").forEach((v, i) => {
      if (columns[i]) names.set(v.trim(), columns[i]);
    });
  } else {
    const where = sql.search(/\sWHERE\s/i);
    for (const m of sql.matchAll(/"(\w+)" (?:=|<>|!=|<=?|>=?) (\$\d+)/g)) {
      names.set(m[2], where >= 0 && m.index > where ? `where ${m[1]}` : m[1]);
    }
  }
  const out: Record<string, unknown> = {};
  for (const [bind, value] of Object.entries(binds)) {
    const name = names.get(bind) ?? bind;
    out[name in out ? `${name} (${bind})` : name] = value;
  }
  return out;
}
