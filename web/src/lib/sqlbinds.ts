/**
 * A database call's numbered binds under what they stand for. `$15` names
 * nothing, and one added column renumbers every bind after it, so one change
 * would read as a dozen. Read from the captured SQL; a bind it does not name
 * keeps its number. Null when the value is not a database call.
 *
 * A name used more than once is numbered by its own occurrence ("where
 * created_at", "where created_at (2)"), never by the bind, which moves.
 */
export function namedBinds(args: unknown): Record<string, unknown> | null {
  const a = args as { sql?: unknown; inputs?: { binds?: Record<string, unknown> } } | null | undefined;
  const binds = a?.inputs?.binds;
  if (typeof a?.sql !== "string" || !binds || typeof binds !== "object") return null;

  const names = new Map<string, string>();
  const used = new Map<string, number>();
  const name = (bind: string, as: string) => {
    if (names.has(bind)) return;
    const nth = (used.get(as) ?? 0) + 1;
    used.set(as, nth);
    names.set(bind, nth === 1 ? as : `${as} (${nth})`);
  };

  let rest = a.sql;
  const insert = /^INSERT INTO "\w+" \(([^()]*)\) VALUES (\([^()]*\)(?:\s*,\s*\([^()]*\))*)/i.exec(rest);
  if (insert) {
    const columns = insert[1].split(",").map((c) => c.trim().replace(/"/g, ""));
    for (const [, row] of insert[2].matchAll(/\(([^()]*)\)/g)) {
      row.split(",").forEach((v, i) => {
        if (columns[i] && /^\s*\$\d+\s*$/.test(v)) name(v.trim(), columns[i]);
      });
    }
    rest = rest.slice(insert[0].length);
  }
  const where = rest.search(/\sWHERE\s/i);
  const named = /"(\w+)" (?:=|<>|!=|<=?|>=?|(?:NOT )?I?LIKE) (?:(?:ANY|ALL)\s*\(\s*)?(\$\d+)|\b(LIMIT|OFFSET) (\$\d+)/gi;
  for (const m of rest.matchAll(named)) {
    if (m[3]) name(m[4], m[3].toLowerCase());
    else name(m[2], where >= 0 && m.index > where ? `where ${m[1]}` : m[1]);
  }

  const out: Record<string, unknown> = {};
  for (const [bind, value] of Object.entries(binds)) out[names.get(bind) ?? bind] = value;
  return out;
}
