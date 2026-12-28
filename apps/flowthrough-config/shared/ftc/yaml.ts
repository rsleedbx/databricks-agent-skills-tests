// A small YAML writer for the config's shape (nested maps, lists of maps or scalars, scalars), so the app needs no YAML
// dependency. Strings are quoted whenever plain YAML could read them as something else.
type Scalar = string | number | boolean | null;
export type Value = Scalar | Value[] | { [key: string]: Value | undefined };

const PLAIN = /^[A-Za-z_][A-Za-z0-9_.\-/]*$/;
const RESERVED = /^(true|false|yes|no|on|off|null|~|y|n)$/i;

function scalar(v: Scalar): string {
  if (v === null) return 'null';
  if (typeof v === 'number' || typeof v === 'boolean') return String(v);
  if (PLAIN.test(v) && !RESERVED.test(v)) return v;
  return JSON.stringify(v);
}

function isMap(v: Value): v is { [key: string]: Value | undefined } {
  return typeof v === 'object' && v !== null && !Array.isArray(v);
}

const FLOW_WIDTH = 120;

function isScalar(v: Value | undefined): v is Scalar {
  return v === null || typeof v !== 'object';
}

/** A short list of scalars as `[a, b]`, else undefined. */
function inline(item: Value | undefined): string | undefined {
  if (!Array.isArray(item) || item.length === 0 || item.length > 8 || !item.every(isScalar)) return undefined;
  return `[${item.map((x) => scalar(x)).join(', ')}]`;
}

/** A map of scalars (or lists of few scalars) on one line, `{a: 1, b: [x, y]}`, when it fits FLOW_WIDTH. */
function flow(v: { [key: string]: Value | undefined }, indent: string, lead: string): string | undefined {
  const parts: string[] = [];
  for (const [k, item] of Object.entries(v)) {
    if (item === undefined) continue;
    const one = isScalar(item) ? scalar(item) : inline(item);
    if (one === undefined) return undefined;
    parts.push(`${scalar(k)}: ${one}`);
  }
  const line = `${indent}${lead}{${parts.join(', ')}}`;
  return parts.length > 0 && line.length <= FLOW_WIDTH ? line : undefined;
}

function lines(v: Value, indent: string): string[] {
  if (Array.isArray(v)) {
    if (v.length === 0) return [`${indent}[]`];
    return v.flatMap((item) => {
      if (isMap(item)) {
        // `- key: ...`: the item's first line after the dash, the rest under it.
        const inner = lines(item, `${indent}  `);
        return inner.length ? [`${indent}- ${inner[0].slice(indent.length + 2)}`, ...inner.slice(1)] : [`${indent}- {}`];
      }
      if (Array.isArray(item)) return [`${indent}-`, ...lines(item, `${indent}  `)];
      return [`${indent}- ${scalar(item)}`];
    });
  }
  if (isMap(v)) {
    return Object.entries(v).flatMap(([k, item]) => {
      if (item === undefined) return [];
      const short = inline(item);
      if (short !== undefined) return [`${indent}${scalar(k)}: ${short}`];
      if (isMap(item)) {
        // Inside a list item, a small map of scalars reads best on one line (a tenant's schema object).
        const one = indent.length >= 4 ? flow(item, indent, `${scalar(k)}: `) : undefined;
        return one !== undefined ? [one] : [`${indent}${scalar(k)}:`, ...lines(item, `${indent}  `)];
      }
      if (Array.isArray(item) && item.length > 0) return [`${indent}${scalar(k)}:`, ...lines(item, `${indent}  `)];
      return [`${indent}${scalar(k)}: ${Array.isArray(item) ? '[]' : scalar(item)}`];
    });
  }
  return [`${indent}${scalar(v)}`];
}

export function toYaml(value: Value): string {
  return `${lines(value, '').join('\n')}\n`;
}
