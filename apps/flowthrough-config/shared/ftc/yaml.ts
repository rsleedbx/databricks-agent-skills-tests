// A small YAML writer for the config's shape (nested maps, lists of scalars, scalars), so the app needs no YAML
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

function lines(v: Value, indent: string): string[] {
  if (Array.isArray(v)) {
    if (v.length === 0) return [`${indent}[]`];
    return v.flatMap((item) =>
      isMap(item) || Array.isArray(item)
        ? [`${indent}-`, ...lines(item, `${indent}  `)]
        : [`${indent}- ${scalar(item)}`],
    );
  }
  if (isMap(v)) {
    return Object.entries(v).flatMap(([k, item]) => {
      if (item === undefined) return [];
      if (Array.isArray(item) && item.length > 0 && item.every((x) => !isMap(x) && !Array.isArray(x)) && item.length <= 8) {
        return [`${indent}${scalar(k)}: [${item.map((x) => scalar(x as Scalar)).join(', ')}]`];
      }
      if (isMap(item) || (Array.isArray(item) && item.length > 0)) return [`${indent}${scalar(k)}:`, ...lines(item, `${indent}  `)];
      return [`${indent}${scalar(k)}: ${Array.isArray(item) ? '[]' : scalar(item)}`];
    });
  }
  return [`${indent}${scalar(v)}`];
}

export function toYaml(value: Value): string {
  return `${lines(value, '').join('\n')}\n`;
}
