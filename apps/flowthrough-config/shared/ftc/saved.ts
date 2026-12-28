// Where a FlowThrough config is saved: the volume `flowthrough` in the silver schema, created (with the schema) by the
// signed-in user on Save. Names are checked before they reach SQL or a file path. The same path as
// skills/lfc-log-silver's flowthrough_run.config_path (the run notebook's side).
export const VOLUME = 'flowthrough';
export const CONFIG_FILE = 'flowthrough.yaml';

const CATALOG_NAME = /^[A-Za-z0-9_][A-Za-z0-9_-]{0,254}$/;

export function checkCatalog(name: string): string {
  if (!CATALOG_NAME.test(name)) throw new Error(`unsupported catalog name: ${name}`);
  return name;
}

/** A schema to save into or read from (a new name's own rules are checked in the wizard and by plan()). */
export function checkSchema(name: string): string {
  if (!CATALOG_NAME.test(name)) throw new Error(`unsupported schema name: ${name}`);
  return name;
}

/** `catalog`.`schema`[.`volume`], for IDENTIFIER(:name) (names already checked: no backticks in them). */
export const qualified = (...parts: string[]) => parts.map((p) => `\`${p}\``).join('.');

export const volumeDir = (catalog: string, schema: string) =>
  `/Volumes/${checkCatalog(catalog)}/${checkSchema(schema)}/${VOLUME}`;
export const configPath = (catalog: string, schema: string) => `${volumeDir(catalog, schema)}/${CONFIG_FILE}`;

/** flowthrough.<UTC yyyymmddThhmmssZ>.yaml: the name the previous config is kept under when a new one is saved. */
export function backupName(at: Date): string {
  const t = at.toISOString().replace(/[-:]/g, '').replace(/\.\d+Z$/, 'Z');
  return `flowthrough.${t}.yaml`;
}
