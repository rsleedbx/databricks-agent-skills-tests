// SQL for Save and Open (the saved file's path is shared/ftc/saved.ts). Names are checked before they reach SQL.

export { VOLUME, CONFIG_FILE, checkCatalog, checkSchema, qualified, volumeDir, configPath, backupName } from '../shared/ftc/saved';

export const SCHEMA_COMMENT =
  'FlowThrough silver schema: one silver table a source table (all tenants together) and FlowThrough state; made by the ft-config app on Save.';
export const VOLUME_COMMENT =
  'FlowThrough config: flowthrough.yaml (the config the ft-config app saved; earlier ones as flowthrough.<UTC time>.yaml), read by flowthrough_plan.plan().';

export const CREATE_SCHEMA_SQL = `CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:schema) COMMENT '${SCHEMA_COMMENT}'`;
export const CREATE_VOLUME_SQL = `CREATE VOLUME IF NOT EXISTS IDENTIFIER(:volume) COMMENT '${VOLUME_COMMENT}'`;

/** The flowthrough volumes the signed-in user can see: information_schema lists only those they have a privilege on. */
export const SAVED_CONFIGS_SQL =
  "SELECT volume_catalog, volume_schema, last_altered FROM system.information_schema.volumes WHERE volume_name = 'flowthrough' ORDER BY last_altered DESC LIMIT 500";

/** Whether the user can create a schema in a catalog: the same rules as flowthrough_plan.CATALOG_ACCESS_SQL. */
export const CATALOG_ACCESS_SQL =
  'SELECT (SELECT count(*) FROM system.information_schema.catalogs WHERE catalog_name = :cat AND ' +
  '(catalog_owner = current_user() OR is_account_group_member(catalog_owner))) AS is_owner, ' +
  '(SELECT count(*) FROM system.information_schema.catalog_privileges WHERE catalog_name = :cat AND ' +
  "replace(privilege_type, '_', ' ') IN ('CREATE SCHEMA', 'ALL PRIVILEGES') AND " +
  '(grantee = current_user() OR is_account_group_member(grantee))) AS can_create, ' +
  '(SELECT count(*) FROM system.information_schema.catalog_privileges WHERE catalog_name = :cat AND ' +
  "replace(privilege_type, '_', ' ') IN ('USE CATALOG', 'ALL PRIVILEGES') AND " +
  '(grantee = current_user() OR is_account_group_member(grantee))) AS can_use';
