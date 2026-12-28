import { describe, expect, it } from 'vitest';
import { catalogAccess, schemaNameIssue, suggestSchemaName } from './destination';

describe('destination', () => {
  it('a new schema name: lowercase letters, digits and underscores, not in use', () => {
    expect(schemaNameIssue('robertlee_ftdest_new', ['silver'])).toBeUndefined();
    expect(schemaNameIssue('')).toBe('type a schema name');
    expect(schemaNameIssue('Silver')).toMatch(/lowercase/);
    expect(schemaNameIssue('sales-eu')).toMatch(/lowercase/);
    expect(schemaNameIssue('silver', ['silver'])).toMatch(/already exists/);
    expect(schemaNameIssue('a'.repeat(256))).toMatch(/255/);
  });
  it('suggests flowthrough_<connection>, folded to a valid name', () => {
    expect(suggestSchemaName('robertlee-agsplit-p')).toBe('flowthrough_robertlee_agsplit_p');
    expect(suggestSchemaName('Sales DB (EU)')).toBe('flowthrough_sales_db_eu');
    expect(suggestSchemaName('')).toBe('flowthrough');
    expect(schemaNameIssue(suggestSchemaName('Any--Name!'))).toBeUndefined();
  });
  it('reads the access row: owner, or both grants', () => {
    expect(catalogAccess({ is_owner: '1', can_create: '0', can_use: '0' })).toEqual({ canCreate: true, basis: 'you own the catalog' });
    expect(catalogAccess({ is_owner: '0', can_create: '1', can_use: '1' }).canCreate).toBe(true);
    const no = catalogAccess({ is_owner: '0', can_create: '0', can_use: '1' });
    expect(no.canCreate).toBe(false);
    expect(no.basis).toMatch(/^no CREATE SCHEMA found/);
    expect(catalogAccess(undefined).basis).toMatch(/^no USE CATALOG and CREATE SCHEMA/);
  });
});
