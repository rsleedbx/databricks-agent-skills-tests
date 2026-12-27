-- Catalogs and schemas the signed-in user can see, for the destination step.
SELECT catalog_name, schema_name
FROM system.information_schema.schemata
WHERE schema_name <> 'information_schema'
ORDER BY catalog_name, schema_name
LIMIT 5000
