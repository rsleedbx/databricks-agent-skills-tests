// Writes flowthrough.schema.json from shared/ftc/config.ts (run: pnpm run schema). The one committed file is the Python
// package's (lfc_log_silver/flowthrough.schema.json, which flowthrough.plan() validates with); the app's
// flowthrough.schema.json is a link to it. config.test.ts fails when the committed file is out of date.
import { writeFileSync } from 'node:fs';
import { configJsonSchema } from '../shared/ftc/config';

writeFileSync(
  new URL('../../../skills/lfc-log-silver/scripts/lfc_log_silver/flowthrough.schema.json', import.meta.url),
  `${JSON.stringify(configJsonSchema(), null, 2)}\n`
);
