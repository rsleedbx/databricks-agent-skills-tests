// Writes flowthrough.schema.json from shared/ftc/config.ts (run: pnpm run schema). config.test.ts fails when the
// committed file is out of date.
import { writeFileSync } from 'node:fs';
import { configJsonSchema } from '../shared/ftc/config';

writeFileSync(new URL('../flowthrough.schema.json', import.meta.url), `${JSON.stringify(configJsonSchema(), null, 2)}\n`);
