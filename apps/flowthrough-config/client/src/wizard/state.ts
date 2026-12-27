import type { WizardState } from '../../../shared/ftc/build';
import type { FlowthroughConfig } from '../../../shared/ftc/config';

export type SourceType = FlowthroughConfig['source']['type'];

/** UC connection type -> FlowThrough source type; JDBC connections are picked by the user. */
export function sourceTypeOf(connectionType: string): SourceType | undefined {
  const m: Record<string, SourceType> = { SQLSERVER: 'sqlserver', POSTGRESQL: 'postgresql', MYSQL: 'mysql', ORACLE: 'oracle' };
  return m[connectionType];
}

export const initialState: WizardState = {
  sourceType: 'sqlserver',
  connection: '',
  database: '',
  schemas: [],
  tables: [],
  capture: 'ct',
  readFrom: 'primary',
  snapshot: 'qbc',
  route: 'gateway',
  tablesPerGateway: undefined,
  catalog: '',
  schema: '',
  history: true,
  roundMinutes: 10,
  bulkMethod: 'merge_round',
  hotTables: [],
  flowsPerPipeline: 10,
  targetFreshness: undefined,
  maxDbuPerHour: undefined,
};

export type Patch = (p: Partial<WizardState>) => void;
