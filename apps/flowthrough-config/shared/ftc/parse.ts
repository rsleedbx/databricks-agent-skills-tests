// A saved flowthrough.yaml (written by the app, or by hand) -> a validated config, or the reasons it isn't one.
import { parse } from 'yaml';
import { configErrors, flowthroughConfig } from './config';
import type { FlowthroughConfig } from './config';

export interface ParsedConfig {
  config?: FlowthroughConfig;
  errors: string[];
}

export function parseConfigYaml(text: string): ParsedConfig {
  let value: unknown;
  try {
    value = parse(text);
  } catch (e) {
    return { errors: [`YAML: ${e instanceof Error ? e.message.split('\n')[0] : String(e)}`] };
  }
  const errors = configErrors(value);
  if (errors.length) return { errors };
  const r = flowthroughConfig.safeParse(value);
  return r.success ? { config: r.data, errors: [] } : { errors: ['not a FlowThrough config'] };
}
