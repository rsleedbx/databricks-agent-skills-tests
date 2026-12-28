import { useEffect, useState } from 'react';
import {
  Alert,
  AlertDescription,
  AlertTitle,
  Button,
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Textarea,
} from '@databricks/appkit-ui/react';
import type { WizardState } from '../../../shared/ftc/build';
import { stateFromConfig, unmapped } from '../../../shared/ftc/load';
import { api } from './api';
import type { SavedConfig } from './api';
import { initialState } from './state';

export interface Opened {
  state: WizardState;
  path: string;
  yaml: string;
  /** YAML of the fields the wizard can't show; '' when every field maps back. */
  extra: string;
}

/** "Open a saved config": the flowthrough volumes the user can read, and loading one into every step. */
export function OpenSaved({ onOpen }: { onOpen: (o: Opened) => void }) {
  const [saved, setSaved] = useState<SavedConfig[] | null>(null);
  const [pick, setPick] = useState('');
  const [busy, setBusy] = useState(false);
  const [errors, setErrors] = useState<string[]>([]);
  const [extra, setExtra] = useState('');

  useEffect(() => {
    api
      .saved()
      .then(setSaved)
      .catch((e: Error) => setErrors([e.message]));
  }, []);

  const open = () => {
    const s = saved?.find((x) => x.path === pick);
    if (!s) return;
    setBusy(true);
    setErrors([]);
    setExtra('');
    api
      .load(s.catalog, s.schema)
      .then((l) => {
        if (!l.config) {
          setErrors(l.errors.length ? l.errors : ['not a FlowThrough config']);
          return;
        }
        const state = stateFromConfig(l.config, initialState);
        const rest = unmapped(l.config, state);
        setExtra(rest);
        onOpen({ state, path: l.path, yaml: l.yaml, extra: rest });
      })
      .catch((e: Error) => setErrors([e.message]))
      .finally(() => setBusy(false));
  };

  return (
    <div className="space-y-2 border rounded-md p-3">
      <Label htmlFor="saved">Open a saved config</Label>
      {saved && saved.length === 0 && (
        <p className="text-sm text-muted-foreground">
          No saved configs yet: Save on the YAML step writes one to a volume named flowthrough in the destination schema.
        </p>
      )}
      {saved && saved.length > 0 && (
        <div className="flex gap-2 items-center">
          <Select value={pick || undefined} onValueChange={setPick}>
            <SelectTrigger id="saved" aria-label="Saved config" className="w-[36rem]">
              <SelectValue placeholder={`Choose one of ${saved.length} saved configs`} />
            </SelectTrigger>
            <SelectContent>
              {saved.map((s) => (
                <SelectItem key={s.path} value={s.path}>
                  {s.catalog}.{s.schema}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
          <Button variant="outline" disabled={!pick || busy} onClick={open}>
            {busy ? 'Opening' : 'Open'}
          </Button>
        </div>
      )}
      {errors.length > 0 && (
        <Alert variant="destructive">
          <AlertTitle>Can&apos;t open it</AlertTitle>
          <AlertDescription>
            <ul className="list-disc pl-4">
              {errors.map((e) => (
                <li key={e}>{e}</li>
              ))}
            </ul>
          </AlertDescription>
        </Alert>
      )}
      {extra && <ExtraYaml yaml={extra} />}
    </div>
  );
}

/** Fields of a loaded config that no wizard step shows: read-only, so nothing is dropped without the user seeing it. */
export function ExtraYaml({ yaml }: { yaml: string }) {
  return (
    <div className="space-y-1">
      <Alert>
        <AlertDescription>
          These fields of the saved file have no place in the wizard; a new Save writes the wizard&apos;s YAML without
          them.
        </AlertDescription>
      </Alert>
      <Textarea aria-label="Fields not in the wizard" readOnly className="font-mono text-xs h-28" value={yaml} />
    </div>
  );
}
