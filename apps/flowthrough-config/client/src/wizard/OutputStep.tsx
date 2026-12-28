import { useState } from 'react';
import { Alert, AlertDescription, AlertTitle, Button, Label, Textarea } from '@databricks/appkit-ui/react';
import { buildConfig, configYaml, starterNotebook } from '../../../shared/ftc/build';
import type { WizardState } from '../../../shared/ftc/build';
import { configErrors } from '../../../shared/ftc/config';

function download(name: string, text: string) {
  const url = URL.createObjectURL(new Blob([text], { type: 'text/yaml' }));
  const a = document.createElement('a');
  a.href = url;
  a.download = name;
  a.click();
  URL.revokeObjectURL(url);
}

function CopyButton({ text, label }: { text: string; label: string }) {
  const [done, setDone] = useState(false);
  return (
    <Button
      variant="outline"
      onClick={() =>
        void navigator.clipboard.writeText(text).then(() => {
          setDone(true);
          setTimeout(() => setDone(false), 1500);
        })
      }
    >
      {done ? 'Copied' : label}
    </Button>
  );
}

export function OutputStep({ state }: { state: WizardState }) {
  const config = buildConfig(state);
  const errors = configErrors(config);
  const yaml = configYaml(config);
  const notebook = starterNotebook(yaml);

  return (
    <div className="space-y-4">
      {errors.length > 0 ? (
        <Alert variant="destructive">
          <AlertTitle>Not valid yet</AlertTitle>
          <AlertDescription>
            <ul className="list-disc pl-4">
              {errors.map((e) => (
                <li key={e}>{e}</li>
              ))}
            </ul>
          </AlertDescription>
        </Alert>
      ) : (
        <Alert>
          <AlertTitle>Valid FlowThrough config</AlertTitle>
          <AlertDescription>Checked against flowthrough.schema.json (v0).</AlertDescription>
        </Alert>
      )}
      <div className="space-y-2">
        <Label htmlFor="yaml">flowthrough.yaml</Label>
        <Textarea id="yaml" readOnly className="font-mono text-xs h-80" value={yaml} />
        <div className="flex gap-2">
          <CopyButton text={yaml} label="Copy YAML" />
          <Button variant="outline" onClick={() => download('flowthrough.yaml', yaml)}>
            Download YAML
          </Button>
        </div>
      </div>
      <div className="space-y-2">
        <Label htmlFor="nb">Starter notebook</Label>
        <Textarea id="nb" readOnly className="font-mono text-xs h-48" value={notebook} />
        <CopyButton text={notebook} label="Copy notebook" />
        <p className="text-xs text-muted-foreground">
          Two cells: paste the part above &quot;# ---- new cell ----&quot; into the first cell and the rest into the
          second. plan() checks the source and prints what it would create; deploy (apply) is internal for now.
        </p>
      </div>
    </div>
  );
}
