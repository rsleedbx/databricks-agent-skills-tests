import { useEffect, useState } from 'react';
import { Badge, Button, Card, CardContent, CardHeader, CardTitle } from '@databricks/appkit-ui/react';
import { buildConfig, configYaml } from '../../shared/ftc/build';
import type { WizardState } from '../../shared/ftc/build';
import { api } from './wizard/api';
import type { AppConfig } from './wizard/api';
import { initialState } from './wizard/state';
import { SourceStep } from './wizard/SourceStep';
import { TablesStep } from './wizard/TablesStep';
import { DestinationStep } from './wizard/DestinationStep';
import { OptionsStep } from './wizard/OptionsStep';
import { EstimateStep } from './wizard/EstimateStep';
import { GatewaysStep } from './wizard/GatewaysStep';
import { TestStep } from './wizard/TestStep';
import { OutputStep } from './wizard/OutputStep';
import type { SavedFile } from './wizard/OutputStep';
import { OpenSaved } from './wizard/OpenSaved';

const STEPS = ['Source', 'Tables', 'Destination', 'FlowThrough options', 'Gateways', 'Estimate', 'Test', 'YAML'] as const;

// Keep the app awake only while someone is looking at it (the server stops itself after IDLE_MINUTES).
function useHeartbeat() {
  useEffect(() => {
    const beat = () => {
      if (document.visibilityState === 'visible') void api.ping();
    };
    beat();
    const t = setInterval(beat, 60_000);
    document.addEventListener('visibilitychange', beat);
    return () => {
      clearInterval(t);
      document.removeEventListener('visibilitychange', beat);
    };
  }, []);
}

function App() {
  useHeartbeat();
  const [step, setStep] = useState(0);
  const [state, setState] = useState<WizardState>(initialState);
  const [cfg, setCfg] = useState<AppConfig | null>(null);
  const patch = (p: Partial<WizardState>) => setState((s) => ({ ...s, ...p }));
  const [saved, setSaved] = useState<SavedFile | null>(null);
  const [extra, setExtra] = useState('');
  const [opened, setOpened] = useState(0);

  useEffect(() => {
    api.config().then(setCfg).catch(() => setCfg(null));
  }, []);

  const steps = cfg && !cfg.estimateTable ? STEPS.filter((s) => s !== 'Estimate') : STEPS;
  const name = steps[step];
  const canNext =
    (name === 'Source' && !!state.connection) ||
    (name === 'Tables' && state.schemas.length > 0 && (state.tables === '*' || state.tables.length > 0)) ||
    (name === 'Destination' && !!state.catalog && !!state.schema) ||
    name === 'FlowThrough options' ||
    name === 'Gateways' ||
    name === 'Estimate' ||
    name === 'Test';

  return (
    <div className="min-h-screen bg-background">
      <header className="border-b px-6 py-3 flex items-center gap-3">
        <h1 className="text-lg font-semibold">FlowThrough config</h1>
        <Badge variant="outline">demo</Badge>
        <span className="text-sm text-muted-foreground">
          A Lakeflow Connect-style wizard that writes a FlowThrough YAML and a starter notebook
        </span>
      </header>
      <main className="p-6 max-w-6xl mx-auto space-y-4">
        <nav className="flex flex-wrap gap-2" aria-label="steps">
          {steps.map((s, i) => (
            <Button key={s} size="sm" variant={i === step ? 'default' : 'ghost'} onClick={() => setStep(i)} disabled={i > step + 1 && !opened}>
              {i + 1}. {s}
            </Button>
          ))}
        </nav>
        <Card>
          <CardHeader>
            <CardTitle>{name}</CardTitle>
          </CardHeader>
          <CardContent>
            {name === 'Source' && (
              <div className="space-y-4">
                <OpenSaved
                  onOpen={(o) => {
                    setState(o.state);
                    // the wizard's own YAML of what was opened, so a file written by hand doesn't read as "unsaved changes"
                    setSaved({ path: o.path, yaml: o.extra ? o.yaml : configYaml(buildConfig(o.state)) });
                    setExtra(o.extra);
                    setOpened((n) => n + 1);
                  }}
                />
                <SourceStep state={state} patch={patch} />
              </div>
            )}
            {name === 'Tables' && <TablesStep key={`${state.connection}:${opened}`} state={state} patch={patch} />}
            {name === 'Destination' && <DestinationStep state={state} patch={patch} />}
            {name === 'FlowThrough options' && <OptionsStep state={state} patch={patch} />}
            {name === 'Gateways' && <GatewaysStep state={state} patch={patch} />}
            {name === 'Estimate' && <EstimateStep state={state} />}
            {name === 'Test' && <TestStep key={opened} state={state} patch={patch} />}
            {name === 'YAML' && <OutputStep state={state} saved={saved} extra={extra} onSaved={setSaved} />}
          </CardContent>
        </Card>
        <div className="flex gap-2">
          <Button variant="outline" disabled={step === 0} onClick={() => setStep(step - 1)}>
            Back
          </Button>
          {step < steps.length - 1 && (
            <Button disabled={!canNext} onClick={() => setStep(step + 1)}>
              Next
            </Button>
          )}
        </div>
        {cfg && cfg.idleMinutes > 0 && (
          <p className="text-xs text-muted-foreground">
            This app stops itself after {cfg.idleMinutes} minutes with no open tab, so it costs nothing while unused.
            Start it again from the Apps page or with databricks apps start {cfg.appName || 'ft-config'}.
          </p>
        )}
      </main>
    </div>
  );
}

export default App;
