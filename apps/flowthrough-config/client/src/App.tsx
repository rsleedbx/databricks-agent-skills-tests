import { useEffect, useState } from 'react';
import { Badge, Button, Card, CardContent, CardHeader, CardTitle } from '@databricks/appkit-ui/react';
import type { WizardState } from '../../shared/ftc/build';
import { api } from './wizard/api';
import type { AppConfig } from './wizard/api';
import { initialState } from './wizard/state';
import { SourceStep } from './wizard/SourceStep';
import { TablesStep } from './wizard/TablesStep';
import { DestinationStep } from './wizard/DestinationStep';
import { OptionsStep } from './wizard/OptionsStep';
import { EstimateStep } from './wizard/EstimateStep';
import { OutputStep } from './wizard/OutputStep';

const STEPS = ['Source', 'Tables', 'Destination', 'FlowThrough options', 'Estimate', 'YAML'] as const;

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
    name === 'Estimate';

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
            <Button key={s} size="sm" variant={i === step ? 'default' : 'ghost'} onClick={() => setStep(i)} disabled={i > step + 1}>
              {i + 1}. {s}
            </Button>
          ))}
        </nav>
        <Card>
          <CardHeader>
            <CardTitle>{name}</CardTitle>
          </CardHeader>
          <CardContent>
            {name === 'Source' && <SourceStep state={state} patch={patch} />}
            {name === 'Tables' && <TablesStep key={state.connection} state={state} patch={patch} />}
            {name === 'Destination' && <DestinationStep state={state} patch={patch} />}
            {name === 'FlowThrough options' && <OptionsStep state={state} patch={patch} />}
            {name === 'Estimate' && <EstimateStep state={state} />}
            {name === 'YAML' && <OutputStep state={state} />}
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
