// Stop the app after IDLE_MINUTES with no user activity: code-based Databricks Apps don't scale to zero, and a
// stopped app costs nothing. The browser pings while its tab is visible, so an open, idle tab still counts as idle
// once hidden.
export interface IdleStopper {
  touch(): void;
  check(): Promise<boolean>; // true when it asked the platform to stop the app
  stop(): void;
}

export function idleStopper(opts: {
  minutes: number;
  now?: () => number;
  stopApp: () => Promise<void>;
  log?: (msg: string) => void;
  intervalMs?: number;
}): IdleStopper {
  const now = opts.now ?? Date.now;
  const log = opts.log ?? ((m: string) => console.log(m));
  let last = now();
  let stopping = false;
  const limitMs = opts.minutes * 60_000;

  const self: IdleStopper = {
    touch() {
      last = now();
    },
    async check() {
      if (stopping || limitMs <= 0 || now() - last < limitMs) return false;
      stopping = true;
      log(`idle-stop: no activity for ${opts.minutes} min, stopping the app`);
      try {
        await opts.stopApp();
        return true;
      } catch (e) {
        stopping = false;
        last = now(); // try again after another idle period, not every tick
        log(`idle-stop: stop failed: ${e instanceof Error ? e.message : String(e)}`);
        return false;
      }
    },
    stop() {
      clearInterval(timer);
    },
  };
  const timer = limitMs > 0 ? setInterval(() => void self.check(), opts.intervalMs ?? 30_000) : undefined;
  timer?.unref?.();
  return self;
}
