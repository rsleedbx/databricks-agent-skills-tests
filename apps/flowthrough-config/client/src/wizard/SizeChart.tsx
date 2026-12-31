import { useRef, useState } from 'react';
import { Button, Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@databricks/appkit-ui/react';
import { maxTenantsWithin, roundTimes } from '../../../shared/ftc/estimate';
import type { Coefficients, SizeChoice, WarehouseSize } from '../../../shared/ftc/estimate';

// Steady round seconds by tenants, one line a measured warehouse size (its fit: fixed + per tenant x N), with the round
// interval and the margin line, so the recommendation can be read off the chart. Inline SVG: the chart needs reference
// lines, a marker and one emphasized series, which the AppKit query charts don't take.

const W = 720;
const H = 320;
const PAD = { left: 52, right: 92, top: 24, bottom: 40 };
const PW = W - PAD.left - PAD.right;
const PH = H - PAD.top - PAD.bottom;

// A size's color slot is fixed by the size, never by the recommendation or by which sizes are measured.
const SLOT: Record<WarehouseSize, number> = { '2xs': 1, xs: 2, s: 3, m: 4, l: 5 };

/** Round-number ticks from 0 to at least max. */
function ticks(max: number, count = 5): { step: number; top: number; values: number[] } {
  const raw = max / count;
  const mag = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 2.5, 5, 10].map((m) => m * mag).find((s) => s >= raw) ?? 10 * mag;
  const top = Math.ceil(max / step) * step;
  return { step, top, values: Array.from({ length: Math.round(top / step) + 1 }, (_, i) => i * step) };
}

const roundAt = (c: Coefficients, size: WarehouseSize, n: number) => {
  const t = roundTimes(c, size, n);
  return t.landing !== null && t.silver !== null ? t.landing + t.silver : null;
};

/** Labels' y positions pushed apart to at least gap px, kept in order. */
function spread(ys: number[], gap: number): number[] {
  const order = ys.map((y, i) => ({ y, i })).sort((a, b) => a.y - b.y);
  for (let j = 1; j < order.length; j++) order[j].y = Math.max(order[j].y, order[j - 1].y + gap);
  const out = [...ys];
  order.forEach(({ y, i }) => (out[i] = y));
  return out;
}

export function SizeChart({
  coef,
  choice,
  tenants,
  roundMinutes,
  note,
}: {
  coef: Coefficients;
  choice: SizeChoice;
  tenants: number;
  roundMinutes: number;
  note: string;
}) {
  const [hover, setHover] = useState<number | null>(null);
  const [asTable, setAsTable] = useState(false);
  const svgRef = useRef<SVGSVGElement>(null);

  const measured = choice.sizes.filter((s) => s.round !== null);
  if (measured.length === 0) return null;

  const intervalS = roundMinutes * 60;
  const pct = Math.round(choice.margin * 100);
  const xMaxRaw = Math.max(tenants * 1.5, 1200);
  const xt = ticks(xMaxRaw);
  // Up to 1.5x the round: the part of each line that decides the recommendation; a line leaves the top past it.
  const yt = ticks(intervalS * 1.5);
  const x = (n: number) => PAD.left + (n / xt.top) * PW;
  const y = (s: number) => PAD.top + PH - (Math.min(s, yt.top) / yt.top) * PH;

  const lines = measured.map((s) => {
    const r0 = roundAt(coef, s.size, 0) ?? 0;
    const r1 = roundAt(coef, s.size, xt.top) ?? 0;
    // Clip at the top of the plot: the line ends where it leaves it.
    const nEnd = r1 > yt.top && r1 !== r0 ? ((yt.top - r0) / (r1 - r0)) * xt.top : xt.top;
    const yEnd = Math.min(r1, yt.top);
    return { ...s, r0, nEnd, yEnd, crossN: maxTenantsWithin(coef, s.size, choice.limitS) };
  });
  const labelY = spread(
    lines.map((l) => y(l.yEnd)),
    14
  );

  const onMove = (e: React.PointerEvent<SVGRectElement>) => {
    const svg = svgRef.current;
    if (!svg) return;
    const box = svg.getBoundingClientRect();
    const px = ((e.clientX - box.left) / box.width) * W;
    const step = xt.step / 10;
    setHover(Math.max(0, Math.min(xt.top, Math.round((((px - PAD.left) / PW) * xt.top) / step) * step)));
  };

  const fmtS = (v: number) => `${Math.round(v)} s`;
  const state = (v: number) =>
    v <= choice.limitS ? `within ${pct}%` : v <= intervalS ? `over ${pct}%` : 'over the round';

  return (
    <div className="ftc-viz space-y-2">
      <div className="flex items-center justify-between gap-2">
        <div className="text-sm font-medium">Steady round by tenants, each warehouse size</div>
        <Button variant="outline" size="sm" onClick={() => setAsTable((v) => !v)}>
          {asTable ? 'Show chart' : 'Show as table'}
        </Button>
      </div>
      <ul className="flex flex-wrap gap-4 text-xs" aria-label="Legend">
        {lines.map((l) => (
          <li key={l.size} className="flex items-center gap-1.5">
            <svg width="18" height="8" aria-hidden="true">
              <line
                x1="1"
                y1="4"
                x2="17"
                y2="4"
                stroke={`var(--ftc-series-${SLOT[l.size]})`}
                strokeWidth={l.size === choice.size ? 3 : 2}
                opacity={l.size === choice.size ? 1 : 0.5}
              />
            </svg>
            {l.label}
            {l.size === choice.size ? (choice.fits ? ' (recommended)' : ' (closest)') : ''}
          </li>
        ))}
      </ul>
      {asTable ? (
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>Size</TableHead>
              <TableHead className="text-right">Round at {tenants.toLocaleString()} tenants</TableHead>
              <TableHead>Within {pct}% of the round</TableHead>
              <TableHead className="text-right">Most tenants within {pct}%</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {lines.map((l) => (
              <TableRow key={l.size}>
                <TableCell>{l.label}</TableCell>
                <TableCell className="text-right font-mono">{l.round === null ? '' : fmtS(l.round)}</TableCell>
                <TableCell>{l.fits ? 'yes' : 'no'}</TableCell>
                <TableCell className="text-right font-mono">
                  {l.crossN === null ? '' : l.crossN.toLocaleString()}
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      ) : (
        <div className="relative">
          <svg
            ref={svgRef}
            viewBox={`0 0 ${W} ${H}`}
            className="h-auto w-full"
            role="img"
            aria-label={`Steady round seconds by tenants for ${lines.map((l) => l.label).join(', ')}; the round is ${intervalS} s and ${pct}% of it ${Math.round(choice.limitS)} s`}
          >
            {yt.values.map((v) => (
              <g key={`y${v}`}>
                <line x1={PAD.left} x2={PAD.left + PW} y1={y(v)} y2={y(v)} stroke="var(--ftc-grid)" strokeWidth="1" />
                <text x={PAD.left - 8} y={y(v)} dy="0.32em" textAnchor="end" className="ftc-axis">
                  {v}
                </text>
              </g>
            ))}
            {xt.values.map((v) => (
              <text key={`x${v}`} x={x(v)} y={PAD.top + PH + 16} textAnchor="middle" className="ftc-axis">
                {v.toLocaleString()}
              </text>
            ))}
            <text x={PAD.left + PW / 2} y={H - 4} textAnchor="middle" className="ftc-axis">
              tenants
            </text>
            <text
              x={12}
              y={PAD.top + PH / 2}
              textAnchor="middle"
              className="ftc-axis"
              transform={`rotate(-90 12 ${PAD.top + PH / 2})`}
            >
              seconds a round
            </text>

            {/* the tenant marker under the reference labels: a label's halo keeps it readable */}
            <line
              x1={x(tenants)}
              x2={x(tenants)}
              y1={PAD.top}
              y2={PAD.top + PH}
              stroke="var(--ftc-marker)"
              strokeWidth="1.5"
            />
            <line
              x1={PAD.left}
              x2={PAD.left + PW}
              y1={y(intervalS)}
              y2={y(intervalS)}
              stroke="var(--ftc-ref)"
              strokeWidth="1.5"
            />
            <text x={PAD.left + 6} y={y(intervalS) - 5} className="ftc-label">
              {roundMinutes}-min round ({intervalS} s)
            </text>
            <line
              x1={PAD.left}
              x2={PAD.left + PW}
              y1={y(choice.limitS)}
              y2={y(choice.limitS)}
              stroke="var(--ftc-ref)"
              strokeWidth="1.5"
              strokeDasharray="6 4"
            />
            <text x={PAD.left + 6} y={y(choice.limitS) - 5} className="ftc-label">
              {pct}% of the round ({Math.round(choice.limitS)} s)
            </text>

            {lines.map((l, i) => {
              const strong = l.size === choice.size;
              return (
                <g key={l.size} opacity={strong ? 1 : 0.5}>
                  <line
                    x1={x(0)}
                    y1={y(l.r0)}
                    x2={x(l.nEnd)}
                    y2={y(l.yEnd)}
                    stroke={`var(--ftc-series-${SLOT[l.size]})`}
                    strokeWidth={strong ? 3 : 2}
                    strokeLinecap="round"
                  />
                  {l.crossN !== null && l.crossN <= xt.top ? (
                    <circle
                      cx={x(l.crossN)}
                      cy={y(choice.limitS)}
                      r="4.5"
                      fill={`var(--ftc-series-${SLOT[l.size]})`}
                      stroke="var(--ftc-surface)"
                      strokeWidth="2"
                    />
                  ) : null}
                  <line
                    x1={PAD.left + PW + 6}
                    x2={PAD.left + PW + 16}
                    y1={labelY[i]}
                    y2={labelY[i]}
                    stroke={`var(--ftc-series-${SLOT[l.size]})`}
                    strokeWidth="2"
                  />
                  <text
                    x={PAD.left + PW + 20}
                    y={labelY[i]}
                    dy="0.32em"
                    className={strong ? 'ftc-label ftc-strong' : 'ftc-label'}
                  >
                    {l.label}
                  </text>
                </g>
              );
            })}

            <text x={x(tenants)} y={PAD.top - 8} textAnchor="middle" className="ftc-label ftc-strong">
              {tenants.toLocaleString()} tenants
            </text>

            {hover !== null ? (
              <line
                x1={x(hover)}
                x2={x(hover)}
                y1={PAD.top}
                y2={PAD.top + PH}
                stroke="var(--ftc-ref)"
                strokeWidth="1"
              />
            ) : null}
            <rect
              x={PAD.left}
              y={PAD.top}
              width={PW}
              height={PH}
              fill="transparent"
              onPointerMove={onMove}
              onPointerLeave={() => setHover(null)}
            />
          </svg>
          {hover !== null ? (
            <div
              className="pointer-events-none absolute top-2 rounded-md border bg-popover px-3 py-2 text-xs text-popover-foreground shadow-sm"
              style={
                x(hover) > W / 2
                  ? { right: `${((W - x(hover)) / W) * 100 + 2}%` }
                  : { left: `${(x(hover) / W) * 100 + 2}%` }
              }
            >
              <div className="mb-1 font-medium">{hover.toLocaleString()} tenants</div>
              {lines.map((l) => {
                const v = roundAt(coef, l.size, hover);
                return v === null ? null : (
                  <div key={l.size} className="flex items-center gap-2">
                    <svg width="12" height="6" aria-hidden="true">
                      <line x1="0" y1="3" x2="12" y2="3" stroke={`var(--ftc-series-${SLOT[l.size]})`} strokeWidth="2" />
                    </svg>
                    <span className="w-16">{l.label}</span>
                    <span className="w-12 text-right font-mono">{fmtS(v)}</span>
                    <span className="text-muted-foreground">{state(v)}</span>
                  </div>
                );
              })}
            </div>
          ) : null}
        </div>
      )}
      <p className="text-xs text-muted-foreground">
        A size is recommended when its steady round at your tenant count stays under the dashed line; a dot marks where
        each line crosses it. Lines are fits through synthetic test runs ({note}); warm rounds run 15-20% above steady
        ones, and the smaller sizes may read slow.
      </p>
    </div>
  );
}
