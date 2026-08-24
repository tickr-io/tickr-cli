import { useEffect, useMemo, useState } from 'react';
import { useNavigate } from 'react-router-dom';
import { Radio, Clock, Diamond, Braces, Repeat, Hash } from 'lucide-react';
import { Card, CardContent, CardHeader, CardTitle, CardDescription } from '@/components/ui/card';
import {
  buildInstanceGraphModel,
  type LiveGateBadge,
  type LiveEdgeView,
  type PatchMarkerView,
} from '@/lib/instanceGraph';
import {
  buildVersionHistory,
  computeDelta,
  currentVersion,
  type VersionDelta,
  type VersionEntry,
} from '@/lib/patchHistory';
import { InstanceVersionBaseline, PatchMarker } from '@/components/PatchMarker';
import { patchMarkerAccessibleLabel } from '@/lib/patchMarker';
import { bezier, computeGraphLayout, gateChipBox, loopArc, type RingLayout } from '@/lib/graphLayout';
import { formatRoutingValue } from '@/lib/predicateBranches';
import {
  GATE_STATE_TOKEN,
  STATE_LABEL,
  STATE_TOKEN,
  TOKEN_VAR,
  normalizeState,
  semanticTokenForState,
  resolvedGateState,
  type CanonicalState,
  type ResolvedGateState,
} from '@/api/normalize';
import type { InstanceSnapshot } from '@/api/client';

const cx = (...a: (string | false | null | undefined)[]) => a.filter(Boolean).join(' ');

const hsl = (v: string) => `hsl(${v})`;

// The reserved loop routing variable. DC-0018: a ring draws its control at the
// center node, not on the producer's badge or as a `continue` chip on every arc.
const LOOP_CONTROL = 'loop_control';

/** A ghost node's outcome hue comes from its ground kind, not an attempt state
 * (nothing ran). Map the projected `ground` string onto the shared canonical
 * state so the ghost reads in its ground-kind colour (DC-0001) — split out from
 * the neutral never-reached node — while a distinct fill (below) marks it as
 * grounded-without-run rather than a genuine completion. */
const GHOST_GROUND_STATE: Record<string, CanonicalState> = {
  success: 'completed',
  failed: 'failed',
  cancelled: 'cancelled',
};

function ghostCanonicalState(ground: string | undefined): CanonicalState | undefined {
  return ground ? GHOST_GROUND_STATE[ground] : undefined;
}

/** Whether a node carries a state fill. The fill is a **full-node wash**, never a
 * partial extent: hue = state (DC-0001) tells the whole story, and a fractional
 * fill would read as a fake progress bar for a categorical state (DC-0004 rejects
 * "fake %"). Running-ness is carried by motion, not by fill amount. Neutral states
 * (pending/queued/skipped/unknown) and never-minted stay unfilled, on purpose. */
function hasStateFill(state: string | undefined): boolean {
  if (!state) return false;
  switch (normalizeState(state)) {
    case 'scheduled':
    case 'in_progress':
    case 'parked':
    case 'completed':
    case 'failed':
    case 'cancelled':
    case 'killed':
    case 'timed_out':
      return true;
    default:
      return false;
  }
}

// The two legend axes read the same tables as the nodes, so a legend swatch
// can never disagree with the node it explains.
const TASK_LEGEND: CanonicalState[] = [
  'scheduled',
  'in_progress',
  'parked',
  'completed',
  'failed',
  'cancelled',
];
const GATE_LEGEND: { state: ResolvedGateState; label: string }[] = [
  { state: 'dispatched', label: 'Dispatched' },
  { state: 'satisfied', label: 'Satisfied' },
  { state: 'rejected', label: 'Rejected' },
  { state: 'cancelled', label: 'Cancelled' },
];

function fmtElapsed(ms: number): string {
  const sec = Math.max(0, Math.floor(ms / 1000));
  if (sec < 60) return `${sec}s`;
  const m = Math.floor(sec / 60);
  return m < 60 ? `${m}m ${sec % 60}s` : `${Math.floor(m / 60)}h ${m % 60}m`;
}

/** Gate chip with live state, on the same fill grammar as the nodes: a resolved
 * gate fills its pill from the shared gate-state→token table — solid once
 * satisfied/rejected/cancelled, a lighter partial tint while merely dispatched
 * (all sources grounded-success, run parked on it) plus a loud pulse. An idle
 * gate keeps its bare kind hue with no fill. The label carries the state word so
 * Rejected and Cancelled (same red token) read distinctly. */
function LiveGateChip({ gate }: { gate: LiveGateBadge }) {
  const Icon = gate.kind === 'signal' ? Radio : gate.kind === 'timer' ? Clock : Diamond;
  const st = gate.state?.toLowerCase();
  const resolved = gate.state ? resolvedGateState(gate.state) : null;
  const tokVar = resolved ? TOKEN_VAR[GATE_STATE_TOKEN[resolved]] : undefined;
  const solidGate = resolved != null && resolved !== 'dispatched';
  const style = tokVar
    ? {
        borderColor: hsl(tokVar),
        color: hsl(tokVar),
        background: `hsl(${tokVar} / ${solidGate ? '.2' : '.12'})`,
      }
    : undefined;
  return (
    <span
      className={cx(
        'hg-gate',
        `hg-gate-${gate.kind}`,
        gate.animated && resolved === 'dispatched' && 'hg-gate-dispatched',
      )}
      data-gate-kind={gate.kind}
      data-gate-state={gate.state}
      style={style}
      title={gate.state ? `${gate.label} — ${gate.state}` : gate.label}
    >
      <Icon size={13} aria-hidden />
      <span className="hg-gate-label">
        {gate.label}
        {st && st !== 'idle' ? ` · ${st}` : ''}
      </span>
    </span>
  );
}

/** Compact wall-clock (local HH:MM) for a timeline pill; the full timestamp
 * rides the pill's title so nothing is lost. */
function fmtClock(iso: string | undefined): string {
  if (!iso) return '';
  const d = new Date(iso);
  return Number.isNaN(d.getTime())
    ? ''
    : d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
}

/**
 * The patch-history timeline — the evolution navigator: a discrete, labelled
 * row of Instance versions (pristine baseline first, then one pill per applied
 * patch). Each pill names the operation, provenance, and time; selecting one
 * drives the graph (its stored snapshot + delta) and the code tab (the shared
 * selected version). A `null` selection means "live" — the current version with
 * no delta wash. Only rendered when there is history to navigate.
 */
function PatchHistoryTimeline({
  history,
  current,
  selected,
  onSelect,
  onActivatePatch,
}: {
  history: VersionEntry[];
  current: number;
  selected: number | null;
  onSelect: (v: number | null) => void;
  onActivatePatch: (v: number) => void;
}) {
  return (
    <div className="hg-timeline" role="group" aria-label="Patch history">
      {history.map((entry, index) => {
        const active =
          selected === entry.version || (selected === null && entry.version === current);
        const accessibleLabel = entry.pristine
          ? 'Pristine Instance version v0 baseline'
          : patchMarkerAccessibleLabel({
              resultingVersion: entry.version,
              provenance: entry.provenance ?? 'unknown',
              appliedAt: entry.appliedAt ?? 'unavailable',
              reason: entry.reason,
              affectedRegionCount: entry.affectedRegionCount,
            });
        return (
          <div key={entry.version} className="hg-tl-seg">
            {index > 0 && <span className="hg-tl-arrow" aria-hidden>→</span>}
            <button
              type="button"
              data-tl-version={entry.version}
              data-active={active ? 'true' : undefined}
              aria-label={accessibleLabel}
              aria-pressed={active}
              onClick={() =>
                entry.pristine
                  ? onSelect(active ? null : entry.version)
                  : onActivatePatch(entry.version)
              }
              className={cx(
                'hg-tl-pill',
                active && 'is-active',
                entry.pristine && 'is-pristine',
              )}
              title={accessibleLabel}
            >
              <span className="hg-tl-ver">
                {entry.pristine ? (
                  <InstanceVersionBaseline />
                ) : (
                  <PatchMarker version={entry.version} />
                )}
                {entry.version === current && <span className="hg-tl-tip">live</span>}
              </span>
              <span className="hg-tl-op">{entry.operation}</span>
              {!entry.pristine && (
                <span className="hg-tl-meta">
                  {entry.provenance && (
                    <span className={cx('hg-tl-prov', `is-${entry.provenance}`)}>
                      {entry.provenance}
                    </span>
                  )}
                  {entry.appliedAt && (
                    <span className="hg-tl-time tabular-nums">
                      {fmtClock(entry.appliedAt)}
                    </span>
                  )}
                </span>
              )}
            </button>
          </div>
        );
      })}
    </div>
  );
}

/**
 * The Graph tab in live mode (DC-0004), driven entirely by the polled instance
 * snapshot. Layout is the shared `@/lib/graphLayout` engine (identical folds to
 * the static definition graph — a long spine serpentines, a loop is a circle);
 * this tab PAINTS it with liveness: each node fills by its latest attempt's
 * state (extent = settledness, hue = the shared state token), running tasks tick
 * an elapsed timer and their fill advances, and gate chips carry live gate
 * state. No transport controls — the 5s poll is the liveness mechanism.
 *
 * When the instance has been patched it also renders the evolution view: a
 * patch-history timeline whose selected version drives which stored snapshot the
 * graph paints (loaded directly, no replay) and washes the delta that produced
 * it — added structures glow, removed ones ghost. The selected version lifts to
 * the page so the code tab focuses the same patch.
 */
export function InstanceGraphTab({
  snapshot,
  selectedVersion = null,
  onSelectVersion,
  onActivatePatch,
}: {
  snapshot: InstanceSnapshot;
  selectedVersion?: number | null;
  onSelectVersion?: (v: number | null) => void;
  onActivatePatch?: (v: number) => void;
}) {
  const history = useMemo(() => buildVersionHistory(snapshot), [snapshot]);
  const current = currentVersion(snapshot);
  const hasHistory = history.length > 1;
  const selectVersion = onSelectVersion ?? (() => {});
  const activatePatch =
    onActivatePatch ??
    ((version: number) => selectVersion(version === current ? null : version));

  // The pure model resolves topology, exact boundary evidence, later activity,
  // and honest absence. The renderer performs no temporal reconstruction.
  const model = useMemo(
    () => buildInstanceGraphModel(snapshot, selectedVersion),
    [snapshot, selectedVersion],
  );
  const invalidSelection = model.availability === 'invalid-selection';
  const selectionUnavailable =
    invalidSelection || model.availability === 'version-unavailable';
  const selectedEntry =
    selectedVersion == null
      ? undefined
      : history.find((entry) => entry.version === selectedVersion);
  const delta: VersionDelta | null = useMemo(
    () =>
      selectedVersion == null || model.topology == null
        ? null
        : computeDelta(snapshot, selectedVersion),
    [snapshot, selectedVersion, model.topology],
  );
  const navigate = useNavigate();
  // Which node the pointer (or keyboard focus) is on. Hovering a task previews
  // its neighbourhood (its edges + the gates reading its routing vars light, the
  // rest dims); leaving restores the plain view, so the highlight can't get
  // stuck. Clicking a minted node opens its task instance detail page instead.
  const [hovered, setHovered] = useState<string | null>(null);
  // Identity-code overlay: off by default (the graph reads as topology first),
  // toggled on to read off the short code an operator names when authoring a
  // patch. The codes are the same projection the HTTP view and ctx graph carry.
  const [showCodes, setShowCodes] = useState(false);

  // Elapsed tick for running tasks — anchored on the substrate's derived
  // started_at, so it survives poll refreshes without resetting.
  const anyRunning = model.tasks.some((task) => task.animated);
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    if (!anyRunning) return;
    const timer = setInterval(() => setNow(Date.now()), 1_000);
    return () => clearInterval(timer);
  }, [anyRunning]);

  const { pos, width, height, internalSeg, arcLanes, rings, edgeRoutes, decisionRails } = useMemo(
    () =>
      computeGraphLayout({
        nodes: model.layout.nodes,
        layoutEdges: model.layout.edges,
        renderEdges: model.edges,
        ringLanes: model.ringLanes,
        decisions: model.decisions,
        chains: model.chains,
        junctionIds: new Set(model.junctions.map((j) => j.id)),
        junctionBox: new Map(
          model.junctions
            .filter((j) => j.gates.length > 0)
            .map((j) => [
              j.id,
              gateChipBox(
                j.gates.map(
                  (g) =>
                    g.label +
                    (g.state && g.state.toLowerCase() !== 'idle'
                      ? ` · ${g.state.toLowerCase()}`
                      : ''),
                ),
              ),
            ]),
        ),
      }),
    [model],
  );

  // A genuinely empty instance (no tasks, nothing to navigate) is the only case
  // that short-circuits; a patched instance always renders the timeline so a
  // legacy run with no v0 snapshot can still select a retained version.
  if (model.availability === 'available' && model.tasks.length === 0 && !hasHistory) {
    return (
      <Card>
        <CardContent className="p-6 text-sm text-muted-foreground">
          No instance graph to display.
        </CardContent>
      </Card>
    );
  }

  // Delta wash for a selected version: added structures glow (they exist in the
  // rendered snapshot), removed edges ghost (drawn from the prior snapshot's
  // geometry). Predicates fold the delta down to per-structure lookups.
  const addedNode = (id: string) => delta?.addedNodes.has(id) ?? false;
  const addedEdge = (id: string) => delta?.addedEdges.has(id) ?? false;

  // Hover highlight: hovering a task that produces a routing variable lights the
  // predicate gate(s) reading it (via the shared producer↔gate adjacency) plus
  // the task's own connected edges; everything else dims. The adjacency is
  // definition-derived, so the highlight is identical for any instance.
  const activeEdges = new Set<string>();
  const activeNodes = new Set<string>();
  if (hovered) {
    activeNodes.add(hovered);
    for (const e of model.edges) {
      if (e.from === hovered || e.to === hovered) {
        activeEdges.add(e.id);
        activeNodes.add(e.from);
        activeNodes.add(e.to);
      }
    }
    for (const edgeId of model.selection.taskToGates[hovered] ?? []) {
      // A hyperedge gate rides its junction, whose legs are `${edgeId}:…`.
      activeNodes.add(`junction:${edgeId}`);
      for (const e of model.edges) {
        if (e.id === edgeId || e.id.startsWith(`${edgeId}:`)) {
          activeEdges.add(e.id);
          activeNodes.add(e.from);
          activeNodes.add(e.to);
        }
      }
    }
  }
  const dimNode = (id: string) => hovered != null && !activeNodes.has(id);
  const dimEdge = (id: string) => hovered != null && !activeEdges.has(id);
  const ringActive = (rg: RingLayout) =>
    (hovered != null && rg.members.includes(hovered)) || rg.edgeIds.some((id) => activeEdges.has(id));
  const ringDim = (rg: RingLayout) => hovered != null && !ringActive(rg);
  const decisionEdgeIds = new Set(
    decisionRails.flatMap((rail) => rail.arms.map((arm) => arm.edgeId)),
  );
  const decisionArmByEdge = new Map(
    decisionRails.flatMap((rail) => rail.arms.map((arm) => [arm.edgeId, arm])),
  );
  const routingAliasByName = new Map(
    model.routingAliases.map((entry) => [entry.name, entry.alias]),
  );
  const edgeById = new Map(model.edges.map((edge) => [edge.id, edge]));

  const bez = (from: string, to: string) => bezier(pos, from, to);
  const arc = (id: string, from: string, to: string) => loopArc(pos, arcLanes, id, from, to);
  // An edge's drawn midpoint, resolved the same way the gate badges are placed:
  // a folded serpentine segment carries its own mid, a loop arc computes one,
  // and a plain edge falls back to its bezier. The identity-code chip rides this
  // point (nudged clear of any gate chip above it).
  const edgeMid = (e: LiveEdgeView): { x: number; y: number } | undefined => {
    const decisionArm = decisionArmByEdge.get(e.id);
    if (decisionArm) return decisionArm.mid;
    const fold = internalSeg.get(e.id);
    if (fold?.mid) return fold.mid;
    if (e.loopArc) return arc(e.id, e.from, e.to)?.mid;
    return (edgeRoutes.get(e.id) ?? bez(e.from, e.to))?.mid;
  };
  const resolvePatchMarkerPoint = (
    marker: PatchMarkerView,
  ): { x: number; y: number; anchorKind: 'edge' | 'node' | 'centroid' } => {
    if (marker.region.anchor.kind === 'edge') {
      const edgeId = marker.region.anchor.edgeId;
      const junction = pos[`junction:${edgeId}`];
      if (junction) return { x: junction.x, y: junction.y, anchorKind: 'edge' };
      const renderEdge = model.edges.find(
        (edge) => edge.id === edgeId || edge.id.startsWith(`${edgeId}:`),
      );
      const midpoint = renderEdge ? edgeMid(renderEdge) : undefined;
      if (midpoint) return { ...midpoint, anchorKind: 'edge' };
    }

    const preferredNodeId =
      marker.region.anchor.kind === 'node'
        ? marker.region.anchor.nodeId
        : marker.region.changedNodeIds.find((id) => pos[id]);
    const preferredNode = preferredNodeId ? pos[preferredNodeId] : undefined;
    if (preferredNode) {
      return {
        x: preferredNode.x + preferredNode.width / 2,
        y: preferredNode.y,
        anchorKind: 'node',
      };
    }

    const centroidIds =
      marker.region.anchor.kind === 'centroid'
        ? marker.region.anchor.nodeIds
        : marker.region.nodeIds;
    const boxes = centroidIds.map((id) => pos[id]).filter((box) => box != null);
    if (boxes.length > 0) {
      return {
        x: boxes.reduce((sum, box) => sum + box.x, 0) / boxes.length,
        y: boxes.reduce((sum, box) => sum + box.y, 0) / boxes.length,
        anchorKind: 'centroid',
      };
    }
    return { x: width / 2, y: height / 2, anchorKind: 'centroid' };
  };
  const rawPatchMarkerPlacements = model.patchMarkers.map((marker) => ({
    marker,
    ...resolvePatchMarkerPoint(marker),
  }));
  const patchMarkerPlacements = rawPatchMarkerPlacements.map((placement, index) => {
    const colliders = rawPatchMarkerPlacements.filter(
      (candidate) =>
        Math.abs(candidate.x - placement.x) < 1 &&
        Math.abs(candidate.y - placement.y) < 1,
    );
    const collisionIndex = colliders.indexOf(placement);
    return {
      ...placement,
      y:
        colliders.length > 1
          ? placement.y + (collisionIndex - (colliders.length - 1) / 2) * 20
          : placement.y,
      key: `${placement.marker.patchKey}-${placement.marker.regionIndex}-${index}`,
    };
  });
  const ringTurns = (rg: RingLayout) => model.edges.find((e) => e.id === rg.backEdgeId)?.turns;
  // Ring members carry their loop control in the ring's center node (DC-0018), so
  // `loop_control` is folded out of their per-node routing-var badges.
  const ringMemberIds = new Set(rings.flatMap((rg) => rg.members));

  return (
    <Card>
      <CardHeader className="flex flex-row items-start justify-between space-y-0 gap-4">
        <div className="space-y-1.5">
          <CardTitle className="text-base">Graph</CardTitle>
          <CardDescription>
            {model.current
              ? 'The instance hypergraph, live: a node’s fill is its state colour; a running task animates and ticks elapsed time, gate chips carry live gate state. Updates ride the 5s snapshot poll.'
              : selectionUnavailable
                ? 'The requested Instance version is unavailable; no other version is substituted.'
                : `Instance version v${model.version}: retained topology with lifecycle frozen at its closing Patch boundary.`}
          </CardDescription>
        </div>
        <button
          type="button"
          role="switch"
          aria-checked={showCodes}
          data-state={showCodes ? 'on' : 'off'}
          onClick={() => setShowCodes((v) => !v)}
          title="Overlay each node's and edge's identity code — the short handle you name when authoring a patch"
          className={cx('hg-codetoggle', showCodes && 'is-on')}
        >
          <Hash size={13} aria-hidden />
          Identity codes
        </button>
      </CardHeader>
      <CardContent>
        {/* Evolution navigator — only when the instance has been patched. */}
        {hasHistory && (
          <PatchHistoryTimeline
            history={history}
            current={current}
            selected={selectedVersion}
            onSelect={selectVersion}
            onActivatePatch={activatePatch}
          />
        )}
        {selectionUnavailable ? (
          <div className="hg-pristine-note">
            {invalidSelection
              ? 'The instanceVersion URL selection is not a non-negative integer.'
              : selectedEntry
                ? `This instance has no retained v${selectedVersion} snapshot. It predates pristine graph capture, so there is no stored graph to load directly.`
                : `Instance version v${selectedVersion} is not present in the retained Patch history.`}
          </div>
        ) : (
          <>
        {model.availability === 'lifecycle-not-retained' && (
          <div className="hg-lifecycle-note">Lifecycle at this version was not retained</div>
        )}
        {/* When a version is selected, a one-line delta key sits above the graph
            so the glow/ghost wash is legible without guessing. */}
        {delta && (
          <div className="hg-delta-legend">
            <span className="hg-delta-title">
              v{selectedVersion} delta{selectedVersion === current ? ' (live)' : ''}
            </span>
            <span className="hg-leg-item">
              <span className="hg-delta-mark is-added" />
              Added by selected Patch
            </span>
            <span className="hg-leg-item">
              <span className="hg-delta-mark is-ghost" />
              Removed by selected Patch
            </span>
            <span className="hg-leg-item">
              <span className="hg-delta-mark is-neutral" />
              Unchanged
            </span>
          </div>
        )}
        {/* Two-axis legend — task-state + gate-state — reading the same shared
            tables as the nodes, so a swatch can never disagree with a node. */}
        <div className="hg-legend">
          {TASK_LEGEND.map((s) => (
            <span key={s} className="hg-leg-item">
              <span
                className="hg-leg-mark hg-leg-dot"
                data-legend-state={s}
                style={{ background: hsl(TOKEN_VAR[STATE_TOKEN[s]]) }}
              />
              {STATE_LABEL[s]}
            </span>
          ))}
          <span className="hg-leg-item">
            <span
              className="hg-leg-mark hg-leg-dot"
              data-legend-state="never-minted"
              style={{ background: hsl(TOKEN_VAR.neutral) }}
            />
            Never minted
          </span>
          <span className="hg-leg-item">
            <span
              className="hg-leg-mark hg-leg-ghost"
              data-legend-state="ghost"
              title="Grounded without running — a reaped or cancel-cascaded node, in its ground-kind hue"
            />
            Ghost (reaped)
          </span>
          {model.tasks.some((t) => t.preGrounded) && (
            <span className="hg-leg-item">
              <span
                className="hg-leg-mark hg-leg-carried"
                data-legend-state="carried"
                title="Carried forward from the source run — inherited grounded, not re-run in this replay"
              />
              Carried forward
            </span>
          )}
          {model.historical && (
            <span className="hg-leg-item">
              <span
                className="hg-leg-mark hg-leg-after"
                data-legend-state="after-version"
              />
              After this Instance version
            </span>
          )}
          {GATE_LEGEND.map((g) => (
            <span key={g.state} className="hg-leg-item">
              <span
                className={cx(
                  'hg-leg-mark hg-leg-gate',
                  model.current && g.state === 'dispatched' && 'hg-gate-dispatched',
                )}
                data-legend-gate={g.state}
                style={{ borderColor: hsl(TOKEN_VAR[GATE_STATE_TOKEN[g.state]]) }}
              />
              {g.label}
            </span>
          ))}
        </div>

        <div className="hg-scroll">
          <div
            className={cx('hg-canvas', model.historical && 'hg-historical')}
            data-historical={model.historical ? 'true' : undefined}
            style={{ width, height }}
          >
            <svg className="hg-edges" width={width} height={height} viewBox={`0 0 ${width} ${height}`}>
              <defs>
                <marker id="ihg-ah" markerWidth="9" markerHeight="9" refX="6.5" refY="3" orient="auto">
                  <path d="M0 0 L6 3 L0 6 z" fill="hsl(var(--muted-foreground))" />
                </marker>
                <marker id="ihg-ah-a" markerWidth="9" markerHeight="9" refX="6.5" refY="3" orient="auto">
                  <path d="M0 0 L6 3 L0 6 z" fill="hsl(var(--primary))" />
                </marker>
                <marker id="ihg-ah-g" markerWidth="9" markerHeight="9" refX="6.5" refY="3" orient="auto">
                  <path d="M0 0 L6 3 L0 6 z" fill="hsl(var(--muted-foreground) / .5)" />
                </marker>
              </defs>
              {/* Ghosted removed edges (delta): drawn first, under the live
                  structures, from the prior snapshot's geometry between endpoints
                  that survive into the rendered version. Faint and dashed — a
                  structure that WAS here and the selected patch removed. */}
              {delta?.ghostEdges.map((g) => {
                const seg = bez(g.from, g.to);
                if (!seg?.path) return null;
                return (
                  <path
                    key={`ghost-${g.id}`}
                    data-ghost-edge={g.id}
                    className="hg-edge-ghost"
                    d={seg.path}
                    fill="none"
                    stroke="hsl(var(--muted-foreground) / .5)"
                    strokeWidth={1.5}
                    strokeDasharray="2 4"
                    markerEnd="url(#ihg-ah-g)"
                  />
                );
              })}
              {/* loop rings: the dashed circle IS the loop lane; chevrons give
                  the clockwise execution direction */}
              {rings.map((rg, i) => {
                const act = ringActive(rg);
                const stroke = act ? 'hsl(var(--primary))' : 'hsl(var(--warning) / .7)';
                return (
                  <g key={`ring-${i}`} data-loop-ring="true" opacity={ringDim(rg) ? 0.3 : 1}>
                    <circle
                      cx={rg.center.x}
                      cy={rg.center.y}
                      r={rg.r}
                      fill="none"
                      stroke={stroke}
                      strokeWidth={act ? 2 : 1.5}
                      strokeDasharray="4 3"
                    />
                    {rg.chevrons.map((c, j) => (
                      <path
                        key={j}
                        data-loop-dir="true"
                        d="M -3 -4.5 L 3 0 L -3 4.5"
                        fill="none"
                        stroke={stroke}
                        strokeWidth={2}
                        strokeLinecap="round"
                        strokeLinejoin="round"
                        transform={`translate(${c.x} ${c.y}) rotate(${c.rotDeg})`}
                      />
                    ))}
                  </g>
                );
              })}
              {/* Simple, mutually exclusive predicate forks share one decision
                  rail. This is display geometry only; each arm retains its real
                  edge id, state, frontier, and patch-delta semantics. */}
              {decisionRails.map((rail) => {
                const active = rail.arms.some((arm) => activeEdges.has(arm.edgeId));
                const dimmed =
                  hovered != null &&
                  !active &&
                  !activeNodes.has(rail.source) &&
                  !rail.arms.some((arm) => activeNodes.has(arm.target));
                const sharedStroke = active
                  ? 'hsl(var(--primary))'
                  : 'hsl(var(--muted-foreground) / .55)';
                return (
                  <g
                    key={rail.id}
                    data-decision-rail={rail.routingVar}
                    opacity={dimmed ? 0.3 : 1}
                  >
                    <path d={rail.sourcePath} fill="none" stroke={sharedStroke} strokeWidth={active ? 2 : 1.5} />
                    {rail.spinePath && (
                      <path d={rail.spinePath} fill="none" stroke={sharedStroke} strokeWidth={active ? 2 : 1.5} />
                    )}
                    {rail.arms.map((arm) => {
                      const edge = edgeById.get(arm.edgeId);
                      const armActive = activeEdges.has(arm.edgeId);
                      const added = edge ? addedEdge(edge.id) : false;
                      const stroke = armActive
                        ? 'hsl(var(--primary))'
                        : added
                          ? 'hsl(var(--success))'
                          : edge?.frontier
                            ? 'hsl(var(--foreground) / .85)'
                            : 'hsl(var(--muted-foreground) / .55)';
                      return (
                        <path
                          key={arm.edgeId}
                          data-edge={arm.edgeId}
                          data-decision-arm={arm.label}
                          data-frontier={edge?.frontier ? 'true' : undefined}
                          data-active={armActive ? 'true' : undefined}
                          data-added={added ? 'true' : undefined}
                          className={cx(added && 'hg-edge-added')}
                          d={arm.path}
                          fill="none"
                          stroke={stroke}
                          strokeWidth={armActive || added || edge?.frontier ? 2 : 1.5}
                          markerEnd={`url(#${armActive ? 'ihg-ah-a' : 'ihg-ah'})`}
                        />
                      );
                    })}
                  </g>
                );
              })}
              {/* plain dependency edges and serpentine connectors. A ring step
                  carries an empty internal path (the circle draws it) and is
                  skipped; a serpentine connector carries a real folded path.
                  Frontier edges (grounded-success source → not-started target)
                  are statically brightened — no animation; honest under the 5s
                  poll. */}
              {model.edges.map((e) => {
                if (decisionEdgeIds.has(e.id)) return null;
                if (e.loopArc) return null;
                const fold = internalSeg.get(e.id);
                const seg = fold ?? edgeRoutes.get(e.id) ?? bez(e.from, e.to);
                if (!seg || !seg.path) return null;
                const act = activeEdges.has(e.id);
                const added = addedEdge(e.id);
                const stroke = act
                  ? 'hsl(var(--primary))'
                  : added
                    ? 'hsl(var(--success))'
                    : e.isLoop
                      ? 'hsl(var(--warning) / .7)'
                      : e.frontier
                        ? 'hsl(var(--foreground) / .85)'
                        : 'hsl(var(--muted-foreground) / .45)';
                return (
                  <path
                    key={e.id}
                    data-edge={e.id}
                    data-serp-kind={fold?.serpKind}
                    data-loop={e.isLoop ? 'true' : undefined}
                    data-frontier={e.frontier ? 'true' : undefined}
                    data-active={act ? 'true' : undefined}
                    data-added={added ? 'true' : undefined}
                    className={cx(added && 'hg-edge-added')}
                    d={seg.path}
                    fill="none"
                    stroke={stroke}
                    strokeWidth={act || added || e.frontier ? 2 : 1.5}
                    strokeOpacity={dimEdge(e.id) ? 0.3 : 1}
                    strokeDasharray={e.isLoop ? '4 3' : undefined}
                    markerEnd={`url(#${act ? 'ihg-ah-a' : 'ihg-ah'})`}
                  />
                );
              })}
              {/* self-loop arcs (multi-member rings draw as circles above) */}
              {model.edges.map((e) => {
                if (!e.loopArc || internalSeg.has(e.id)) return null;
                const seg = arc(e.id, e.from, e.to);
                if (!seg) return null;
                const act = activeEdges.has(e.id);
                return (
                  <path
                    key={e.id}
                    data-edge={e.id}
                    data-loop="true"
                    data-arc-lane={arcLanes.get(e.id) ?? 0}
                    data-active={act ? 'true' : undefined}
                    d={seg.path}
                    fill="none"
                    stroke={act ? 'hsl(var(--primary))' : 'hsl(var(--warning) / .7)'}
                    strokeWidth={act ? 2 : 1.5}
                    strokeOpacity={dimEdge(e.id) ? 0.3 : 1}
                    strokeDasharray="4 3"
                    markerEnd={`url(#${act ? 'ihg-ah-a' : 'ihg-ah'})`}
                  />
                );
              })}
            </svg>
            {patchMarkerPlacements.map(({ marker, x, y, anchorKind, key }) => {
              const accessibleLabel = patchMarkerAccessibleLabel({
                resultingVersion: marker.resultingVersion,
                provenance: marker.provenance,
                appliedAt: marker.appliedAt,
                reason: marker.reason,
                affectedRegionCount: marker.affectedRegionCount,
              });
              return (
                <button
                  key={key}
                  type="button"
                  className={cx(
                    'hg-patch-marker',
                    marker.emphasis === 'outgoing' && 'is-outgoing',
                  )}
                  style={{ left: x, top: y }}
                  data-patch-marker={marker.patchKey}
                  data-marker-version={marker.resultingVersion}
                  data-marker-region={marker.regionIndex}
                  data-marker-emphasis={marker.emphasis}
                  data-marker-anchor={anchorKind}
                  aria-label={accessibleLabel}
                  title={accessibleLabel}
                  onClick={() => activatePatch(marker.resultingVersion)}
                >
                  <PatchMarker
                    version={marker.resultingVersion}
                    emphasis={marker.emphasis}
                  />
                </button>
              );
            })}


            {/* gate badges on 1→1 edges. A loop back-edge's gate is the reserved
                `loop_control == continue` — continue is the default, so DC-0018
                drops it: the ring turning already says "continue". The one
                explicit loop gate (`== done`) rides the exit junction below. */}
            {model.edges.map((e) => {
              if (decisionEdgeIds.has(e.id)) return null;
              if (e.gates.length === 0 || e.isLoop) return null;
              const anchorMid = internalSeg.get(e.id)?.mid;
              const seg = anchorMid
                ? { mid: anchorMid }
                : e.loopArc
                  ? arc(e.id, e.from, e.to)
                  : edgeRoutes.get(e.id) ?? bez(e.from, e.to);
              if (!seg) return null;
              const act = activeEdges.has(e.id);
              return (
                <div
                  key={`${e.id}-gates`}
                  data-gate-edge={e.id}
                  data-active={act ? 'true' : undefined}
                  className={cx('hg-node hg-badgewrap', act && 'sel', dimEdge(e.id) && 'dim')}
                  style={{ left: seg.mid.x, top: seg.mid.y - 26 }}
                >
                  {e.gates.map((g, i) => (
                    <LiveGateChip key={i} gate={g} />
                  ))}
                </div>
              );
            })}

            {decisionRails.map((rail) => (
              <div key={`${rail.id}-labels`}>
                <span
                  className="hg-node hg-decision"
                  data-decision={rail.routingVar}
                  role="group"
                  aria-label={`Decision ${rail.alias}, routing variable ${rail.routingVar}`}
                  title={`${rail.alias} — ${rail.routingVar}`}
                  style={{ left: rail.marker.x, top: rail.marker.y }}
                >
                  <Diamond size={12} aria-hidden />
                  {rail.alias}
                </span>
                {rail.arms.map((arm) => {
                  const state = arm.state ? resolvedGateState(arm.state) : null;
                  const token = state ? TOKEN_VAR[GATE_STATE_TOKEN[state]] : 'var(--primary)';
                  return (
                    <span
                      key={`${arm.edgeId}-label`}
                      className={cx(
                        'hg-node hg-decision-arm',
                        model.current &&
                          state === 'dispatched' &&
                          'hg-gate-dispatched',
                        dimEdge(arm.edgeId) && 'dim',
                      )}
                      data-decision-arm-label={arm.label}
                      data-gate-state={arm.state?.toLowerCase()}
                      title={`${arm.expression}${arm.state ? ` — ${arm.state}` : ''}`}
                      aria-label={`${arm.expression}${arm.state ? `, ${arm.state}` : ''}`}
                      style={{
                        left: arm.mid.x,
                        top: arm.mid.y - 15,
                        '--gate-tok': token,
                      } as React.CSSProperties}
                    >
                      {arm.label}
                    </span>
                  );
                })}
              </div>
            ))}

            {/* the loop-control node holding each ring's center (DC-0018): it
                owns the loop's control — names `loop_control` and carries the
                turn counter (the temporal answer — which turn — derived from the
                Parked history; honest under the 5s poll because it only counts
                up). Continue is implicit in the ring; the exit is the one gate. */}
            {rings.map((rg, i) => {
              const turns = ringTurns(rg);
              return (
                <div
                  key={`ring-center-${i}`}
                  className={cx('hg-node', ringDim(rg) && 'dim')}
                  style={{ left: rg.center.x, top: rg.center.y }}
                >
                  <span
                    className="hg-turns hg-loopctl"
                    data-ring-center
                    data-loop-turns={turns}
                    title={
                      turns
                        ? `loop control — ${turns} turn${turns === 1 ? '' : 's'} completed; cycles clockwise until loop_control == done`
                        : 'loop control — tasks cycle clockwise until loop_control == done'
                    }
                  >
                    <Repeat size={11} aria-hidden />
                    <span className="hg-loopctl-var">{LOOP_CONTROL}</span>
                    {turns ? <span className="hg-loopctl-turns">{turns}</span> : null}
                  </span>
                </div>
              );
            })}
            {/* turn counter riding a self-loop arc */}
            {model.edges.map((e) => {
              if (!e.loopArc || !e.turns || internalSeg.has(e.id)) return null;
              const seg = arc(e.id, e.from, e.to);
              if (!seg) return null;
              return (
                <div
                  key={`${e.id}-turns`}
                  className={cx('hg-node', dimEdge(e.id) && 'dim')}
                  style={{ left: seg.mid.x, top: seg.mid.y }}
                >
                  <span
                    className="hg-turns"
                    data-loop-turns={e.turns}
                    title={`${e.turns} loop turn${e.turns === 1 ? '' : 's'} completed`}
                  >
                    <Repeat size={11} aria-hidden />
                    {e.turns}
                  </span>
                </div>
              );
            })}

            {/* junctions, with the hyperedge's gates */}
            {model.junctions.map((j) => {
              const p = pos[j.id];
              if (!p) return null;
              return (
                <div
                  key={j.id}
                  data-junction={j.edgeId}
                  data-active={activeNodes.has(j.id) ? 'true' : undefined}
                  data-added={addedEdge(j.edgeId) ? 'true' : undefined}
                  className={cx(
                    'hg-node hg-jwrap',
                    activeNodes.has(j.id) && 'sel',
                    addedEdge(j.edgeId) && 'hg-added',
                    dimNode(j.id) && 'dim',
                  )}
                  style={{ left: p.x, top: p.y }}
                >
                  {j.gates.length > 0 ? (
                    j.gates.map((g, i) => <LiveGateChip key={i} gate={g} />)
                  ) : (
                    <span className="hg-jdot" />
                  )}
                </div>
              );
            })}

            {/* task nodes with live-state fill */}
            {model.tasks.map((t) => {
              const p = pos[t.id];
              if (!p) return null;
              // A running task ticks a live elapsed timer; a finished one shows
              // its settled time-to-complete (start → first terminal). One slot,
              // two readings — motion + the `info` hue say "live", the muted
              // duration says "done".
              const elapsed =
                t.animated && t.startedAt ? fmtElapsed(now - new Date(t.startedAt).getTime()) : null;
              const duration = t.durationMs == null ? null : fmtElapsed(t.durationMs);
              const hov = hovered === t.id;
              // A minted node opens its task instance detail page on click; a
              // never-minted node has no instance, so it only previews on hover.
              const openable = t.taskInstanceId != null;
              // A ghost node grounded without running: no attempt state, so its
              // hue comes from its ground kind and it fills (marked distinct by
              // the `.ghost` class below), rather than reading as never-reached.
              const ghostState = t.ghost ? ghostCanonicalState(t.ground) : undefined;
              const filled = ghostState != null || hasStateFill(t.state);
              // --tok is the state's own token (the raw `var(--…)` triple, so
              // `hsl(var(--tok) / a)` in CSS resolves through the shared table);
              // a ghost resolves via its ground kind, a never-minted / neutral
              // node stays unfilled.
              const token = ghostState
                ? semanticTokenForState(ghostState)
                : t.state
                  ? semanticTokenForState(normalizeState(t.state), t.cancelReason)
                  : 'neutral';
              const tokVar = TOKEN_VAR[token];
              const afterVersionLabel = t.afterVersionActivity
                ? `${t.name}: after this Instance version, transitioned to ${t.afterVersionActivity.state}${
                    t.afterVersionActivity.at ? ` at ${t.afterVersionActivity.at}` : ''
                  }.`
                : undefined;
              const dotColor = hsl(tokVar);
              return (
                <button
                  key={t.id}
                  type="button"
                  data-task={t.id}
                  data-state={ghostState ?? (t.state ? normalizeState(t.state) : 'never-minted')}
                  data-ghost={t.ghost ? 'true' : undefined}
                  data-carried={t.preGrounded ? 'true' : undefined}
                  data-hovered={hov ? 'true' : undefined}
                  data-added={addedNode(t.id) ? 'true' : undefined}
                  className={cx(
                    'hg-node hg-task',
                    filled && 'touched',
                    t.ghost && 'ghost',
                    // A carried-forward replay node is also a ghost; `.carried`
                    // overrides the reaped-ghost hatch so the two read distinctly.
                    t.preGrounded && 'carried',
                    t.animated && 'running',
                    hov && 'sel',
                    openable && 'hg-navigable',
                    addedNode(t.id) && 'hg-added',
                    dimNode(t.id) && 'dim',
                  )}
                  style={{ left: p.x, top: p.y, '--tok': tokVar } as React.CSSProperties}
                  title={openable ? 'Open task instance' : undefined}
                  onMouseEnter={() => setHovered(t.id)}
                  onMouseLeave={() => setHovered((h) => (h === t.id ? null : h))}
                  onFocus={() => setHovered(t.id)}
                  onBlur={() => setHovered((h) => (h === t.id ? null : h))}
                  onClick={
                    openable
                      ? () =>
                          navigate(
                            `/workflows/${snapshot.workflow_id}/instances/${snapshot.id}/tasks/${t.taskInstanceId}`,
                          )
                      : undefined
                  }
                >
                  {filled && <span className="hg-fill" aria-hidden />}
                  {t.afterVersionActivity && (
                    <span
                      className="hg-after-version"
                      data-after-version={t.afterVersionActivity.state}
                      aria-label={afterVersionLabel}
                      title={afterVersionLabel}
                    >
                      After
                    </span>
                  )}
                  {/* The dot keeps the ground-kind hue so the outcome reads; the
                      ghost's dashed outline + hatched fill (the `.ghost` class)
                      carry "grounded but never ran". */}
                  <span className="hg-dot st-dot" style={{ background: dotColor }} />
                  <span className="hg-meta">
                    <span className="hg-name">{t.name}</span>
                    <span className="hg-subline">
                      {elapsed ? (
                        <span className="hg-elapsed" data-elapsed>
                          {elapsed}
                        </span>
                      ) : duration ? (
                        <span
                          className="hg-duration"
                          data-duration
                          title={
                            model.historical && !t.completedAt
                              ? 'Elapsed through the closing Patch'
                              : 'Time to complete'
                          }
                        >
                          {duration}
                        </span>
                      ) : null}
                      {t.routingVars
                        .filter((v) => !(ringMemberIds.has(t.id) && v === LOOP_CONTROL))
                        .map((v) => {
                          const alias = routingAliasByName.get(v) ?? v;
                          return (
                            <span
                              key={v}
                              className="hg-var"
                              data-routing-alias={alias}
                              title={`routing variable ${alias} — ${v}`}
                            >
                              <Braces size={10} aria-hidden />
                              {alias}
                            </span>
                          );
                        })}
                    </span>
                  </span>
                </button>
              );
            })}

            {/* Identity-code overlay (toggle). Each HyperNode and HyperEdge is
                labelled with the short code an operator reads off to author a
                patch — a node's code tags its top-left corner, an edge's rides
                its drawn midpoint, and a hyperedge's rides its junction. Painted
                last so the chips sit above the nodes; the chips dim in lockstep
                with the structure they annotate under a selection. */}
            {showCodes &&
              model.tasks.map((t) => {
                const p = pos[t.id];
                if (!p) return null;
                return (
                  <span
                    key={`code-${t.id}`}
                    data-node-code={t.code}
                    className={cx('hg-code hg-code-node', dimNode(t.id) && 'dim')}
                    style={{ left: p.x - 89, top: p.y - 27 }}
                    title={`node ${t.code} · ${t.id}`}
                  >
                    {t.code}
                  </span>
                );
              })}
            {showCodes &&
              model.junctions.map((j) => {
                const p = pos[j.id];
                if (!p) return null;
                return (
                  <span
                    key={`code-${j.id}`}
                    data-edge-code={j.code}
                    className={cx('hg-code hg-code-edge', dimNode(j.id) && 'dim')}
                    style={{ left: p.x, top: p.y - 22 }}
                    title={`edge ${j.code} · ${j.edgeId}`}
                  >
                    {j.code}
                  </span>
                );
              })}
            {showCodes &&
              model.edges.map((e) => {
                // Junction legs carry no code (the whole hyperedge's code rides
                // its junction, above); only a self-standing edge is labelled.
                if (!e.code) return null;
                const mid = edgeMid(e);
                if (!mid) return null;
                return (
                  <span
                    key={`code-${e.id}`}
                    data-edge-code={e.code}
                    className={cx('hg-code hg-code-edge', dimEdge(e.id) && 'dim')}
                    style={{ left: mid.x, top: mid.y + 13 }}
                    title={`edge ${e.code} · ${e.id}`}
                  >
                    {e.code}
                  </span>
                );
              })}
          </div>
        </div>
        {model.routingAliases.length > 0 && (
          <div className="hg-routing-legend" aria-label="Routing variable aliases">
            {model.routingAliases.map((entry) => (
              <span key={entry.name} className="hg-routing-entry">
                <span className="hg-routing-alias">{entry.alias}</span>
                <span>{entry.name}</span>
                {entry.currentValue !== undefined && (
                  <span className="hg-routing-value">
                    = {formatRoutingValue(entry.currentValue)}
                  </span>
                )}
              </span>
            ))}
          </div>
        )}
          </>
        )}
      </CardContent>
    </Card>
  );
}
