import type { LoopActivationSummary, LoopHistory } from '@/api/client';

export interface LoopActivationSelection {
  mode: 'follow-current' | 'pinned';
  selected: LoopActivationSummary | null;
  lineage: LoopActivationSummary[];
  invalidRequested: boolean;
  needsMoreHistory: boolean;
}

function timestamp(value: string | null | undefined): number {
  if (!value) return 0;
  const parsed = Date.parse(value);
  return Number.isNaN(parsed) ? 0 : parsed;
}

function newestFirst(a: LoopActivationSummary, b: LoopActivationSummary): number {
  const aTime = timestamp(a.ended_at) || timestamp(a.started_at);
  const bTime = timestamp(b.ended_at) || timestamp(b.started_at);
  return bTime - aTime || b.activation_id.localeCompare(a.activation_id);
}

function activationLineage(
  selected: LoopActivationSummary,
  byId: ReadonlyMap<string, LoopActivationSummary>,
): LoopActivationSummary[] | null {
  const lineage = [selected];
  const seen = new Set([selected.activation_id]);
  let parentId = selected.parent_activation_id;

  while (parentId) {
    if (seen.has(parentId)) return null;
    const parent = byId.get(parentId);
    if (!parent) return null;
    seen.add(parentId);
    lineage.unshift(parent);
    parentId = parent.parent_activation_id;
  }

  return lineage;
}

function followedSelection(history: LoopHistory): Pick<LoopActivationSelection, 'selected' | 'lineage'> {
  const byId = new Map(history.activations.map((activation) => [activation.activation_id, activation]));
  const running = history.activations.filter(
    (activation) => activation.state.toLocaleLowerCase() === 'running',
  );
  const candidates = [...(running.length > 0 ? running : history.activations)].sort(newestFirst);

  for (const candidate of candidates) {
    const lineage = activationLineage(candidate, byId);
    if (lineage) return { selected: candidate, lineage };
  }

  return { selected: null, lineage: [] };
}

/**
 * Resolve the single URL activation identity into a coherent recorded lineage.
 * A child never carries separately selected ancestors, so impossible parent/child
 * combinations cannot be represented.
 */
export function resolveLoopActivationSelection(
  history: LoopHistory,
  requestedActivationId: string | null,
  historyComplete: boolean,
): LoopActivationSelection {
  const followed = followedSelection(history);
  if (!requestedActivationId) {
    return {
      mode: 'follow-current',
      ...followed,
      invalidRequested: false,
      needsMoreHistory: false,
    };
  }

  const byId = new Map(history.activations.map((activation) => [activation.activation_id, activation]));
  const selected = byId.get(requestedActivationId);
  const lineage = selected ? activationLineage(selected, byId) : null;

  if (selected && lineage) {
    return {
      mode: 'pinned',
      selected,
      lineage,
      invalidRequested: false,
      needsMoreHistory: false,
    };
  }

  if (!historyComplete) {
    return {
      mode: 'pinned',
      selected: null,
      lineage: [],
      invalidRequested: false,
      needsMoreHistory: true,
    };
  }

  return {
    mode: 'follow-current',
    ...followed,
    invalidRequested: true,
    needsMoreHistory: false,
  };
}

function uniqueBy<T>(items: readonly T[], key: (item: T) => string): T[] {
  const seen = new Set<string>();
  return items.filter((item) => {
    const value = key(item);
    if (seen.has(value)) return false;
    seen.add(value);
    return true;
  });
}

/** Snapshot history and cursor pages overlap at their boundaries. First wins so
 * the freshly polled snapshot remains authoritative for live activation state. */
export function mergeLoopHistories(histories: readonly LoopHistory[]): LoopHistory {
  return {
    definitions: uniqueBy(
      histories.flatMap((history) => history.definitions),
      (definition) => definition.loop_id,
    ),
    activations: uniqueBy(
      histories.flatMap((history) => history.activations),
      (activation) => activation.activation_id,
    ),
    turns: uniqueBy(
      histories.flatMap((history) => history.turns),
      (turn) => turn.turn_id,
    ),
    ignored_events: uniqueBy(
      histories.flatMap((history) => history.ignored_events),
      (event) => event.audit_id,
    ),
    command_outcomes: uniqueBy(
      histories.flatMap((history) => history.command_outcomes),
      (outcome) => outcome.command_id,
    ),
    activations_truncated: histories.some((history) => history.activations_truncated),
    records_truncated: histories.some((history) => history.records_truncated),
  };
}
