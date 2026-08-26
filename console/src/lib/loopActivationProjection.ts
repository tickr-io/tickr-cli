import type {
  LoopActivationSummary,
  LoopHistory,
  LoopTurnRecord,
} from '@/api/client';
import type { LoopActivationSelection } from './loopActivation';
import type { LoopRegionLayout } from './loopRegionLayout';
import type { LoopBoundaryRouteLayout } from './graphLayout';
import type { GraphBoundaryRouteInteractionFacts } from './graphSelection';

export type LoopRegionActivationPaintMode =
  | 'current'
  | 'historical'
  | 'not-activated'
  | 'neutral';

export interface LoopRegionActivationPaint {
  mode: LoopRegionActivationPaintMode;
  activation: LoopActivationSummary | null;
  label: string | null;
}

export type LoopTaskActivationPaintMode =
  | 'active'
  | 'turn'
  | 'not-run'
  | 'not-activated'
  | 'neutral';

export interface LoopTaskActivationPaint {
  mode: LoopTaskActivationPaintMode;
  activation: LoopActivationSummary | null;
  turn: LoopTurnRecord | null;
}

export interface LoopActivationProjection {
  coherent: boolean;
  historical: boolean;
  regions: ReadonlyMap<string, LoopRegionActivationPaint>;
  tasks: ReadonlyMap<string, LoopTaskActivationPaint>;
}

function stateLabel(state: string | null | undefined): string {
  const words = (state ?? '').trim().replaceAll('_', ' ').toLocaleLowerCase();
  return words.length === 0 ? 'Unknown' : `${words[0].toLocaleUpperCase()}${words.slice(1)}`;
}

function activationLabel(
  activation: LoopActivationSummary,
  historical: boolean,
): string {
  const label = `${stateLabel(activation.state)} · iteration ${activation.iteration}`;
  return historical ? `Historical · ${label}` : label;
}

function timestamp(value: string | null | undefined): number {
  if (!value) return 0;
  const parsed = Date.parse(value);
  return Number.isNaN(parsed) ? 0 : parsed;
}

function newestTurn(
  history: LoopHistory,
  activationId: string,
  taskId: string,
): LoopTurnRecord | null {
  const turns = history.turns.filter(
    (turn) => turn.activation_id === activationId && turn.member_id === taskId,
  );
  turns.sort(
    (left, right) =>
      timestamp(right.ended_at) - timestamp(left.ended_at) ||
      timestamp(right.started_at) - timestamp(left.started_at) ||
      right.turn_id.localeCompare(left.turn_id),
  );
  return turns[0] ?? null;
}

function newestActivation(
  left: LoopActivationSummary,
  right: LoopActivationSummary,
): number {
  const leftRunning = left.state?.toLocaleLowerCase() === 'running';
  const rightRunning = right.state?.toLocaleLowerCase() === 'running';
  return (
    Number(rightRunning) - Number(leftRunning) ||
    timestamp(right.ended_at ?? right.started_at) -
      timestamp(left.ended_at ?? left.started_at) ||
    right.activation_id.localeCompare(left.activation_id)
  );
}

function descendantRegionIds(
  rootId: string,
  regions: readonly LoopRegionLayout[],
): Set<string> {
  const descendants = new Set([rootId]);
  let changed = true;
  while (changed) {
    changed = false;
    for (const region of regions) {
      if (
        region.parentId &&
        descendants.has(region.parentId) &&
        !descendants.has(region.id)
      ) {
        descendants.add(region.id);
        changed = true;
      }
    }
  }
  return descendants;
}

function coherentLineage(
  selection: LoopActivationSelection,
  regions: readonly LoopRegionLayout[],
): Map<string, LoopActivationSummary> | null {
  if (!selection.selected || selection.lineage.length === 0) return null;

  const regionById = new Map(regions.map((region) => [region.id, region]));
  const activationByLoop = new Map<string, LoopActivationSummary>();

  for (const [index, activation] of selection.lineage.entries()) {
    const region = regionById.get(activation.loop_id);
    if (!region || activationByLoop.has(activation.loop_id)) return null;

    if (index > 0) {
      const parent = selection.lineage[index - 1];
      if (
        region.parentId !== parent.loop_id ||
        activation.parent_activation_id !== parent.activation_id
      ) {
        return null;
      }
    }

    activationByLoop.set(activation.loop_id, activation);
  }

  if (
    selection.lineage[selection.lineage.length - 1].activation_id !==
    selection.selected.activation_id
  ) {
    return null;
  }

  return activationByLoop;
}

export function buildLoopActivationProjection(input: {
  regions: readonly LoopRegionLayout[];
  taskIds: readonly string[];
  history: LoopHistory | null;
  selection: LoopActivationSelection | null;
}): LoopActivationProjection {
  const { history, regions, selection, taskIds } = input;
  const empty: LoopActivationProjection = {
    coherent: true,
    historical: false,
    regions: new Map(),
    tasks: new Map(),
  };

  if (!history || !selection?.selected || regions.length === 0) return empty;

  const activationByLoop = coherentLineage(selection, regions);
  if (!activationByLoop) {
    return {
      coherent: false,
      historical: selection.mode === 'pinned',
      regions: new Map(),
      tasks: new Map(),
    };
  }

  const historical = selection.mode === 'pinned';
  const scopeRoot = historical
    ? selection.selected.loop_id
    : selection.lineage[0].loop_id;
  const scope = descendantRegionIds(scopeRoot, regions);
  let expanded = true;
  while (expanded) {
    expanded = false;
    for (const region of regions) {
      if (
        !scope.has(region.id) ||
        !region.parentId ||
        activationByLoop.has(region.id)
      ) {
        continue;
      }
      const parentActivation = activationByLoop.get(region.parentId);
      if (!parentActivation) continue;

      const activation = history.activations
        .filter(
          (candidate) =>
            candidate.loop_id === region.id &&
            candidate.parent_activation_id === parentActivation.activation_id,
        )
        .sort(newestActivation)[0];
      if (!activation) continue;

      activationByLoop.set(region.id, activation);
      expanded = true;
    }
  }
  const regionPaints = new Map<string, LoopRegionActivationPaint>();

  for (const region of regions) {
    const activation = activationByLoop.get(region.id) ?? null;
    if (!scope.has(region.id)) {
      regionPaints.set(region.id, { mode: 'neutral', activation: null, label: null });
    } else if (activation) {
      regionPaints.set(region.id, {
        mode: historical ? 'historical' : 'current',
        activation,
        label: activationLabel(activation, historical),
      });
    } else {
      regionPaints.set(region.id, {
        mode: 'not-activated',
        activation: null,
        label: 'Not activated',
      });
    }
  }

  const directOwner = new Map<string, string>();
  for (const region of regions) {
    for (const member of region.directMembers) {
      if (member.kind === 'task') directOwner.set(member.id, region.id);
    }
  }

  const taskPaints = new Map<string, LoopTaskActivationPaint>();
  for (const taskId of taskIds) {
    const ownerId = directOwner.get(taskId);
    if (!ownerId) {
      if (historical) {
        taskPaints.set(taskId, {
          mode: 'neutral',
          activation: null,
          turn: null,
        });
      }
      continue;
    }

    const regionPaint = regionPaints.get(ownerId);
    if (!regionPaint || regionPaint.mode === 'neutral') {
      taskPaints.set(taskId, {
        mode: 'neutral',
        activation: null,
        turn: null,
      });
      continue;
    }
    if (regionPaint.mode === 'not-activated' || !regionPaint.activation) {
      taskPaints.set(taskId, {
        mode: 'not-activated',
        activation: null,
        turn: null,
      });
      continue;
    }

    const activation = regionPaint.activation;
    const turn = newestTurn(history, activation.activation_id, taskId);
    if (turn) {
      taskPaints.set(taskId, { mode: 'turn', activation, turn });
    } else if (
      activation.state?.toLocaleLowerCase() === 'running' &&
      activation.current_member_id === taskId
    ) {
      taskPaints.set(taskId, { mode: 'active', activation, turn: null });
    } else {
      taskPaints.set(taskId, { mode: 'not-run', activation, turn: null });
    }
  }

  return {
    coherent: true,
    historical,
    regions: regionPaints,
    tasks: taskPaints,
  };
}

export function buildLoopBoundaryRouteFacts(
  boundaryRoutes: readonly LoopBoundaryRouteLayout[],
  regionPaints: ReadonlyMap<string, LoopRegionActivationPaint>,
): ReadonlyMap<string, GraphBoundaryRouteInteractionFacts> {
  return new Map(
    boundaryRoutes.map((boundary) => {
      const activation = regionPaints.get(boundary.regionId)?.activation;
      let fact: GraphBoundaryRouteInteractionFacts['fact'];
      if (boundary.kind === 'entry') {
        fact =
          activation == null
            ? 'candidate'
            : boundary.toMemberId === activation.entry_member_id
              ? 'traversed'
              : 'coalesced';
      } else {
        const state = activation?.state.toLocaleLowerCase();
        if (boundary.kind === 'succeeded' && state === 'succeeded') fact = 'Succeeded';
        if (boundary.kind === 'exhausted' && state === 'exhausted') fact = 'Exhausted';
      }
      return [boundary.id, { fact }];
    }),
  );
}
