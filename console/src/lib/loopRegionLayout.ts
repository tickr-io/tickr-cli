import {
  buildLoopLaneGeometry,
  type Box,
  type LoopLaneGeometry,
  type Point,
  type RingLane,
} from './loopLane';
import type { FlowHyperEdge, FlowTopology } from './flowModel';

const HULL_PADDING = 36;
const ROOT_GAP = 76;
const CANVAS_MARGIN = 24;

export type LoopRegionMember =
  | { kind: 'task'; id: string }
  | { kind: 'region'; id: string };

export interface LoopRegionEntry {
  ordinal: number;
  fromTaskId: string;
  to: LoopRegionMember;
}

export interface LoopRegionDefinition {
  id: string;
  name: string;
  parentId: string | null;
  members: LoopRegionMember[];
  entries: LoopRegionEntry[];
  exitTo: LoopRegionMember | null;
  exhaustedTo: LoopRegionMember | null;
}

export interface LoopRegionSegment {
  id: string;
  fromMemberId: string;
  toMemberId: string;
}

export interface LoopRegionLayout extends LoopLaneGeometry {
  id: string;
  name: string;
  parentId: string | null;
  depth: number;
  directMembers: readonly LoopRegionMember[];
  directMemberKeys: readonly string[];
  segmentMembers: readonly LoopRegionSegment[];
  entries: readonly LoopRegionEntry[];
  exitTo: LoopRegionMember | null;
  exhaustedTo: LoopRegionMember | null;
  hull: Box;
  highlightedSegmentId?: string;
}

export function explicitLoopLaneOwnedEdgeIds(
  regions: readonly LoopRegionLayout[],
  edges: readonly FlowHyperEdge[],
): ReadonlySet<string> {
  const regionById = new Map(regions.map((region) => [region.id, region]));
  const tasksByRegion = new Map<string, Set<string>>();
  const regionTasks = (regionId: string): Set<string> => {
    const cached = tasksByRegion.get(regionId);
    if (cached) return cached;
    const tasks = new Set<string>();
    tasksByRegion.set(regionId, tasks);
    for (const member of regionById.get(regionId)?.directMembers ?? []) {
      if (member.kind === 'task') tasks.add(member.id);
      else regionTasks(member.id).forEach((taskId) => tasks.add(taskId));
    }
    return tasks;
  };
  const taskSets = regions.map((region) => regionTasks(region.id));

  return new Set(
    edges
      .filter((edge) => {
        if (edge.kind === 'loop-boundary') return true;
        const endpoints = [...edge.sources, ...edge.targets];
        return (
          endpoints.length > 0 &&
          taskSets.some((tasks) => endpoints.every((endpoint) => tasks.has(endpoint)))
        );
      })
      .map((edge) => edge.id),
  );
}

export interface LoopRegionDiagnostic {
  code: 'invalid-loop-region';
  message: string;
  subjectId?: string;
}

export interface LoopRegionLayoutResult {
  regions: LoopRegionLayout[];
  taskPositions: ReadonlyMap<string, Point>;
  diagnostics: LoopRegionDiagnostic[];
  hasExplicitMetadata: boolean;
}

export interface AuthoredTaskNavigation {
  taskIds: string[];
  diagnostics: LoopRegionDiagnostic[];
}

interface RegionMeasure {
  hull: Box;
}

interface ParsedRegionSet {
  regions: LoopRegionDefinition[];
  diagnostics: LoopRegionDiagnostic[];
  hasExplicitMetadata: boolean;
}


function stringField(record: Record<string, unknown>, ...keys: string[]): string | null {
  for (const key of keys) {
    const value = record[key];
    if (typeof value === 'string' && value.length > 0) return value;
  }
  return null;
}


function parseMember(raw: unknown): LoopRegionMember | null {
  if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) return null;
  const record = raw as Record<string, unknown>;
  const memberValue = record.member;
  const wrapped =
    typeof memberValue === 'object' && memberValue !== null && !Array.isArray(memberValue)
      ? (memberValue as Record<string, unknown>)
      : record;
  const taskId = stringField(wrapped, 'TaskId', 'task_id', 'taskId');
  const regionId = stringField(
    wrapped,
    'ChildLoopId',
    'child_loop_id',
    'childLoopId',
    'loop_id',
    'loopId',
  );

  if (taskId && !regionId) return { kind: 'task', id: taskId };
  if (regionId && !taskId) return { kind: 'region', id: regionId };

  const kind = stringField(wrapped, 'kind', 'type')?.toLowerCase();
  const id = stringField(wrapped, 'id', 'member_id', 'memberId');
  if (kind === 'task' && id) return { kind: 'task', id };
  if ((kind === 'loop' || kind === 'region' || kind === 'child_loop') && id) {
    return { kind: 'region', id };
  }
  return null;
}

function parseEntry(raw: unknown, fallbackOrdinal: number): LoopRegionEntry | null {
  if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) return null;
  const record = raw as Record<string, unknown>;
  const fromTaskId = stringField(record, 'from_task_id', 'fromTaskId');
  const ordinalValue = record.ordinal;
  const ordinal =
    typeof ordinalValue === 'number' && Number.isInteger(ordinalValue) && ordinalValue >= 0
      ? ordinalValue
      : fallbackOrdinal;
  const to = parseMember(record.to);
  return fromTaskId && to ? { ordinal, fromTaskId, to } : null;
}

function invalid(message: string, subjectId?: string): LoopRegionDiagnostic {
  return { code: 'invalid-loop-region', message, subjectId };
}

function parseRegions(raw: unknown, taskIds: ReadonlySet<string>): ParsedRegionSet {
  if (raw == null) return { regions: [], diagnostics: [], hasExplicitMetadata: false };
  if (!Array.isArray(raw)) {
    return {
      regions: [],
      diagnostics: [invalid('Explicit Loop region metadata is not a definition list')],
      hasExplicitMetadata: true,
    };
  }
  if (raw.length === 0) return { regions: [], diagnostics: [], hasExplicitMetadata: false };

  const diagnostics: LoopRegionDiagnostic[] = [];
  const regions: LoopRegionDefinition[] = [];
  for (const item of raw) {
    if (typeof item !== 'object' || item === null || Array.isArray(item)) {
      diagnostics.push(invalid('Explicit Loop region definition is malformed'));
      continue;
    }
    const record = item as Record<string, unknown>;
    const id = stringField(record, 'loop_id', 'loopId', 'id');
    const name = stringField(record, 'name');
    const membersRaw = record.members;
    const entriesRaw = record.entries;
    if (
      !id ||
      !name ||
      !Array.isArray(membersRaw) ||
      membersRaw.length === 0 ||
      (entriesRaw != null && !Array.isArray(entriesRaw))
    ) {
      diagnostics.push(invalid('Explicit Loop region identity or direct membership is incomplete', id ?? undefined));
      continue;
    }
    const members = membersRaw.map(parseMember);
    const entries = (entriesRaw ?? []).map(parseEntry);
    const exitRaw = record.exit_to ?? record.exitTo;
    const exhaustedRaw = record.exhausted_to ?? record.exhaustedTo;
    const exitTo = exitRaw == null ? null : parseMember(exitRaw);
    const exhaustedTo = exhaustedRaw == null ? null : parseMember(exhaustedRaw);
    if (
      members.some((member) => member === null) ||
      entries.some((entry) => entry === null) ||
      (exitRaw != null && exitTo === null) ||
      (exhaustedRaw != null && exhaustedTo === null)
    ) {
      diagnostics.push(invalid(`Loop region ${name} has invalid member or boundary metadata`, id));
      continue;
    }
    const parentId = stringField(record, 'parent_loop_id', 'parentLoopId', 'parent_id', 'parentId');
    regions.push({
      id,
      name,
      parentId,
      members: members as LoopRegionMember[],
      entries: entries as LoopRegionEntry[],
      exitTo,
      exhaustedTo,
    });
  }

  const byId = new Map<string, LoopRegionDefinition>();
  const names = new Set<string>();
  for (const region of regions) {
    if (byId.has(region.id)) diagnostics.push(invalid(`Duplicate Loop region identity ${region.id}`, region.id));
    else byId.set(region.id, region);
    if (names.has(region.name)) diagnostics.push(invalid(`Duplicate Loop region name ${region.name}`, region.id));
    else names.add(region.name);
  }

  const directlyOwnedTasks = new Map<string, string>();
  const childOwners = new Map<string, string>();
  for (const region of regions) {
    const memberKeys = new Set<string>();
    for (const member of region.members) {
      const key = `${member.kind}:${member.id}`;
      if (memberKeys.has(key)) {
        diagnostics.push(invalid(`Loop region ${region.name} repeats direct member ${member.id}`, region.id));
        continue;
      }
      memberKeys.add(key);
      if (member.kind === 'task') {
        if (!taskIds.has(member.id)) {
          diagnostics.push(invalid(`Loop region ${region.name} references missing Task ${member.id}`, region.id));
        }
        const owner = directlyOwnedTasks.get(member.id);
        if (owner && owner !== region.id) {
          diagnostics.push(invalid(`Task ${member.id} is directly owned by more than one Loop region`, region.id));
        } else {
          directlyOwnedTasks.set(member.id, region.id);
        }
      } else {
        if (!byId.has(member.id)) {
          diagnostics.push(invalid(`Loop region ${region.name} references missing child region ${member.id}`, region.id));
        }
        const owner = childOwners.get(member.id);
        if (owner && owner !== region.id) {
          diagnostics.push(invalid(`Child Loop region ${member.id} has more than one parent`, member.id));
        } else {
          childOwners.set(member.id, region.id);
        }
      }
    }
  }

  for (const region of regions) {
    const structuralParent = childOwners.get(region.id) ?? null;
    if (region.parentId !== structuralParent) {
      diagnostics.push(
        invalid(
          `Loop region ${region.name} parent link disagrees with authored containment`,
          region.id,
        ),
      );
    }
  }

  const depthById = new Map<string, number>();
  const visiting = new Set<string>();
  const depthOf = (region: LoopRegionDefinition): number => {
    const cached = depthById.get(region.id);
    if (cached !== undefined) return cached;
    if (visiting.has(region.id)) {
      diagnostics.push(invalid(`Loop region ${region.name} contains a parent cycle`, region.id));
      return 5;
    }
    visiting.add(region.id);
    const parent = region.parentId ? byId.get(region.parentId) : undefined;
    if (region.parentId && !parent) {
      diagnostics.push(invalid(`Loop region ${region.name} has missing parent ${region.parentId}`, region.id));
    }
    const depth = parent ? depthOf(parent) + 1 : 1;
    visiting.delete(region.id);
    depthById.set(region.id, depth);
    if (depth > 4) diagnostics.push(invalid(`Loop region ${region.name} exceeds nesting depth four`, region.id));
    return depth;
  };
  regions.forEach(depthOf);

  return { regions, diagnostics, hasExplicitMetadata: true };
}

/**
 * Produces one camera-independent task traversal for graph focus and both
 * Tasks lists. Valid Loop regions are semantic units: each unit expands
 * depth-first in authored direct-member order. Outside regions, dependency
 * readiness ranks first, authored order breaks same-rank ties, and stable
 * identity is the final tie-break.
 */
export function authoredTaskNavigation(
  definitions: unknown,
  topology: FlowTopology,
): AuthoredTaskNavigation {
  const baseTasks = [...topology.flow.tasks].sort(
    (left, right) =>
      left.authoredIndex - right.authoredIndex || left.id.localeCompare(right.id),
  );
  const fallbackTaskIds = baseTasks.map((task) => task.id);
  const parsed = parseRegions(definitions, new Set(fallbackTaskIds));
  if (parsed.diagnostics.length > 0) {
    return { taskIds: fallbackTaskIds, diagnostics: parsed.diagnostics };
  }

  const regionById = new Map(parsed.regions.map((region) => [region.id, region]));
  const directOwnerByTask = new Map<string, string>();
  for (const region of parsed.regions) {
    for (const member of region.members) {
      if (member.kind === 'task') directOwnerByTask.set(member.id, region.id);
    }
  }

  const rootRegionId = (regionId: string): string => {
    let current = regionById.get(regionId);
    while (current?.parentId) current = regionById.get(current.parentId);
    return current?.id ?? regionId;
  };

  const taskUnitById = new Map<string, string>();
  for (const task of baseTasks) {
    const owner = directOwnerByTask.get(task.id);
    taskUnitById.set(task.id, owner ? `region:${rootRegionId(owner)}` : `task:${task.id}`);
  }

  interface NavigationUnit {
    key: string;
    authoredIndex: number;
    regionId?: string;
    taskId?: string;
  }

  const baseIndexByTask = new Map(baseTasks.map((task, index) => [task.id, index]));
  const units = new Map<string, NavigationUnit>();
  for (const region of parsed.regions) {
    if (region.parentId) continue;
    const key = `region:${region.id}`;
    const memberIndices = [...taskUnitById]
      .filter(([, unitKey]) => unitKey === key)
      .map(([taskId]) => baseIndexByTask.get(taskId) ?? Number.MAX_SAFE_INTEGER);
    units.set(key, {
      key,
      authoredIndex: Math.min(...memberIndices),
      regionId: region.id,
    });
  }
  for (const task of baseTasks) {
    const key = taskUnitById.get(task.id)!;
    if (units.has(key)) continue;
    units.set(key, {
      key,
      authoredIndex: baseIndexByTask.get(task.id) ?? Number.MAX_SAFE_INTEGER,
      taskId: task.id,
    });
  }

  const successors = new Map<string, Set<string>>();
  const indegree = new Map([...units.keys()].map((key) => [key, 0]));
  for (const edge of topology.flow.hyperEdges) {
    if (edge.kind === 'loop') continue;
    for (const source of edge.sources) {
      const sourceUnit = taskUnitById.get(source);
      if (!sourceUnit) continue;
      for (const target of edge.targets) {
        const targetUnit = taskUnitById.get(target);
        if (!targetUnit || targetUnit === sourceUnit) continue;
        const targets = successors.get(sourceUnit) ?? new Set<string>();
        if (targets.has(targetUnit)) continue;
        targets.add(targetUnit);
        successors.set(sourceUnit, targets);
        indegree.set(targetUnit, (indegree.get(targetUnit) ?? 0) + 1);
      }
    }
  }

  const ranks = new Map([...units.keys()].map((key) => [key, 0]));
  const compareUnits = (left: NavigationUnit, right: NavigationUnit): number =>
    (ranks.get(left.key) ?? 0) - (ranks.get(right.key) ?? 0) ||
    left.authoredIndex - right.authoredIndex ||
    left.key.localeCompare(right.key);
  const ready = [...units.values()].filter((unit) => indegree.get(unit.key) === 0);
  const orderedUnits: NavigationUnit[] = [];
  while (ready.length > 0) {
    ready.sort(compareUnits);
    const unit = ready.shift()!;
    orderedUnits.push(unit);
    for (const targetKey of successors.get(unit.key) ?? []) {
      ranks.set(
        targetKey,
        Math.max(ranks.get(targetKey) ?? 0, (ranks.get(unit.key) ?? 0) + 1),
      );
      const nextIndegree = (indegree.get(targetKey) ?? 0) - 1;
      indegree.set(targetKey, nextIndegree);
      if (nextIndegree === 0) ready.push(units.get(targetKey)!);
    }
  }

  const diagnostics = [...parsed.diagnostics];
  const navigationUnits =
    orderedUnits.length === units.size
      ? orderedUnits
      : [...units.values()].sort(
          (left, right) =>
            left.authoredIndex - right.authoredIndex || left.key.localeCompare(right.key),
        );
  if (orderedUnits.length !== units.size) {
    diagnostics.push(
      invalid(
        'Authored task navigation found cyclic topology outside a valid Loop region; using deterministic authored identity order',
      ),
    );
  }

  const expandRegion = (regionId: string, taskIds: string[]): void => {
    const region = regionById.get(regionId);
    if (!region) return;
    for (const member of region.members) {
      if (member.kind === 'task') taskIds.push(member.id);
      else expandRegion(member.id, taskIds);
    }
  };

  const taskIds: string[] = [];
  for (const unit of navigationUnits) {
    if (unit.regionId) expandRegion(unit.regionId, taskIds);
    else if (unit.taskId) taskIds.push(unit.taskId);
  }
  const seen = new Set(taskIds);
  for (const task of baseTasks) {
    if (!seen.has(task.id)) taskIds.push(task.id);
  }

  return { taskIds, diagnostics };
}

function memberKey(member: LoopRegionMember): string {
  return `${member.kind}:${member.id}`;
}

function laneFor(region: LoopRegionDefinition): RingLane {
  const members = region.members.map(memberKey);
  const edgeIds = members.map((_, index) => `loop-region:${region.id}:segment:${index}`);
  return {
    id: `loop-region:${region.id}`,
    members,
    edgeIds,
    backEdgeId: edgeIds[edgeIds.length - 1],
    producerId: '',
    routingVariable: '',
    alias: region.name,
    canonicalExpression: '',
    doneEdgeId: '',
    doneExpression: '',
  };
}

function paddedHull(bounds: Box): Box {
  return {
    x: bounds.x,
    y: bounds.y,
    width: bounds.width + HULL_PADDING * 2,
    height: bounds.height + HULL_PADDING * 2,
  };
}

export function layoutExplicitLoopRegions(input: {
  definitions: unknown;
  taskBoxes: Readonly<Record<string, Box>>;
  measuredWidth: number;
  taskOrder?: readonly string[];
  activeMemberByLoop?: ReadonlyMap<string, string>;
}): LoopRegionLayoutResult {
  const parsed = parseRegions(input.definitions, new Set(Object.keys(input.taskBoxes)));
  if (parsed.diagnostics.length > 0) {
    return {
      regions: [],
      taskPositions: new Map(),
      diagnostics: parsed.diagnostics,
      hasExplicitMetadata: parsed.hasExplicitMetadata,
    };
  }
  if (!parsed.hasExplicitMetadata) {
    return {
      regions: [],
      taskPositions: new Map(),
      diagnostics: [],
      hasExplicitMetadata: false,
    };
  }

  const byId = new Map(parsed.regions.map((region) => [region.id, region]));
  const depthById = new Map<string, number>();
  const measures = new Map<string, RegionMeasure>();

  const depthOf = (region: LoopRegionDefinition): number => {
    const cached = depthById.get(region.id);
    if (cached !== undefined) return cached;
    const depth = region.parentId ? depthOf(byId.get(region.parentId)!) + 1 : 1;
    depthById.set(region.id, depth);
    return depth;
  };

  const measure = (region: LoopRegionDefinition): RegionMeasure => {
    const cached = measures.get(region.id);
    if (cached) return cached;
    const memberBoxes = new Map<string, Box>();
    for (const member of region.members) {
      if (member.kind === 'task') {
        const task = input.taskBoxes[member.id];
        memberBoxes.set(memberKey(member), { x: 0, y: 0, width: task.width, height: task.height });
      } else {
        const child = measure(byId.get(member.id)!);
        memberBoxes.set(memberKey(member), { x: 0, y: 0, width: child.hull.width, height: child.hull.height });
      }
    }
    const geometry = buildLoopLaneGeometry(laneFor(region), memberBoxes, { x: 0, y: 0 });
    const result = { hull: paddedHull(geometry.bounds) };
    measures.set(region.id, result);
    return result;
  };

  const roots = parsed.regions.filter((region) => region.parentId === null);
  roots.forEach(measure);


  const layouts: LoopRegionLayout[] = [];
  const taskPositions = new Map<string, Point>();

  const place = (region: LoopRegionDefinition, desiredHullCenter: Point): void => {
    const measured = measure(region);
    const laneCenter = {
      x: desiredHullCenter.x - measured.hull.x,
      y: desiredHullCenter.y - measured.hull.y,
    };
    const memberBoxes = new Map<string, Box>();
    for (const member of region.members) {
      if (member.kind === 'task') {
        const task = input.taskBoxes[member.id];
        memberBoxes.set(memberKey(member), { x: 0, y: 0, width: task.width, height: task.height });
      } else {
        const child = measure(byId.get(member.id)!);
        memberBoxes.set(memberKey(member), { x: 0, y: 0, width: child.hull.width, height: child.hull.height });
      }
    }

    const lane = laneFor(region);
    const geometry = buildLoopLaneGeometry(lane, memberBoxes, laneCenter);
    const segmentMembers = region.members.map((member, index) => ({
      id: lane.edgeIds[index],
      fromMemberId: member.id,
      toMemberId: region.members[(index + 1) % region.members.length].id,
    }));
    const activeMemberId = input.activeMemberByLoop?.get(region.id);
    const highlightedSegmentId = activeMemberId
      ? segmentMembers.find((segment) => segment.toMemberId === activeMemberId)?.id
      : undefined;
    const hull = paddedHull(geometry.bounds);

    layouts.push({
      ...geometry,
      id: region.id,
      name: region.name,
      parentId: region.parentId,
      depth: depthOf(region),
      directMembers: region.members,
      directMemberKeys: lane.members,
      segmentMembers,
      entries: region.entries,
      exitTo: region.exitTo,
      exhaustedTo: region.exhaustedTo,
      hull,
      highlightedSegmentId,
    });

    for (const member of region.members) {
      const position = geometry.memberPositions.get(memberKey(member))!;
      if (member.kind === 'task') taskPositions.set(member.id, position);
      else place(byId.get(member.id)!, position);
    }
  };

  const rootByTask = new Map<string, string>();
  const collectRootTasks = (region: LoopRegionDefinition, rootId: string): void => {
    for (const member of region.members) {
      if (member.kind === 'task') rootByTask.set(member.id, rootId);
      else collectRootTasks(byId.get(member.id)!, rootId);
    }
  };
  roots.forEach((root) => collectRootTasks(root, root.id));

  const orderedIds = [
    ...(input.taskOrder ?? []),
    ...Object.keys(input.taskBoxes),
  ];
  const seenUnits = new Set<string>();
  const units: Array<{
    kind: 'task' | 'region';
    id: string;
    width: number;
    height: number;
  }> = [];
  for (const taskId of orderedIds) {
    const rootId = rootByTask.get(taskId);
    const key = rootId ? `region:${rootId}` : `task:${taskId}`;
    if (seenUnits.has(key)) continue;
    const footprint = rootId
      ? measure(byId.get(rootId)!).hull
      : input.taskBoxes[taskId];
    if (!footprint) continue;
    seenUnits.add(key);
    units.push({
      kind: rootId ? 'region' : 'task',
      id: rootId ?? taskId,
      width: footprint.width,
      height: footprint.height,
    });
  }

  const availableWidth = Math.max(1, input.measuredWidth - CANVAS_MARGIN * 2);
  let rowTop = CANVAS_MARGIN;
  let pendingOrdinary: typeof units = [];

  const placeOrdinaryZone = (): void => {
    if (pendingOrdinary.length === 0) return;
    const rows: typeof units[] = [];
    let row: typeof units = [];
    let rowWidth = 0;
    for (const unit of pendingOrdinary) {
      const nextWidth = row.length === 0
        ? unit.width
        : rowWidth + ROOT_GAP + unit.width;
      if (row.length > 0 && nextWidth > availableWidth) {
        rows.push(row);
        row = [];
        rowWidth = 0;
      }
      row.push(unit);
      rowWidth = row.length === 1 ? unit.width : rowWidth + ROOT_GAP + unit.width;
    }
    if (row.length > 0) rows.push(row);

    rows.forEach((authoredRow, rowIndex) => {
      const rowHeight = Math.max(...authoredRow.map((unit) => unit.height));
      const totalWidth = authoredRow.reduce(
        (sum, unit) => sum + unit.width,
        ROOT_GAP * Math.max(0, authoredRow.length - 1),
      );
      const visualRow = rowIndex % 2 === 0
        ? authoredRow
        : [...authoredRow].reverse();
      let left = Math.max(CANVAS_MARGIN, (input.measuredWidth - totalWidth) / 2);
      for (const unit of visualRow) {
        taskPositions.set(unit.id, {
          x: left + unit.width / 2,
          y: rowTop + rowHeight / 2,
        });
        left += unit.width + ROOT_GAP;
      }
      rowTop += rowHeight + ROOT_GAP;
    });
    pendingOrdinary = [];
  };

  for (const unit of units) {
    if (unit.kind === 'task') {
      pendingOrdinary.push(unit);
      continue;
    }
    placeOrdinaryZone();
    place(byId.get(unit.id)!, {
      x: Math.max(CANVAS_MARGIN + unit.width / 2, input.measuredWidth / 2),
      y: rowTop + unit.height / 2,
    });
    rowTop += unit.height + ROOT_GAP;
  }
  placeOrdinaryZone();

  return {
    regions: layouts,
    taskPositions,
    diagnostics: [],
    hasExplicitMetadata: true,
  };
}

export function workflowLoopRegionDefinitions(
  definition: Record<string, unknown> | undefined,
): unknown {
  return definition?.loop_regions ?? definition?.loopRegions;
}
