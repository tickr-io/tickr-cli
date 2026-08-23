/**
 * Display-only predicate-branch normalization shared by the static and live
 * graph painters. It recognizes only a provably simple exclusive fork:
 * every visible outgoing edge from one producer is a 1→1, non-loop,
 * single-gate equality predicate over the same declared routing variable.
 * Anything less certain stays in the canonical edge + gate rendering.
 */

export interface RoutingVariableAlias {
  name: string;
  alias: string;
  /** Present only on the live instance graph. */
  currentValue?: unknown;
}

export interface PredicateConditionInput {
  routingVar: string;
  op: string;
  value: unknown;
  expression?: string;
  state?: string;
}

export interface PredicateBranchEdgeInput {
  id: string;
  sources: string[];
  targets: string[];
  isLoop: boolean;
  /** Null means the gate is not a predicate. Length remains the real gate count. */
  gates: Array<PredicateConditionInput | null>;
}

export interface PredicateDecisionArm {
  edgeId: string;
  target: string;
  label: string;
  expression: string;
  state?: string;
}

export interface PredicateDecision {
  /** A UI-only layout identity; never presented as a runtime HyperNode. */
  id: string;
  source: string;
  routingVar: string;
  alias: string;
  arms: PredicateDecisionArm[];
}
function routingValuePayload(value: unknown): unknown {
  let payload = value;
  while (payload && typeof payload === 'object' && !Array.isArray(payload)) {
    const record = payload as Record<string, unknown>;
    if ('kind' in record && 'value' in record) {
      payload = record.value;
      continue;
    }
    const entries = Object.entries(record);
    if (entries.length !== 1) break;
    payload = entries[0][1];
  }
  return payload;
}

function stableValueKey(value: unknown): string {
  const payload = routingValuePayload(value);
  if (payload && typeof payload === 'object') {
    const sorted = Object.fromEntries(Object.entries(payload as Record<string, unknown>).sort(([a], [b]) => a.localeCompare(b)));
    return JSON.stringify(sorted);
  }
  return JSON.stringify(payload);
}

export function formatRoutingValue(value: unknown, quoteStrings = true): string {
  const payload = routingValuePayload(value);
  if (typeof payload === 'string') return quoteStrings ? JSON.stringify(payload) : payload;
  if (payload === undefined) return 'unset';
  const encoded = JSON.stringify(payload);
  return encoded ?? String(payload);
}

export function buildRoutingVariableAliases(
  names: string[],
  currentValues: Record<string, unknown> = {},
): RoutingVariableAlias[] {
  return [...new Set(names)]
    .sort((a, b) => a.localeCompare(b))
    .map((name, index) => ({
      name,
      alias: `R${index + 1}`,
      ...((name in currentValues) ? { currentValue: currentValues[name] } : {}),
    }));
}

function operatorLabel(op: string): string {
  const normalized = op.toLowerCase();
  if (normalized === 'eq' || normalized === 'equals' || normalized === '==') return '==';
  return op;
}

function isEquality(op: string): boolean {
  const normalized = op.toLowerCase();
  return normalized === 'eq' || normalized === 'equals' || normalized === '==';
}

/**
 * Detect compactable predicate forks. The all-outgoing-edges check is the
 * honesty boundary: a mixed fan-out must not be made to look exclusive.
 */
export function detectPredicateDecisions(
  edges: PredicateBranchEdgeInput[],
  producerRoutingVars: Map<string, Set<string>>,
  aliases: RoutingVariableAlias[],
): PredicateDecision[] {
  const aliasByName = new Map(aliases.map((entry) => [entry.name, entry.alias]));
  const sourceIds = new Set(edges.flatMap((edge) => edge.sources));
  const decisions: PredicateDecision[] = [];

  for (const source of [...sourceIds].sort()) {
    const outgoing = edges.filter((edge) => edge.sources.includes(source));
    if (outgoing.length < 2) continue;
    if (
      outgoing.some(
        (edge) =>
          edge.isLoop ||
          edge.sources.length !== 1 ||
          edge.targets.length !== 1 ||
          edge.gates.length !== 1 ||
          edge.gates[0] == null ||
          !isEquality(edge.gates[0].op),
      )
    ) {
      continue;
    }

    const conditions = outgoing.map((edge) => edge.gates[0]!);
    const routingVar = conditions[0].routingVar;
    if (!routingVar || conditions.some((condition) => condition.routingVar !== routingVar)) continue;
    if (!producerRoutingVars.get(source)?.has(routingVar)) continue;

    const valueKeys = conditions.map((condition) => stableValueKey(condition.value));
    if (new Set(valueKeys).size !== valueKeys.length) continue;

    const alias = aliasByName.get(routingVar);
    if (!alias) continue;
    decisions.push({
      id: `decision:${source}:${routingVar}`,
      source,
      routingVar,
      alias,
      arms: outgoing.map((edge, index) => {
        const condition = conditions[index];
        const expression =
          condition.expression ??
          `${routingVar} ${operatorLabel(condition.op)} ${formatRoutingValue(condition.value)}`;
        return {
          edgeId: edge.id,
          target: edge.targets[0],
          label: formatRoutingValue(condition.value, false),
          expression,
          state: condition.state,
        };
      }),
    });
  }

  return decisions;
}
