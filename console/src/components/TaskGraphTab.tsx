import { useMemo, useRef } from 'react';
import { Braces } from 'lucide-react';
import { Card, CardContent, CardHeader, CardTitle, CardDescription } from '@/components/ui/card';
import { buildHyperGraphModel, type GateBadge } from '@/lib/hyperGraph';
import { computeGraphLayout, type RingLayout } from '@/lib/graphLayout';
import { useMeasuredWidth } from '@/lib/useMeasuredWidth';
import { TaskKindMarker } from '@/components/TaskKindMarker';
import { taskTypeView } from '@/lib/taskType';
import {
  buildGraphInteractionModel,
  graphSelectionEmphasis,
  graphSubjectKey,
  sameGraphSelection,
  type GraphSelectionSubject,
} from '@/lib/graphSelection';
import {
  GraphContainmentBreadcrumbs,
  GraphInspector,
  GraphSemanticFocusOrder,
} from '@/components/GraphSelectionUI';
import { useGraphInteraction } from '@/hooks/useGraphInteraction';
import { formatLoopControlFact } from '@/lib/loopLane';
import { GraphChrome } from '@/components/GraphChrome';
import { GraphGateGlyph } from '@/components/GraphGateGlyph';
import { useGraphCamera } from '@/hooks/useGraphCamera';
import { LoopRegionLayer } from '@/components/LoopRegionLayer';
import {
  authoredTaskNavigation,
  explicitLoopLaneOwnedEdgeIds,
  workflowLoopRegionDefinitions,
} from '@/lib/loopRegionLayout';

const cx = (...a: (string | false | null | undefined)[]) => a.filter(Boolean).join(' ');

// The reserved legacy control variable is implicit only after the complete
// compiled Loop shape has been proven; malformed candidates retain Gate paint.
const LOOP_CONTROL = 'loop_control';

function GateChip({ gate }: { gate: GateBadge }) {
  return (
    <span className={cx('hg-gate', `hg-gate-${gate.kind}`)} data-gate-kind={gate.kind}>
      <GraphGateGlyph kind={gate.kind} />
      <span className="hg-gate-label">{gate.label}</span>
    </span>
  );
}


/**
 * Static Flow painter. The shared model and layout own topology, orthogonal
 * routes, truthful HyperEdge junctions, predicate decisions, and hit paths.
 * This component adds authored labels and type paint only; it never re-walks
 * the source graph or derives painter-local geometry.
 */
export function TaskGraphTab({ definition }: { definition: Record<string, unknown> }) {
  const model = useMemo(() => buildHyperGraphModel(definition), [definition]);
  const loopDefinitions = workflowLoopRegionDefinitions(definition);
  const navigation = useMemo(
    () => authoredTaskNavigation(loopDefinitions, model.topology),
    [loopDefinitions, model.topology],
  );
  const graphHost = useRef<HTMLDivElement>(null);
  const measuredWidth = useMeasuredWidth(graphHost);
  const layout = useMemo(
    () =>
      computeGraphLayout({
        topology: model.topology,
        measuredWidth,
        loopRegions: loopDefinitions,
      }),
    [loopDefinitions, measuredWidth, model.topology],
  );
  const {
    pos,
    width,
    height,
    internalSeg,
    rings,
    regions,
    boundaryRoutes,
    edgeRoutes,
    routes,
    predicateDecisions,
    diagnostics,
  } = layout;
  const visibleDiagnostics = [
    ...diagnostics,
    ...navigation.diagnostics.filter(
      (item) =>
        !diagnostics.some(
          (existing) =>
            existing.code === item.code &&
            existing.subjectId === item.subjectId &&
            existing.message === item.message,
        ),
    ),
  ];
  const interactionModel = useMemo(
    () =>
      buildGraphInteractionModel(model.topology, {
        mode: 'static',
        taskOrder: navigation.taskIds,
        loopRegions: regions,
        boundaryRoutes,
      }),
    [boundaryRoutes, model.topology, navigation.taskIds, regions],
  );
  const interaction = useGraphInteraction(interactionModel);
  const camera = useGraphCamera(measuredWidth, layout, interaction.selectedDescriptor);

  if (model.render.tasks.length === 0) {
    return (
      <Card>
        <CardContent className="space-y-2 p-6 text-sm text-muted-foreground">
          <p>No task graph to display.</p>
          {visibleDiagnostics.map((item, index) => (
            <p
              key={`${item.code}:${item.subjectId ?? 'graph'}:${index}`}
              role="status"
              tabIndex={0}
              data-invalid-loop-metadata={
                item.code === 'invalid-loop-region' ? 'true' : undefined
              }
            >
              {item.message}
            </p>
          ))}
        </CardContent>
      </Card>
    );
  }

  const { nodeIds: activeNodes, edgeIds: activeEdges } = graphSelectionEmphasis(
    interactionModel,
    interaction.activeSubject,
  );
  const selectedTaskId =
    interaction.activeSubject?.kind === 'task' ? interaction.activeSubject.id : null;
  const hasSelection = interaction.activeSubject != null;
  const dimNode = (id: string) => hasSelection && !activeNodes.has(id);
  const dimEdge = (id: string) => hasSelection && !activeEdges.has(id);
  const ringActive = (ring: RingLayout) =>
    (interaction.activeSubject?.kind === 'loop-lane'
      && interaction.activeSubject.id === ring.id)
    || (selectedTaskId != null && ring.members.includes(selectedTaskId))
    || ring.edgeIds.some((id) => activeEdges.has(id));
  const ringDim = (ring: RingLayout) => hasSelection && !ringActive(ring);
  const ringMemberIds = new Set(rings.flatMap((ring) => ring.members));
  const projectedLoopEdgeIds = new Set(rings.flatMap((ring) => ring.edgeIds));
  const explicitLoopOwnedEdgeIds = explicitLoopLaneOwnedEdgeIds(
    regions,
    model.flow.hyperEdges,
  );
  const decisionEdgeIds = new Set(
    predicateDecisions.flatMap((decision) => decision.arms.map((arm) => arm.edgeId)),
  );
  const decisionBySourceRoute = new Map(
    predicateDecisions.map((decision) => [decision.sourceRouteId, decision]),
  );
  const decisionArmByRoute = new Map(
    predicateDecisions.flatMap((decision) =>
      decision.arms.map((arm) => [arm.edgeId, { decision, arm }] as const),
    ),
  );
  const routingAliasByName = new Map(
    model.routingAliases.map((entry) => [entry.name, entry.alias]),
  );
  const boundaryByRouteId = new Map(
    boundaryRoutes.map((boundary) => [boundary.routeId, boundary]),
  );
  const edgeSeg = (edge: { id: string }) => edgeRoutes.get(edge.id);

  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base">Task graph</CardTitle>
        <CardDescription>
          The workflow’s authored topology. Clean legacy Loops use one deterministic cyclic lane;
          their compiled continue Gates remain inspectable but implicit in the lane.
        </CardDescription>
      </CardHeader>
      <CardContent>
        <GraphChrome
          camera={camera}
          routingAliases={model.routingAliases}
          containmentBreadcrumbs={
            <GraphContainmentBreadcrumbs
              model={interactionModel}
              regions={regions}
              interaction={interaction}
              camera={camera}
            />
          }
          selectionNotice={interaction.dismissalReason}
        />
        <GraphSemanticFocusOrder model={interactionModel} interaction={interaction} />

        <div
          ref={graphHost}
          className="hg-viewport"
          data-measured-width={measuredWidth}
          data-camera-scale={camera.camera.scale}
          data-camera-x={camera.camera.x}
          data-camera-y={camera.camera.y}
          style={{ height: camera.viewportHeight }}
          {...camera.pointerHandlers}
        >
          <div
            className="hg-canvas"
            style={{
              width,
              height,
              transform: `translate(${camera.camera.x}px, ${camera.camera.y}px) scale(${camera.camera.scale})`,
            }}
          >
            <svg className="hg-edges" width={width} height={height} viewBox={`0 0 ${width} ${height}`}>
              <defs>
                <marker id="hg-ah" markerWidth="9" markerHeight="9" refX="7" refY="4.5" orient="auto">
                  <path d="M1 1 L7 4.5 L1 8" fill="none" stroke="hsl(var(--muted-foreground))" strokeWidth="1.5" />
                </marker>
                <marker id="hg-ah-a" markerWidth="9" markerHeight="9" refX="7" refY="4.5" orient="auto">
                  <path d="M1 1 L7 4.5 L1 8" fill="none" stroke="hsl(var(--primary))" strokeWidth="1.5" />
                </marker>
              </defs>
              {[...routes.values()].map((route) => {
                if (explicitLoopOwnedEdgeIds.has(route.hyperEdgeId)) return null;
                const decision = decisionBySourceRoute.get(route.id);
                const arm = decisionArmByRoute.get(route.id);
                const boundary = boundaryByRouteId.get(route.id);
                const hyperEdgeSubject: GraphSelectionSubject = interactionModel.byKey.has(
                  `hyperedge:${route.hyperEdgeId}`,
                )
                  ? { kind: 'hyperedge', id: route.hyperEdgeId }
                  : { kind: 'route', id: route.hyperEdgeId };
                const subject: GraphSelectionSubject = boundary
                  ? { kind: 'boundary-route', id: boundary.id }
                  : decision
                    ? { kind: 'predicate-decision', id: decision.id }
                    : arm
                      ? { kind: 'predicate-arm', id: arm.arm.edgeId }
                      : hyperEdgeSubject;
                return (
                  <path
                    key={`${route.id}-hit`}
                    data-hit-path={route.id}
                    data-graph-subject={graphSubjectKey(subject)}
                    d={route.hitPath}
                    fill="none"
                    stroke="transparent"
                    strokeWidth={route.hitWidth}
                    pointerEvents="stroke"
                    role="button"
                    tabIndex={-1}
                    aria-label={
                      interactionModel.byKey.get(graphSubjectKey(subject))?.accessibleName
                    }
                    onMouseEnter={() => interaction.preview(subject)}
                    onMouseLeave={() => interaction.restorePreview(subject)}
                    onClick={(event) => {
                      event.stopPropagation();
                      interaction.select(subject);
                    }}
                  />
                );
              })}
              {/* Proven legacy Loops own one selectable lane. Its transparent
                  hit path follows the same card-interrupted geometry. */}
              {rings.map((ring) => {
                const subject: GraphSelectionSubject = { kind: 'loop-lane', id: ring.id };
                const selectedLane = sameGraphSelection(interaction.selected, subject);
                const emphasizedLane = sameGraphSelection(interaction.activeSubject, subject);
                const stroke = 'hsl(var(--warning) / .7)';
                return (
                  <g
                    key={`loop-${ring.id}`}
                    data-loop-lane={ring.id}
                    data-loop-silhouette={ring.silhouette}
                    data-selected={selectedLane ? 'true' : undefined}
                    opacity={ringDim(ring) ? 0.3 : 1}
                  >
                    <path
                      data-loop-hit={ring.id}
                      data-graph-subject={graphSubjectKey(subject)}
                      d={ring.hitPath}
                      fill="none"
                      stroke="transparent"
                      strokeWidth={12}
                      pointerEvents="stroke"
                      role="button"
                      tabIndex={-1}
                      aria-label={
                        interactionModel.byKey.get(graphSubjectKey(subject))?.accessibleName
                      }
                      onMouseEnter={() => interaction.preview(subject)}
                      onMouseLeave={() => interaction.restorePreview(subject)}
                      onClick={(event) => {
                        event.stopPropagation();
                        interaction.select(subject);
                      }}
                    />
                    {ring.segments.map((segment) => (
                      <path
                        key={segment.edgeId}
                        data-loop-segment={segment.edgeId}
                        data-route-style="legacy-loop"
                        d={segment.path}
                        fill="none"
                        stroke={stroke}
                        strokeWidth={emphasizedLane ? 2 : 1.5}
                        strokeDasharray="4 3"
                      />
                    ))}
                    {ring.chevrons.map((chevron, index) => (
                      <path
                        key={index}
                        data-loop-dir="true"
                        d="M -3 -4.5 L 3 0 L -3 4.5"
                        fill="none"
                        stroke={stroke}
                        strokeWidth={2}
                        strokeLinecap="round"
                        strokeLinejoin="round"
                        transform={`translate(${chevron.x} ${chevron.y}) rotate(${chevron.rotDeg})`}
                      />
                    ))}
                  </g>
                );
              })}
              {/* A qualifying equality fork routes through one layout-only
                  predicate rhombus. Every arm keeps its substrate edge id. */}
              {predicateDecisions.map((decision) => {
                const sourceRoute = routes.get(decision.sourceRouteId);
                if (!sourceRoute) return null;
                const sourceActive = activeEdges.has(decision.sourceRouteId);
                return (
                  <g
                    key={decision.id}
                    data-predicate-decision-routes={decision.routingVar}
                    opacity={dimEdge(decision.sourceRouteId) ? 0.3 : 1}
                  >
                    <path
                      data-decision-source={decision.id}
                      data-route-style="solid"
                      d={sourceRoute.path}
                      fill="none"
                      stroke={sourceActive ? 'hsl(var(--primary))' : 'hsl(var(--muted-foreground) / .55)'}
                      strokeWidth={sourceActive ? 2 : 1.5}
                      markerEnd={`url(#${sourceActive ? 'hg-ah-a' : 'hg-ah'})`}
                    />
                    {decision.arms.map((arm) => {
                      const route = routes.get(arm.edgeId);
                      if (!route) return null;
                      const armActive = activeEdges.has(arm.edgeId);
                      return (
                        <path
                          key={arm.edgeId}
                          data-edge={arm.edgeId}
                          data-decision-arm={arm.label}
                          data-route-style="solid"
                          d={route.path}
                          fill="none"
                          stroke={armActive ? 'hsl(var(--primary))' : 'hsl(var(--muted-foreground) / .55)'}
                          strokeWidth={armActive ? 2 : 1.5}
                          markerEnd={`url(#${armActive ? 'hg-ah-a' : 'hg-ah'})`}
                        />
                      );
                    })}
                  </g>
                );
              })}
              {/* plain dependency edges and serpentine connectors (ring steps
                  have an empty internal path — the circle draws them) */}
              {model.render.edges.map((e) => {
                const hyperEdgeId = routes.get(e.id)?.hyperEdgeId ?? e.id;
                if (decisionEdgeIds.has(e.id) || explicitLoopOwnedEdgeIds.has(hyperEdgeId)) return null;
                const fold = internalSeg.get(e.id);
                const seg = fold ?? edgeRoutes.get(e.id);
                if (!seg || !seg.path) return null;
                const act = activeEdges.has(e.id);
                const projectedLoop = projectedLoopEdgeIds.has(e.id);
                const stroke = act
                  ? 'hsl(var(--primary))'
                  : projectedLoop
                    ? 'hsl(var(--warning) / .7)'
                    : 'hsl(var(--muted-foreground) / .45)';
                return (
                  <path
                    key={e.id}
                    data-edge={e.id}
                    data-serp-kind={fold?.serpKind}
                    data-route-style={projectedLoop ? 'legacy-loop' : 'solid'}
                    data-loop={projectedLoop ? 'true' : undefined}
                    d={seg.path}
                    fill="none"
                    stroke={stroke}
                    strokeWidth={act ? 2 : 1.5}
                    strokeDasharray={projectedLoop ? '4 3' : undefined}
                    strokeOpacity={dimEdge(e.id) ? 0.3 : 1}
                    markerEnd={`url(#${act ? 'hg-ah-a' : 'hg-ah'})`}
                  />
                );
              })}
              <LoopRegionLayer
                regions={regions}
                boundaryRoutes={boundaryRoutes}
                routes={routes}
                arrowMarkerId="hg-ah"
                activeArrowMarkerId="hg-ah-a"
                interactionModel={interactionModel}
                interaction={interaction}
                activeNodeIds={activeNodes}
                activeEdgeIds={activeEdges}
                hasSelection={hasSelection}
              />
            </svg>

            {/* Canonical gate badges stay on 1→1 routes. Predicate decisions
                consume their one qualifying gate; rejected shapes retain all. */}
            {model.render.edges.map((edge) => {
              const hyperEdgeId = routes.get(edge.id)?.hyperEdgeId ?? edge.id;
              if (
                decisionEdgeIds.has(edge.id)
                || edge.gates.length === 0
                || projectedLoopEdgeIds.has(edge.id)
                || explicitLoopOwnedEdgeIds.has(hyperEdgeId)
              ) return null;
              const seg = edgeSeg(edge);
              if (!seg) return null;
              return (
                <div
                  key={`${edge.id}-gates`}
                  data-gate-edge={edge.id}
                  className={cx(
                    'hg-node hg-badgewrap',
                    activeEdges.has(edge.id) && 'preview',
                    dimEdge(edge.id) && 'dim',
                  )}
                  style={{ left: seg.mid.x, top: seg.mid.y - 26 }}
                >
                  {edge.gates.map((gate) => {
                    const subject: GraphSelectionSubject = {
                      kind: 'gate',
                      id: `${edge.id}:gate:${gate.index}`,
                    };
                    return (
                      <button
                        key={gate.index}
                        type="button"
                        className={cx(
                          'hg-gate-target',
                          sameGraphSelection(interaction.selected, subject) && 'sel',
                          interaction.focusedKey === graphSubjectKey(subject) && 'kbd',
                        )}
                        data-graph-subject={graphSubjectKey(subject)}
                        tabIndex={-1}
                        aria-label={
                          interactionModel.byKey.get(graphSubjectKey(subject))?.accessibleName
                        }
                        onMouseEnter={() => interaction.preview(subject)}
                        onMouseLeave={() => interaction.restorePreview(subject)}
                        onClick={(event) => {
                          event.stopPropagation();
                          interaction.select(subject);
                        }}
                      >
                        <GateChip gate={gate} />
                      </button>
                    );
                  })}
                </div>
              );
            })}

            {predicateDecisions.map((decision) => {
              const decisionSubject: GraphSelectionSubject = {
                kind: 'predicate-decision',
                id: decision.id,
              };
              const decisionSelected = sameGraphSelection(
                interaction.selected,
                decisionSubject,
              );
              return (
                <div key={`${decision.id}-labels`}>
                  <button
                    type="button"
                    tabIndex={-1}
                    className={cx(
                      'hg-node hg-decision',
                      decisionSelected && 'sel',
                      interaction.focusedKey === graphSubjectKey(decisionSubject) && 'kbd',
                    )}
                    data-decision={decision.routingVar}
                    data-graph-subject={graphSubjectKey(decisionSubject)}
                    aria-label={
                      interactionModel.byKey.get(graphSubjectKey(decisionSubject))?.accessibleName
                    }
                    title={`${decision.alias} — ${decision.routingVar}`}
                    style={{ left: decision.marker.x, top: decision.marker.y }}
                    onMouseEnter={() => interaction.preview(decisionSubject)}
                    onMouseLeave={() => interaction.restorePreview(decisionSubject)}
                    onClick={() => interaction.select(decisionSubject)}
                  >
                    <span>{decision.alias}</span>
                  </button>
                  {decision.arms.map((arm) => {
                    const route = routes.get(arm.edgeId);
                    const label = route?.label;
                    if (!label) return null;
                    const armSubject: GraphSelectionSubject = {
                      kind: 'predicate-arm',
                      id: arm.edgeId,
                    };
                    const armSelected = sameGraphSelection(interaction.selected, armSubject);
                    return (
                      <button
                        key={`${arm.edgeId}-label`}
                        type="button"
                        tabIndex={-1}
                        className={cx(
                          'hg-node hg-decision-arm',
                          armSelected && 'sel',
                          interaction.focusedKey === graphSubjectKey(armSubject) && 'kbd',
                          dimEdge(arm.edgeId) && 'dim',
                        )}
                        data-decision-arm-label={arm.label}
                        data-graph-subject={graphSubjectKey(armSubject)}
                        title={arm.expression}
                        aria-label={
                          interactionModel.byKey.get(graphSubjectKey(armSubject))?.accessibleName
                        }
                        style={{ left: label.x, top: label.y }}
                        onMouseEnter={() => interaction.preview(armSubject)}
                        onMouseLeave={() => interaction.restorePreview(armSubject)}
                        onClick={() => interaction.select(armSubject)}
                      >
                        {arm.label}
                      </button>
                    );
                  })}
                </div>
              );
            })}

            {/* Unboxed Loop control fact: paint-only annotation, never a
                HyperNode, badge, card, or independent selection identity. */}
            {rings.map((ring) => (
              <div
                key={`loop-fact-${ring.id}`}
                className={cx('hg-node hg-loop-fact', ringDim(ring) && 'dim')}
                style={{ left: ring.controlPoint.x, top: ring.controlPoint.y }}
              >
                <span
                  className="hg-loopctl"
                  data-loop-control-fact={ring.id}
                  title={`${ring.canonicalExpression}; exit when ${ring.doneExpression}`}
                >
                  <span>{formatLoopControlFact(ring.alias)}</span>
                </span>
              </div>
            ))}

            {/* A true HyperEdge has one semantic junction. Gates replace its
                graphite dot rather than appearing beside a second junction. */}
            {model.render.junctions.map((junction) => {
              if (explicitLoopOwnedEdgeIds.has(junction.edgeId)) return null;
              const point = pos[junction.id];
              if (!point) return null;
              const doneRing = rings.find((ring) => ring.doneEdgeId === junction.edgeId);
              const subject: GraphSelectionSubject = { kind: 'hyperedge', id: junction.edgeId };
              const junctionSelected = sameGraphSelection(interaction.selected, subject);
              return (
                <div
                  key={junction.id}
                  role="button"
                  data-junction={junction.edgeId}
                  data-loop-done={doneRing?.id}
                  data-graph-subject={graphSubjectKey(subject)}
                  aria-label={
                    interactionModel.byKey.get(graphSubjectKey(subject))?.accessibleName
                      ?? `HyperEdge ${junction.edgeId}`
                  }
                  className={cx(
                    'hg-node hg-jwrap',
                    doneRing && 'hg-loop-done',
                    junctionSelected && 'sel',
                    interaction.focusedKey === graphSubjectKey(subject) && 'kbd',
                    dimNode(junction.id) && 'dim',
                  )}
                  style={{ left: point.x, top: point.y }}
                  onMouseEnter={() => interaction.preview(subject)}
                  onMouseLeave={() => interaction.restorePreview(subject)}
                  onClick={() => interaction.select(subject)}
                >
                  {doneRing ? (
                    <>
                      <span className="hg-loop-done-rhombus"><span>{doneRing.alias}</span></span>
                      <span className="hg-loop-done-value">done</span>
                    </>
                  ) : junction.gates.length > 0 ? (
                    junction.gates.map((gate) => {
                      const gateSubject: GraphSelectionSubject = {
                        kind: 'gate',
                        id: `${junction.edgeId}:gate:${gate.index}`,
                      };
                      return (
                        <button
                          key={gate.index}
                          type="button"
                          className={cx(
                            'hg-gate-target',
                            sameGraphSelection(interaction.selected, gateSubject) && 'sel',
                            interaction.focusedKey === graphSubjectKey(gateSubject) && 'kbd',
                          )}
                          data-graph-subject={graphSubjectKey(gateSubject)}
                          tabIndex={-1}
                          aria-label={
                            interactionModel.byKey.get(graphSubjectKey(gateSubject))?.accessibleName
                          }
                          onMouseEnter={(event) => {
                            event.stopPropagation();
                            interaction.preview(gateSubject);
                          }}
                          onMouseLeave={(event) => {
                            event.stopPropagation();
                            interaction.restorePreview(gateSubject);
                          }}
                          onClick={(event) => {
                            event.stopPropagation();
                            interaction.select(gateSubject);
                          }}
                        >
                          <GateChip gate={gate} />
                        </button>
                      );
                    })
                  ) : (
                    <span className="hg-jdot" />
                  )}
                </div>
              );
            })}

            {/* task nodes */}
            {model.render.tasks.map((t) => {
              const p = pos[t.id];
              if (!p) return null;
              const subject: GraphSelectionSubject = { kind: 'task', id: t.id };
              const selectedTask = sameGraphSelection(interaction.selected, subject);
              const kind = taskTypeView(t.taskType);
              return (
                <button
                  key={t.id}
                  type="button"
                  tabIndex={-1}
                  data-task={t.id}
                  data-task-kind={kind.kind ?? 'invalid'}
                  data-graph-subject={graphSubjectKey(subject)}
                  className={cx(
                    'hg-node hg-task',
                    selectedTask && 'sel',
                    interaction.focusedKey === graphSubjectKey(subject) && 'kbd',
                    dimNode(t.id) && 'dim',
                  )}
                  style={{ left: p.x, top: p.y, width: p.width, height: p.height }}
                  aria-label={
                    interactionModel.byKey.get(graphSubjectKey(subject))?.accessibleName
                  }
                  onMouseEnter={() => interaction.preview(subject)}
                  onMouseLeave={() => interaction.restorePreview(subject)}
                  onClick={() => interaction.select(subject)}
                >
                  <span className="hg-meta">
                    <span className="hg-title-row">
                      <span className="hg-name">{t.name}</span>
                      <TaskKindMarker view={kind} />
                      <span className="hg-var-rail">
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
                  </span>
                </button>
              );
            })}
          </div>
        </div>
        <GraphInspector interaction={interaction} />
        {visibleDiagnostics.length > 0 && (
          <div
            className="hg-diagnostics"
            role="status"
            aria-label="Graph diagnostics"
            tabIndex={0}
            data-invalid-loop-metadata={
              visibleDiagnostics.some((item) => item.code === 'invalid-loop-region')
                ? 'true'
                : undefined
            }
          >
            {visibleDiagnostics.map((item, index) => (
              <p key={`${item.code}:${item.subjectId ?? 'graph'}:${index}`}>{item.message}</p>
            ))}
          </div>
        )}
      </CardContent>
    </Card>
  );
}
