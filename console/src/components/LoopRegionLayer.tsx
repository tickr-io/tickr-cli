import type {
  LoopBoundaryRouteLayout,
  RouteGeometry,
} from '@/lib/graphLayout';
import type { LoopRegionLayout } from '@/lib/loopRegionLayout';
import type { LoopRegionActivationPaint } from '@/lib/loopActivationProjection';
import {
  graphSubjectKey,
  sameGraphSelection,
  type GraphBoundaryRouteInteractionFacts,
  type GraphInteractionModel,
  type GraphSelectionSubject,
} from '@/lib/graphSelection';
import type { GraphInteractionController } from '@/hooks/useGraphInteraction';

export function LoopRegionLayer({
  regions,
  boundaryRoutes,
  routes,
  boundaryFacts,
  activationPaints,
  interactionModel,
  interaction,
  activeNodeIds,
  activeEdgeIds,
  hasSelection,
}: {
  regions: readonly LoopRegionLayout[];
  boundaryRoutes: readonly LoopBoundaryRouteLayout[];
  routes: ReadonlyMap<string, RouteGeometry>;
  boundaryFacts?: ReadonlyMap<string, GraphBoundaryRouteInteractionFacts>;
  activationPaints?: ReadonlyMap<string, LoopRegionActivationPaint>;
  interactionModel: GraphInteractionModel;
  interaction: GraphInteractionController;
  activeNodeIds: ReadonlySet<string>;
  activeEdgeIds: ReadonlySet<string>;
  hasSelection: boolean;
}) {
  return (
    <g data-loop-region-layer="true">
      {regions.map((region) => {
        const paint = activationPaints?.get(region.id);
        const subject: GraphSelectionSubject = { kind: 'loop-region', id: region.id };
        const selected = sameGraphSelection(interaction.selected, subject);
        const emphasized =
          sameGraphSelection(interaction.activeSubject, subject) ||
          activeNodeIds.has(region.id);
        return (
          <g
            key={`region-hull:${region.id}`}
            data-loop-region={region.id}
            data-loop-region-depth={region.depth}
            data-loop-direct-member-count={region.directMembers.length}
            data-loop-silhouette={region.silhouette}
            data-loop-activation-paint={paint?.mode}
            data-loop-activation-id={paint?.activation?.activation_id}
            data-selected={selected ? 'true' : undefined}
            opacity={hasSelection && !emphasized ? 0.3 : 1}
          >
            <rect
              data-loop-region-hit={region.id}
              data-graph-subject={graphSubjectKey(subject)}
              x={region.hull.x - region.hull.width / 2}
              y={region.hull.y - region.hull.height / 2}
              width={region.hull.width}
              height={region.hull.height}
              rx={region.depth === 1 ? 22 : 18}
              fill="transparent"
              stroke="transparent"
              pointerEvents="all"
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
            <rect
              data-loop-region-hull={region.id}
              x={region.hull.x - region.hull.width / 2}
              y={region.hull.y - region.hull.height / 2}
              width={region.hull.width}
              height={region.hull.height}
              rx={region.depth === 1 ? 22 : 18}
              fill="hsl(var(--card) / .12)"
              stroke={
                emphasized
                  ? 'hsl(var(--primary))'
                  : 'hsl(var(--muted-foreground) / .62)'
              }
              strokeWidth={emphasized ? 2 : 1.25}
              pointerEvents="none"
            />
            <text
              data-loop-region-name={region.id}
              x={region.hull.x - region.hull.width / 2 + 18}
              y={region.hull.y - region.hull.height / 2 + 24}
              fill="hsl(var(--foreground) / .82)"
              fontSize={12}
              fontWeight={600}
              pointerEvents="none"
            >
              {region.name}
            </text>
            {paint?.label && (
              <text
                data-loop-region-fact={region.id}
                x={region.hull.x + region.hull.width / 2 - 18}
                y={region.hull.y - region.hull.height / 2 + 24}
                textAnchor="end"
                fill="hsl(var(--muted-foreground))"
                fontSize={10}
                fontWeight={500}
                pointerEvents="none"
              >
                {paint.label}
              </text>
            )}
          </g>
        );
      })}
      {regions.map((region) => {
        const paint = activationPaints?.get(region.id);
        const neutral =
          paint?.mode === 'neutral' || paint?.mode === 'not-activated';
        const subject: GraphSelectionSubject = { kind: 'loop-lane', id: region.id };
        const selected = sameGraphSelection(interaction.selected, subject);
        const emphasized =
          sameGraphSelection(interaction.activeSubject, subject) ||
          region.segments.some((segment) => activeEdgeIds.has(segment.edgeId));
        return (
          <g
            key={`region-lane:${region.id}`}
            data-loop-region-lane={region.id}
            data-loop-activation-paint={paint?.mode}
            data-selected={selected ? 'true' : undefined}
            opacity={hasSelection && !emphasized ? 0.3 : 1}
          >
            <path
              data-loop-region-lane-hit={region.id}
              data-graph-subject={graphSubjectKey(subject)}
              d={region.hitPath}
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
            {region.segments.map((segment, index) => {
              const highlighted = segment.edgeId === region.highlightedSegmentId;
              const members = region.segmentMembers[index];
              return (
                <path
                  key={segment.edgeId}
                  data-loop-region-segment={segment.edgeId}
                  data-loop-region-from={members.fromMemberId}
                  data-loop-region-to={members.toMemberId}
                  data-current-segment={highlighted ? 'true' : undefined}
                  d={segment.path}
                  fill="none"
                  stroke={
                    emphasized
                      ? 'hsl(var(--primary))'
                      : highlighted
                        ? 'hsl(var(--info))'
                        : neutral
                          ? 'hsl(var(--muted-foreground) / .45)'
                          : 'hsl(var(--warning) / .72)'
                  }
                  strokeWidth={emphasized || highlighted ? 2 : 1.5}
                  strokeDasharray={emphasized || highlighted ? undefined : '4 3'}
                  pointerEvents="none"
                />
              );
            })}
            {region.chevrons.map((chevron, index) => (
              <path
                key={`${region.id}:direction:${index}`}
                data-loop-region-direction={region.id}
                d="M -3 -4.5 L 3 0 L -3 4.5"
                fill="none"
                stroke={
                  emphasized
                    ? 'hsl(var(--primary))'
                    : neutral
                      ? 'hsl(var(--muted-foreground) / .5)'
                      : 'hsl(var(--warning) / .8)'
                }
                strokeWidth={2}
                strokeLinecap="round"
                strokeLinejoin="round"
                transform={`translate(${chevron.x} ${chevron.y}) rotate(${chevron.rotDeg})`}
                pointerEvents="none"
              />
            ))}
          </g>
        );
      })}
      {boundaryRoutes.map((boundary) => {
        const route = routes.get(boundary.routeId);
        if (!route) return null;
        const subject: GraphSelectionSubject = {
          kind: 'boundary-route',
          id: boundary.id,
        };
        const selected = sameGraphSelection(interaction.selected, subject);
        const emphasized =
          sameGraphSelection(interaction.activeSubject, subject) ||
          activeEdgeIds.has(boundary.routeId);
        const fact = boundaryFacts?.get(boundary.id)?.fact;
        const label = fact ?? boundary.label.text;
        const stroke =
          boundary.kind === 'entry'
            ? 'hsl(var(--info) / .78)'
            : boundary.kind === 'succeeded'
              ? 'hsl(var(--success) / .78)'
              : 'hsl(var(--warning) / .82)';
        const [straightFrom, straightTo] = boundary.labelStraight;
        return (
          <g
            key={boundary.id}
            data-loop-boundary-route={boundary.id}
            data-loop-boundary-route-id={boundary.routeId}
            data-loop-boundary-kind={boundary.kind}
            data-loop-boundary-fact={fact}
            data-loop-boundary-crossing={boundary.crossingSide}
            data-loop-boundary-bridges={route.bridges.length}
            data-selected={selected ? 'true' : undefined}
            opacity={hasSelection && !emphasized ? 0.3 : 1}
          >
            <path
              data-loop-boundary-hit={boundary.id}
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
            <path
              data-loop-boundary-path={boundary.id}
              d={route.path}
              fill="none"
              stroke={emphasized ? 'hsl(var(--primary))' : stroke}
              strokeWidth={emphasized ? 2.5 : 1.75}
              pointerEvents="none"
            />
            <path
              data-loop-boundary-label-straight={boundary.id}
              d={`M ${straightFrom.x} ${straightFrom.y} L ${straightTo.x} ${straightTo.y}`}
              fill="none"
              stroke={emphasized ? 'hsl(var(--primary))' : stroke}
              strokeWidth={emphasized ? 2.5 : 1.75}
              pointerEvents="none"
            />
            <circle
              data-loop-boundary-port={boundary.port.id}
              data-graph-subject={graphSubjectKey(subject)}
              cx={boundary.port.x}
              cy={boundary.port.y}
              r={4.5}
              fill="hsl(var(--card))"
              stroke={emphasized ? 'hsl(var(--primary))' : stroke}
              strokeWidth={2}
              pointerEvents="all"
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
            <g
              data-loop-boundary-label={boundary.id}
              transform={`translate(${boundary.label.x} ${boundary.label.y})`}
              pointerEvents="none"
            >
              <rect
                x={-boundary.label.width / 2}
                y={-boundary.label.height / 2}
                width={boundary.label.width}
                height={boundary.label.height}
                rx={boundary.label.height / 2}
                fill="hsl(var(--card) / .96)"
                stroke={emphasized ? 'hsl(var(--primary))' : stroke}
                strokeWidth={1}
              />
              <text
                textAnchor="middle"
                dominantBaseline="central"
                fill="hsl(var(--foreground))"
                fontSize={10}
                fontWeight={600}
              >
                {label}
              </text>
            </g>
          </g>
        );
      })}
    </g>
  );
}
