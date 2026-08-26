import {
  activateGraphSelection,
  graphContainmentPath,
  graphSubjectKey,
  type GraphInteractionModel,
  type GraphSemanticSubject,
} from '@/lib/graphSelection';
import type { GraphCameraController } from '@/hooks/useGraphCamera';
import type { LoopRegionLayout } from '@/lib/loopRegionLayout';
import type { GraphInteractionController } from '@/hooks/useGraphInteraction';


export function GraphSemanticFocusOrder({
  model,
  interaction,
  onActivate,
}: {
  model: GraphInteractionModel;
  interaction: GraphInteractionController;
  onActivate?: (subject: GraphSemanticSubject) => void;
}) {

  return (
    <div className="hg-focus-order" aria-label="Graph semantic focus order">
      {model.subjects.map((subject, index) => {
        const activate = subject.destination && onActivate
          ? () => onActivate(subject)
          : undefined;
        return (
          <button
            key={subject.key}
            type="button"
            className="hg-focus-proxy"
            data-graph-subject={subject.key}
            data-graph-focus-order={index + 1}
            aria-label={subject.accessibleName}
            onFocus={() => interaction.focus(subject.selection)}
            onBlur={() => interaction.blur(subject.selection)}
            onClick={() => interaction.select(subject.selection)}
            onKeyDown={(event) =>
              activateGraphSelection(
                event,
                () => interaction.select(subject.selection),
                activate,
              )
            }
          />
        );
      })}
    </div>
  );
}

export function GraphContainmentBreadcrumbs({
  model,
  regions,
  interaction,
  camera,
}: {
  model: GraphInteractionModel;
  regions: readonly LoopRegionLayout[];
  interaction: GraphInteractionController;
  camera: GraphCameraController;
}) {
  const path = graphContainmentPath(regions, interaction.selectedDescriptor);
  return (
    <nav
      className="hg-containment-breadcrumbs"
      aria-label="Containment breadcrumbs"
      data-graph-containment-breadcrumbs
    >
      <button
        type="button"
        data-graph-breadcrumb="workflow"
        onClick={() => {
          interaction.clear();
          camera.fit();
        }}
      >
        Workflow
      </button>
      {path.map((region, index) => {
        const selection = { kind: 'loop-region' as const, id: region.id };
        const descriptor = model.byKey.get(graphSubjectKey(selection));
        return (
          <span key={region.id} className="hg-containment-step">
            <span aria-hidden>›</span>
            <button
              type="button"
              data-graph-breadcrumb={region.id}
              aria-current={index === path.length - 1 ? 'location' : undefined}
              onClick={() => {
                interaction.select(selection);
                if (descriptor) camera.fitSubject(descriptor);
              }}
            >
              {region.name}
            </button>
          </span>
        );
      })}
    </nav>
  );
}

export function GraphInspector({
  interaction,
  onActivate,
}: {
  interaction: GraphInteractionController;
  onActivate?: (subject: GraphSemanticSubject) => void;
}) {
  const subject = interaction.selectedDescriptor;
  if (!subject) return null;
  return (
    <aside
      className="hg-inspector"
      data-graph-inspector
      aria-label={`Selected ${subject.accessibleName}`}
    >
      <div className="hg-inspector-heading">
        <div>
          <p className="hg-inspector-kind">{subject.selection.kind.replaceAll('-', ' ')}</p>
          <h3>{subject.heading}</h3>
        </div>
        <button type="button" onClick={interaction.clear} aria-label="Clear graph selection">
          Close
        </button>
      </div>
      <dl>
        {subject.facts.map((fact) => (
          <div key={`${fact.label}:${fact.value}`}>
            <dt>{fact.label}</dt>
            <dd>{fact.value}</dd>
          </div>
        ))}
      </dl>
      {subject.destination && onActivate && (
        <button
          type="button"
          className="hg-inspector-activate"
          onClick={() => onActivate(subject)}
        >
          Open Task instance
        </button>
      )}
    </aside>
  );
}
