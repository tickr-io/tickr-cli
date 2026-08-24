import {
  activateGraphSelection,
  type GraphInteractionModel,
  type GraphSemanticSubject,
} from '@/lib/graphSelection';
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
