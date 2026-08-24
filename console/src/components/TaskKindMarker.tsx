import type { TaskTypeView } from '@/lib/taskType';

/** Exceptional graph marker supplied entirely by the canonical Task-kind view. */
export function TaskKindMarker({ view }: { view: TaskTypeView }) {
  if (!view.graphIcon) return null;
  return (
    <span className={`hg-kind-marker ${view.cls}`} title={view.title} data-task-kind-marker={view.kind}>
      <span aria-hidden>{view.graphIcon}</span>
      <span>{view.label}</span>
    </span>
  );
}
