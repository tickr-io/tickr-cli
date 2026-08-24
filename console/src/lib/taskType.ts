/**
 * Single source of truth for how the three task kinds render (DC-0019).
 *
 * The wire carries the true `task_type` enum variant name — `RegularTask` /
 * `SensorTask` / `ShadowTask` — so the kind is matched *exactly*, never guessed
 * from a substring. A `ShadowTask` (externally asserted, never dispatched) must
 * read visibly as its own kind, not silently collapse into the default. An
 * unknown or absent value reads as the default `RegularTask`.
 */

export type TaskTypeName = 'RegularTask' | 'SensorTask' | 'ShadowTask';

export interface TaskTypeView {
  /** Exact wire kind; null identifies the known corrupt legacy value. */
  kind: TaskTypeName | null;
  /** Pill token class resolves `.tt-*` rule in `index.css`. */
  cls: string;
  /** Short pill and graph-marker label. */
  label: string;
  /** Hover tooltip spelling out what the kind means. */
  title: string;
  /** Canonical compact graph glyph. Regular and corrupt kinds have none. */
  graphIcon: string | null;
}

const VIEWS: Record<TaskTypeName, TaskTypeView> = {
  RegularTask: {
    kind: 'RegularTask',
    cls: 'tt-regular',
    label: 'Regular',
    title: 'Regular task dispatched to an executor.',
    graphIcon: null,
  },
  SensorTask: {
    kind: 'SensorTask',
    cls: 'tt-sensor',
    label: 'Sensor',
    title: 'Sensor task with continuous polling.',
    graphIcon: '⌁',
  },
  ShadowTask: {
    kind: 'ShadowTask',
    cls: 'tt-shadow',
    label: 'Shadow',
    title: 'Externally asserted — grounded by outside assertion, never dispatched to an executor.',
    graphIcon: '◇',
  },
};

const CORRUPT_VIEW: TaskTypeView = {
  kind: null,
  cls: 'tt-corrupt',
  label: 'Invalid kind',
  title: 'Corrupt legacy AddTask value — not a Task kind.',
  graphIcon: null,
};

/**
 * Map the wire enum to its canonical view. Unknown or absent values retain the
 * Regular default; the known corrupt legacy `AddTask` payload never does.
 */
export function taskTypeView(raw?: string): TaskTypeView {
  if (raw === 'AddTask') return CORRUPT_VIEW;
  if (raw && Object.prototype.hasOwnProperty.call(VIEWS, raw)) {
    return VIEWS[raw as TaskTypeName];
  }
  return VIEWS.RegularTask;
}
