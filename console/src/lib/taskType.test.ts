import { describe, it, expect } from 'vitest';
import { taskTypeView } from './taskType';

describe('taskTypeView', () => {
  it('maps each true enum variant to its canonical view', () => {
    expect(taskTypeView('RegularTask')).toMatchObject({
      kind: 'RegularTask',
      cls: 'tt-regular',
      label: 'Regular',
      graphIcon: null,
    });
    expect(taskTypeView('SensorTask')).toMatchObject({
      kind: 'SensorTask',
      cls: 'tt-sensor',
      label: 'Sensor',
      graphIcon: '⌁',
    });
    expect(taskTypeView('ShadowTask')).toMatchObject({
      kind: 'ShadowTask',
      cls: 'tt-shadow',
      label: 'Shadow',
      graphIcon: '◇',
    });
  });

  it('a ShadowTask reads visibly as an externally-asserted node', () => {
    const view = taskTypeView('ShadowTask');
    expect(view.label).toBe('Shadow');
    expect(view.title.toLowerCase()).toContain('externally asserted');
  });

  it('defaults unknown or absent values to Regular', () => {
    expect(taskTypeView(undefined)).toMatchObject({ kind: 'RegularTask', label: 'Regular' });
    expect(taskTypeView('')).toMatchObject({ kind: 'RegularTask', label: 'Regular' });
    expect(taskTypeView('FutureTask')).toMatchObject({ kind: 'RegularTask', label: 'Regular' });
  });

  it('does not coerce the corrupt legacy AddTask string to Regular', () => {
    expect(taskTypeView('AddTask')).toMatchObject({
      kind: null,
      cls: 'tt-corrupt',
      label: 'Invalid kind',
      graphIcon: null,
    });
  });
});
