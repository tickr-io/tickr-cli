import { useCallback, useEffect, useState } from 'react';
import {
  graphSubjectKey,
  toggleGraphSelection,
  type GraphInteractionModel,
  type GraphSelectionSubject,
  type GraphSemanticSubject,
} from '@/lib/graphSelection';

const REFRESHED_SELECTION_REMOVED =
  'Selection cleared because refreshed graph no longer contains semantic identity.';

export interface GraphInteractionController {
  selected: GraphSelectionSubject | null;
  previewed: GraphSelectionSubject | null;
  focusedKey: string | null;
  selectedDescriptor?: GraphSemanticSubject;
  activeSubject: GraphSelectionSubject | null;
  dismissalReason: string | null;
  select: (subject: GraphSelectionSubject) => void;
  preview: (subject: GraphSelectionSubject) => void;
  restorePreview: (subject: GraphSelectionSubject) => void;
  focus: (subject: GraphSelectionSubject) => void;
  blur: (subject: GraphSelectionSubject) => void;
  clear: () => void;
}

export function useGraphInteraction(model: GraphInteractionModel): GraphInteractionController {
  const [selected, setSelected] = useState<GraphSelectionSubject | null>(null);
  const [previewed, setPreviewed] = useState<GraphSelectionSubject | null>(null);
  const [focusedKey, setFocusedKey] = useState<string | null>(null);
  const [dismissalReason, setDismissalReason] = useState<string | null>(null);

  const selectedDescriptor = selected
    ? model.byKey.get(graphSubjectKey(selected))
    : undefined;

  useEffect(() => {
    if (!selected || selectedDescriptor) return;
    setSelected(null);
    setPreviewed(null);
    setFocusedKey(null);
    setDismissalReason(REFRESHED_SELECTION_REMOVED);
  }, [selected, selectedDescriptor]);

  useEffect(() => {
    const dismissFromKeyboard = (event: KeyboardEvent) => {
      if (event.key !== 'Escape') return;
      setSelected(null);
      setPreviewed(null);
      setFocusedKey(null);
      setDismissalReason(null);
    };
    const dismissFromPointer = (event: PointerEvent) => {
      const target = event.target;
      if (!(target instanceof Element)) return;
      if (target.closest('[data-graph-subject], [data-graph-inspector], [data-graph-chrome]')) return;
      setSelected(null);
      setPreviewed(null);
      setFocusedKey(null);
      setDismissalReason(null);
    };
    document.addEventListener('keydown', dismissFromKeyboard);
    document.addEventListener('pointerdown', dismissFromPointer);
    return () => {
      document.removeEventListener('keydown', dismissFromKeyboard);
      document.removeEventListener('pointerdown', dismissFromPointer);
    };
  }, []);

  const select = useCallback((subject: GraphSelectionSubject) => {
    setSelected((current) => toggleGraphSelection(current, subject));
    setDismissalReason(null);
  }, []);
  const preview = useCallback((subject: GraphSelectionSubject) => {
    setPreviewed(subject);
  }, []);
  const restorePreview = useCallback((subject: GraphSelectionSubject) => {
    setPreviewed((current) =>
      current && graphSubjectKey(current) === graphSubjectKey(subject) ? null : current,
    );
  }, []);
  const focus = useCallback((subject: GraphSelectionSubject) => {
    setFocusedKey(graphSubjectKey(subject));
    setPreviewed(subject);
  }, []);
  const blur = useCallback((subject: GraphSelectionSubject) => {
    const key = graphSubjectKey(subject);
    setFocusedKey((current) => (current === key ? null : current));
    setPreviewed((current) =>
      current && graphSubjectKey(current) === key ? null : current,
    );
  }, []);
  const clear = useCallback(() => {
    setSelected(null);
    setPreviewed(null);
    setFocusedKey(null);
    setDismissalReason(null);
  }, []);

  return {
    selected,
    previewed,
    focusedKey,
    selectedDescriptor,
    activeSubject: previewed ?? selected,
    dismissalReason:
      selected && !selectedDescriptor ? REFRESHED_SELECTION_REMOVED : dismissalReason,
    select,
    preview,
    restorePreview,
    focus,
    blur,
    clear,
  };
}
