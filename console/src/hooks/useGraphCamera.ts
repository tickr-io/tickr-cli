import {
  useCallback,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  type PointerEvent as ReactPointerEvent,
} from 'react';
import type { FitBounds, GraphLayout, Point } from '@/lib/graphLayout';
import type { GraphSemanticSubject } from '@/lib/graphSelection';

const MIN_SCALE = 0.25;
const MAX_SCALE = 2.5;
const SELECTION_PADDING = 64;

export interface GraphCameraTransform {
  scale: number;
  x: number;
  y: number;
}

export interface GraphCameraController {
  camera: GraphCameraTransform;
  viewportHeight: number;
  canFitSelection: boolean;
  zoomIn: () => void;
  zoomOut: () => void;
  fit: () => void;
  fitSelection: () => void;
  fitSubject: (subject: GraphSemanticSubject) => void;
  pointerHandlers: {
    onPointerDown: (event: ReactPointerEvent<HTMLDivElement>) => void;
    onPointerMove: (event: ReactPointerEvent<HTMLDivElement>) => void;
    onPointerUp: (event: ReactPointerEvent<HTMLDivElement>) => void;
    onPointerCancel: (event: ReactPointerEvent<HTMLDivElement>) => void;
  };
}

function clampScale(scale: number): number {
  return Math.min(MAX_SCALE, Math.max(MIN_SCALE, scale));
}

export function fitGraphCamera(viewportWidth: number, graphWidth: number): GraphCameraTransform {
  const scale = Math.min(1, Math.max(1, viewportWidth) / Math.max(1, graphWidth));
  return {
    scale,
    x: (viewportWidth - graphWidth * scale) / 2,
    y: 0,
  };
}

export function zoomGraphCamera(
  camera: GraphCameraTransform,
  factor: number,
  viewportWidth: number,
  viewportHeight: number,
): GraphCameraTransform {
  const scale = clampScale(camera.scale * factor);
  const ratio = scale / camera.scale;
  const centerX = viewportWidth / 2;
  const centerY = viewportHeight / 2;
  return {
    scale,
    x: centerX - (centerX - camera.x) * ratio,
    y: centerY - (centerY - camera.y) * ratio,
  };
}

export function panGraphCamera(
  camera: GraphCameraTransform,
  dx: number,
  dy: number,
): GraphCameraTransform {
  return { ...camera, x: camera.x + dx, y: camera.y + dy };
}

function includePoint(bounds: FitBounds | null, point: Point, halo = 0): FitBounds {
  const minX = Math.min(bounds?.minX ?? Number.POSITIVE_INFINITY, point.x - halo);
  const minY = Math.min(bounds?.minY ?? Number.POSITIVE_INFINITY, point.y - halo);
  const maxX = Math.max(bounds?.maxX ?? Number.NEGATIVE_INFINITY, point.x + halo);
  const maxY = Math.max(bounds?.maxY ?? Number.NEGATIVE_INFINITY, point.y + halo);
  return { minX, minY, maxX, maxY, width: maxX - minX, height: maxY - minY };
}

function includeBox(
  bounds: FitBounds | null,
  box: { x: number; y: number; width: number; height: number },
): FitBounds {
  let next = includePoint(bounds, { x: box.x - box.width / 2, y: box.y - box.height / 2 });
  next = includePoint(next, { x: box.x + box.width / 2, y: box.y + box.height / 2 });
  return next;
}

/**
 * Bounds a semantic subject using the same layout result the painter consumes.
 * Subject descriptors intentionally include connected structure, so fitting keeps
 * useful producer/consumer context instead of isolating one glyph.
 */
export function graphSelectionBounds(
  subject: GraphSemanticSubject | undefined,
  layout: GraphLayout,
): FitBounds | null {
  if (!subject) return null;
  let bounds: FitBounds | null = null;

  subject.nodeIds.forEach((id) => {
    const box = layout.pos[id];
    if (box) bounds = includeBox(bounds, box);
  });

  const edgeIds = new Set(subject.edgeIds);
  layout.routes.forEach((route) => {
    if (!edgeIds.has(route.id) && !edgeIds.has(route.hyperEdgeId)) return;
    route.points.forEach((point) => {
      bounds = includePoint(bounds, point, route.hitWidth / 2);
    });
    if (route.label) bounds = includeBox(bounds, route.label);
  });

  layout.rings.forEach((ring) => {
    if (ring.edgeIds.some((id) => edgeIds.has(id))) bounds = includeBox(bounds, ring.bounds);
  });

  if (subject.selection.kind === 'loop-region') {
    const region = layout.regions.find((candidate) => candidate.id === subject.selection.id);
    if (region) bounds = includeBox(bounds, region.hull);
  } else if (subject.selection.kind === 'loop-lane') {
    const region = layout.regions.find((candidate) => candidate.id === subject.selection.id);
    if (region) bounds = includeBox(bounds, region.bounds);
  }

  return bounds;
}

export function fitSelectionCamera(
  viewportWidth: number,
  viewportHeight: number,
  bounds: FitBounds,
): GraphCameraTransform {
  const availableWidth = Math.max(1, viewportWidth - SELECTION_PADDING * 2);
  const availableHeight = Math.max(1, viewportHeight - SELECTION_PADDING * 2);
  const scale = clampScale(Math.min(
    1.5,
    availableWidth / Math.max(1, bounds.width),
    availableHeight / Math.max(1, bounds.height),
  ));
  const centerX = (bounds.minX + bounds.maxX) / 2;
  const centerY = (bounds.minY + bounds.maxY) / 2;
  return {
    scale,
    x: viewportWidth / 2 - centerX * scale,
    y: viewportHeight / 2 - centerY * scale,
  };
}

export function useGraphCamera(
  viewportWidth: number,
  layout: GraphLayout,
  selectedSubject: GraphSemanticSubject | undefined,
): GraphCameraController {
  const fitted = fitGraphCamera(viewportWidth, layout.width);
  const viewportHeight = Math.max(120, Math.ceil(layout.height * fitted.scale));
  const [camera, setCamera] = useState<GraphCameraTransform>(fitted);
  const previousViewportWidth = useRef(viewportWidth);
  const drag = useRef<{ pointerId: number; x: number; y: number } | null>(null);
  const selectionBounds = useMemo(
    () => graphSelectionBounds(selectedSubject, layout),
    [layout, selectedSubject],
  );

  useLayoutEffect(() => {
    if (previousViewportWidth.current === viewportWidth) return;
    previousViewportWidth.current = viewportWidth;
    setCamera(fitGraphCamera(viewportWidth, layout.width));
  }, [layout.width, viewportWidth]);

  const fit = useCallback(() => {
    setCamera(fitGraphCamera(viewportWidth, layout.width));
  }, [layout.width, viewportWidth]);

  const zoom = useCallback((factor: number) => {
    setCamera((current) => zoomGraphCamera(current, factor, viewportWidth, viewportHeight));
  }, [viewportHeight, viewportWidth]);

  const fitSubject = useCallback(
    (subject: GraphSemanticSubject) => {
      const bounds = graphSelectionBounds(subject, layout);
      if (!bounds) return;
      setCamera(fitSelectionCamera(viewportWidth, viewportHeight, bounds));
    },
    [layout, viewportHeight, viewportWidth],
  );

  const fitSelection = useCallback(() => {
    if (!selectedSubject) return;
    fitSubject(selectedSubject);
  }, [fitSubject, selectedSubject]);

  const finishDrag = useCallback((event: ReactPointerEvent<HTMLDivElement>) => {
    if (drag.current?.pointerId !== event.pointerId) return;
    drag.current = null;
    event.currentTarget.releasePointerCapture?.(event.pointerId);
  }, []);

  return {
    camera,
    viewportHeight,
    canFitSelection: selectionBounds != null,
    zoomIn: () => zoom(1.2),
    zoomOut: () => zoom(1 / 1.2),
    fit,
    fitSelection,
    fitSubject,
    pointerHandlers: {
      onPointerDown: (event) => {
        if (event.button !== 0) return;
        const target = event.target as Element;
        if (target.closest('[data-graph-subject], button, a, summary')) return;
        drag.current = { pointerId: event.pointerId, x: event.clientX, y: event.clientY };
        event.currentTarget.setPointerCapture?.(event.pointerId);
      },
      onPointerMove: (event) => {
        if (drag.current?.pointerId !== event.pointerId) return;
        const dx = event.clientX - drag.current.x;
        const dy = event.clientY - drag.current.y;
        drag.current = { pointerId: event.pointerId, x: event.clientX, y: event.clientY };
        setCamera((current) => panGraphCamera(current, dx, dy));
      },
      onPointerUp: finishDrag,
      onPointerCancel: finishDrag,
    },
  };
}
