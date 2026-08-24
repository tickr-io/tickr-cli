import { describe, expect, it } from 'vitest';
import {
  fitGraphCamera,
  fitSelectionCamera,
  panGraphCamera,
  zoomGraphCamera,
  type GraphCameraTransform,
} from './useGraphCamera';
const canonical: GraphCameraTransform = { scale: 1, x: 0, y: 0 };

describe('graph camera transforms', () => {
  it('width-fits narrow viewports without enlarging above canonical scale', () => {
    expect(fitGraphCamera(390, 900)).toEqual({ scale: 390 / 900, x: 0, y: 0 });
    expect(fitGraphCamera(900, 900)).toEqual(canonical);
    expect(fitGraphCamera(1_440, 900)).toEqual({ scale: 1, x: 270, y: 0 });
  });

  it('zooms around the viewport centre without changing semantic geometry', () => {
    expect(zoomGraphCamera(canonical, 1.2, 900, 600)).toEqual({
      scale: 1.2,
      x: -90,
      y: -60,
    });
    expect(zoomGraphCamera(canonical, 0.01, 900, 600).scale).toBe(0.25);
    expect(panGraphCamera(canonical, 24, 12)).toEqual({ scale: 1, x: 24, y: 12 });
  });

  it('fits a selected semantic relation with surrounding context', () => {
    const fitted = fitSelectionCamera(900, 600, {
      minX: 300,
      minY: 200,
      maxX: 500,
      maxY: 300,
      width: 200,
      height: 100,
    });
    expect(fitted.scale).toBe(1.5);
    expect(fitted.x).toBe(-150);
    expect(fitted.y).toBe(-75);
  });
});
