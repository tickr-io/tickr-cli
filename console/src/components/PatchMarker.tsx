/** Canonical structural Patch mark: HyperEdge continuation, bounded dashed
 * stitch, continuation, and the resulting Instance version. */
export function PatchMarker({
  version,
  emphasis = 'incoming',
  showLabel = true,
}: {
  version: number;
  emphasis?: 'incoming' | 'outgoing';
  showLabel?: boolean;
}) {
  return (
    <span
      className={`patch-marker-glyph ${emphasis === 'outgoing' ? 'is-outgoing' : ''}`}
      aria-hidden="true"
    >
      <span className="patch-marker-line" />
      <span className="patch-marker-seam">
        <span className="patch-marker-stitch" />
      </span>
      <span className="patch-marker-line" />
      {showLabel && <span className="patch-marker-version">v{version}</span>}
    </span>
  );
}

/** v0 is materialisation, not a Patch boundary, so it has an origin baseline. */
export function InstanceVersionBaseline({ showLabel = true }: { showLabel?: boolean }) {
  return (
    <span className="instance-version-baseline" aria-hidden="true">
      <span className="instance-version-baseline-line" />
      <span className="instance-version-baseline-origin" />
      {showLabel && <span className="patch-marker-version">v0</span>}
    </span>
  );
}
