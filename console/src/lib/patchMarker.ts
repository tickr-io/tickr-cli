export interface PatchMarkerDetail {
  resultingVersion: number;
  provenance: string;
  appliedAt: string;
  reason: string | null | undefined;
  affectedRegionCount: number;
}

export function patchMarkerAccessibleLabel(detail: PatchMarkerDetail): string {
  const reason = detail.reason?.trim()
    ? `Reason: ${detail.reason.trim()}.`
    : 'Reason not provided.';
  return `Patch marker for resulting Instance version v${detail.resultingVersion}. Provenance: ${detail.provenance}. Applied: ${detail.appliedAt}. ${reason} Affected regions: ${detail.affectedRegionCount}.`;
}
