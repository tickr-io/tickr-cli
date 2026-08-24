import { useState } from 'react';
import { Check, Copy, Network } from 'lucide-react';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card';
import { usePatchSource, useWorkflowDetail } from '@/api/hooks';
import { ApiError, type InstanceSnapshot } from '@/api/client';
import { buildVersionHistory, currentVersion } from '@/lib/patchHistory';
import { EmptyState, QueryError, TableLoading } from '@/components/QueryStates';
import { SyntaxBlock } from '@/components/SyntaxBlock';
import { InstanceVersionBaseline, PatchMarker } from '@/components/PatchMarker';
import { patchMarkerAccessibleLabel } from '@/lib/patchMarker';

function fmtDate(iso: string | null | undefined): string {
  if (!iso) return '—';
  const date = new Date(iso);
  return Number.isNaN(date.getTime()) ? iso : date.toLocaleString();
}

function CopySourceButton({ source }: { source: string }) {
  const [copied, setCopied] = useState(false);

  return (
    <Button
      type="button"
      variant="outline"
      size="sm"
      onClick={() => {
        void navigator.clipboard.writeText(source);
        setCopied(true);
        setTimeout(() => setCopied(false), 1_500);
      }}
    >
      {copied ? <Check size={14} aria-hidden /> : <Copy size={14} aria-hidden />}
      {copied ? 'Copied' : 'Copy complete source'}
    </Button>
  );
}

/**
 * Authored history reader for one Workflow instance. The version rail is the
 * only stack: the source region always shows exactly one selected Instance
 * version. `null` means the current version.
 */
export function InstanceCodeTab({
  snapshot,
  workflowId,
  active,
  selectedVersion = null,
  onSelectVersion,
  onOpenGraph,
}: {
  snapshot: InstanceSnapshot;
  workflowId: string | undefined;
  active: boolean;
  selectedVersion?: number | null;
  onSelectVersion?: (version: number | null) => void;
  onOpenGraph?: () => void;
}) {
  const history = buildVersionHistory(snapshot);
  const current = currentVersion(snapshot);
  const requestedVersion = selectedVersion ?? current;
  const validSelection =
    Number.isSafeInteger(requestedVersion) && requestedVersion >= 0;
  const selectedEntry = validSelection
    ? history.find((entry) => entry.version === requestedVersion)
    : undefined;
  const selectedPatch = selectedEntry?.patchKey
    ? (snapshot.applied_patches ?? []).find(
        (patch) =>
          patch.patch_key === selectedEntry.patchKey &&
          patch.version === selectedEntry.version,
      )
    : undefined;

  const definition = useWorkflowDetail(
    active && selectedEntry?.pristine ? workflowId : undefined,
    snapshot.workflow_version,
    { staleTime: Infinity },
  );
  const patchSource = usePatchSource(
    active ? selectedPatch?.patch_key : undefined,
  );

  if (!active) return null;

  const selectVersion = (version: number) => {
    onSelectVersion?.(version === current ? null : version);
  };

  let sourceRegion: React.ReactNode;
  let source: string | undefined;
  let sourceFormat: 'nickel' | 'json' = 'nickel';

  if (!selectedEntry || (!selectedEntry.pristine && !selectedPatch)) {
    sourceRegion = (
      <EmptyState
        title="Instance version unavailable"
        description={
          validSelection
            ? `Instance version v${requestedVersion} is not present in the retained Patch history.`
            : 'The instanceVersion URL selection is not a non-negative integer.'
        }
      />
    );
  } else if (selectedEntry.pristine) {
    if (definition.isLoading) {
      sourceRegion = <TableLoading rows={6} cols={1} />;
    } else if (definition.error) {
      const status =
        definition.error instanceof ApiError ? definition.error.status : undefined;
      sourceRegion =
        status === 404 ? (
          <EmptyState
            title={`No source for bound Workflow definition v${snapshot.workflow_version}`}
            description="The registration archive retained no Nickel source for the Workflow definition this instance bound."
          />
        ) : (
          <QueryError
            error={definition.error as Error}
            onRetry={() => definition.refetch()}
          />
        );
    } else if (!definition.data?.nickel_source) {
      sourceRegion = (
        <EmptyState
          title={`No source for bound Workflow definition v${snapshot.workflow_version}`}
          description="The registration archive retained no Nickel source for the Workflow definition this instance bound."
        />
      );
    } else {
      source = definition.data.nickel_source;
      sourceRegion = <SyntaxBlock code={source} />;
    }
  } else if (patchSource.isLoading) {
    sourceRegion = <TableLoading rows={6} cols={1} />;
  } else if (patchSource.error) {
    sourceRegion = (
      <QueryError
        error={patchSource.error as Error}
        onRetry={() => patchSource.refetch()}
      />
    );
  } else if (!patchSource.data?.source) {
    sourceRegion = (
      <EmptyState
        title="Authored source not retained"
        description="This known legacy Patch has no retained authored source."
      />
    );
  } else {
    source = patchSource.data.source;
    sourceFormat =
      patchSource.data.source_format === 'json' ? 'json' : 'nickel';
    sourceRegion = <SyntaxBlock code={source} language={sourceFormat} />;
  }

  return (
    <div className="space-y-4">
      <Card>
        <CardHeader className="space-y-3">
          <div>
            <CardTitle className="text-base">Instance versions</CardTitle>
            <CardDescription>
              Select one authored source boundary. v0 is the bound Workflow
              definition; each later version is the Patch that produced it.
            </CardDescription>
          </div>
          <nav aria-label="Instance versions" className="overflow-x-auto pb-1">
            <ol className="flex min-w-max items-stretch gap-1">
              {history.map((entry) => {
                const selected = entry.version === requestedVersion;
                const accessibleLabel = entry.pristine
                  ? 'Select pristine Instance version v0 baseline'
                  : patchMarkerAccessibleLabel({
                      resultingVersion: entry.version,
                      provenance: entry.provenance ?? 'unknown',
                      appliedAt: entry.appliedAt ?? 'unavailable',
                      reason: entry.reason,
                      affectedRegionCount: entry.affectedRegionCount,
                    });
                return (
                  <li key={entry.version}>
                    <button
                      type="button"
                      aria-label={accessibleLabel}
                      aria-pressed={selected}
                      title={accessibleLabel}
                      onClick={() => selectVersion(entry.version)}
                      className={`flex h-full min-w-32 flex-col rounded-md border px-3 py-2 text-left transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring ${
                        selected
                          ? 'border-foreground/30 bg-muted text-foreground'
                          : 'border-border text-muted-foreground hover:bg-muted/50 hover:text-foreground'
                      }`}
                    >
                      <span className="inline-flex items-center gap-1 font-mono text-xs font-semibold">
                        {entry.pristine ? (
                          <InstanceVersionBaseline />
                        ) : (
                          <PatchMarker version={entry.version} />
                        )}
                        {entry.version === current && (
                          <span className="ml-1 font-sans font-normal">current</span>
                        )}
                      </span>
                      <span className="max-w-40 truncate text-[11px]">
                        {entry.operation}
                      </span>
                    </button>
                  </li>
                );
              })}
            </ol>
          </nav>
        </CardHeader>
      </Card>

      <Card>
        <CardHeader className="space-y-3">
          <div className="flex flex-wrap items-start justify-between gap-3">
            <div className="space-y-1">
              <div className="flex flex-wrap items-center gap-2">
                <CardTitle className="text-base">
                  {selectedEntry?.pristine
                    ? 'Instance version v0'
                    : selectedEntry
                      ? `Instance version v${selectedEntry.version}`
                      : 'Unavailable Instance version'}
                </CardTitle>
                {selectedEntry?.pristine ? (
                  <Badge variant="secondary">bound definition</Badge>
                ) : (
                  selectedPatch && (
                    <Badge
                      variant={
                        selectedPatch.provenance === 'self'
                          ? 'info'
                          : 'secondary'
                      }
                    >
                      {selectedPatch.provenance === 'self'
                        ? 'self-Patch'
                        : 'external'}
                    </Badge>
                  )
                )}
                {selectedPatch && (
                  <Badge variant="outline">{sourceFormat}</Badge>
                )}
              </div>
              {selectedEntry?.pristine ? (
                <CardDescription>
                  Bound Workflow definition v{snapshot.workflow_version}
                </CardDescription>
              ) : (
                selectedPatch && (
                  <CardDescription>
                    Applied {fmtDate(selectedPatch.applied_at)}
                    {selectedPatch.reason
                      ? ` · ${selectedPatch.reason}`
                      : ' · No reason supplied'}
                  </CardDescription>
                )
              )}
            </div>
            <div className="flex flex-wrap gap-2">
              {source && <CopySourceButton key={source} source={source} />}
              {selectedEntry && (
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  onClick={onOpenGraph}
                >
                  <Network size={14} aria-hidden />
                  Focus on Graph
                </Button>
              )}
            </div>
          </div>
        </CardHeader>
        <CardContent>{sourceRegion}</CardContent>
      </Card>
    </div>
  );
}
