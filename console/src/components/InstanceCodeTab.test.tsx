import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { InstanceSnapshot, PatchSource } from '@/api/client';
import { usePatchSource, useWorkflowDetail } from '@/api/hooks';
import { InstanceCodeTab } from './InstanceCodeTab';

vi.mock('@/api/hooks', () => ({
  usePatchSource: vi.fn(),
  useWorkflowDetail: vi.fn(),
}));

const nickel = '{ ops = [ mkInsert { anchor = "aB3d", task = enrich } ] }\n';
const json = '{\n  "ops": [{"RemoveNode": {"node_id": "z9Yx"}}]\n}\n';

const snapshot = {
  workflow_version: 4,
  version: 2,
  tasks: [],
  graph: { start: 'start', end: 'end', nodes: [], edges: [] },
  routing_variables: {},
  applied_patches: [
    {
      patch_key: '11111111-1111-4111-8111-111111111111',
      prior_version: 0,
      version: 1,
      reason: 'add enrichment',
      provenance: 'external',
      applied_at: '2026-08-23T10:00:00Z',
      ops: [{ op: 'AddNode', node_id: 'node-1', edge_id: null, sources: [], targets: [] }],
      minted_map: {},
    },
    {
      patch_key: '22222222-2222-4222-8222-222222222222',
      prior_version: 1,
      version: 2,
      reason: 'remove obsolete branch',
      provenance: 'self',
      applied_at: '2026-08-23T11:00:00Z',
      ops: [{ op: 'RemoveNode', node_id: 'z9Yx', edge_id: null, sources: [], targets: [] }],
      minted_map: {},
    },
  ],
} as unknown as InstanceSnapshot;

function query<T>(data: T | undefined, error: Error | null = null) {
  return {
    data,
    error,
    isLoading: false,
    refetch: vi.fn(),
  } as never;
}

function sourceResponse(
  patchKey: string,
  source: string | null,
  sourceFormat: 'nickel' | 'json' | null,
  appliedVersion: number,
): PatchSource {
  return {
    patch_key: patchKey,
    workflow_instance_id: 'instance-1',
    workflow_instance_code: 'WI-TEST01',
    source,
    source_format: sourceFormat,
    applied_version: appliedVersion,
  };
}

describe('InstanceCodeTab', () => {
  beforeEach(() => {
    vi.mocked(useWorkflowDetail).mockReturnValue(
      query({ nickel_source: 'let base = 1 in base\n' }),
    );
    vi.mocked(usePatchSource).mockImplementation((patchKey) => {
      if (patchKey && patchKey === snapshot.applied_patches?.[0].patch_key) {
        return query(sourceResponse(patchKey, nickel, 'nickel', 1));
      }
      if (patchKey && patchKey === snapshot.applied_patches?.[1].patch_key) {
        return query(sourceResponse(patchKey, json, 'json', 2));
      }
      return query(undefined);
    });
  });

  it('renders one selected authored source verbatim and never renders primitive ops', async () => {
    const user = userEvent.setup();
    const onSelectVersion = vi.fn();
    const onOpenGraph = vi.fn();
    const { rerender } = render(
      <InstanceCodeTab
        snapshot={snapshot}
        workflowId="workflow-1"
        active
        selectedVersion={1}
        onSelectVersion={onSelectVersion}
        onOpenGraph={onOpenGraph}
      />,
    );

    expect(document.querySelector('.ncl-src code')?.textContent).toBe(nickel);
    expect(screen.getByText('external')).toBeInTheDocument();
    expect(screen.getByText(/add enrichment/)).toBeInTheDocument();
    expect(screen.queryByText(/lowered ops/i)).not.toBeInTheDocument();
    expect(screen.queryByText('AddNode')).not.toBeInTheDocument();
    expect(document.querySelectorAll('.source-code')).toHaveLength(1);
    expect(
      screen.getByRole('button', {
        name: /Patch marker for resulting Instance version v1.*Provenance: external.*Affected regions: 1/i,
      }),
    ).toContainElement(document.querySelector('.patch-marker-glyph'));

    await user.click(screen.getByRole('button', { name: 'Copy complete source' }));
    await expect(navigator.clipboard.readText()).resolves.toBe(nickel);
    await user.click(screen.getByRole('button', { name: 'Focus on Graph' }));
    expect(onOpenGraph).toHaveBeenCalledOnce();
    await user.click(
      screen.getByRole('button', { name: 'Select pristine Instance version v0 baseline' }),
    );
    expect(onSelectVersion).toHaveBeenCalledWith(0);

    rerender(
      <InstanceCodeTab
        snapshot={snapshot}
        workflowId="workflow-1"
        active
        selectedVersion={2}
        onSelectVersion={onSelectVersion}
        onOpenGraph={onOpenGraph}
      />,
    );

    expect(document.querySelector('.json-src code')?.textContent).toBe(json);
    expect(document.querySelectorAll('.source-code')).toHaveLength(1);
    expect(screen.queryByText(nickel)).not.toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Copy complete source' }));
    await expect(navigator.clipboard.readText()).resolves.toBe(json);
  });

  it('selects v0 as the bound Workflow definition source', () => {
    render(
      <InstanceCodeTab
        snapshot={snapshot}
        workflowId="workflow-1"
        active
        selectedVersion={0}
      />,
    );

    expect(screen.getByText('Instance version v0')).toBeInTheDocument();
    expect(screen.getByText('Bound Workflow definition v4')).toBeInTheDocument();
    expect(document.querySelector('.ncl-src code')?.textContent).toBe(
      'let base = 1 in base\n',
    );
    expect(useWorkflowDetail).toHaveBeenCalledWith(
      'workflow-1',
      4,
      expect.objectContaining({ staleTime: Infinity }),
    );
    expect(usePatchSource).toHaveBeenCalledWith(undefined);
  });

  it('distinguishes known legacy absence from a failed source lookup', () => {
    vi.mocked(usePatchSource).mockReturnValue(
      query(
        sourceResponse(
          snapshot.applied_patches![0].patch_key,
          null,
          null,
          1,
        ),
      ),
    );
    const { rerender } = render(
      <InstanceCodeTab
        snapshot={snapshot}
        workflowId="workflow-1"
        active
        selectedVersion={1}
      />,
    );

    expect(screen.getByText('Authored source not retained')).toBeInTheDocument();
    expect(screen.queryByText("Couldn't load")).not.toBeInTheDocument();

    vi.mocked(usePatchSource).mockReturnValue(
      query(undefined, new Error('Patch source service unavailable')),
    );
    rerender(
      <InstanceCodeTab
        snapshot={snapshot}
        workflowId="workflow-1"
        active
        selectedVersion={1}
      />,
    );

    expect(screen.getByText("Couldn't load")).toBeInTheDocument();
    expect(screen.getByText('Patch source service unavailable')).toBeInTheDocument();
    expect(screen.queryByText('Authored source not retained')).not.toBeInTheDocument();
  });

  it('renders invalid and unavailable URL selections honestly', () => {
    const { rerender } = render(
      <InstanceCodeTab
        snapshot={snapshot}
        workflowId="workflow-1"
        active
        selectedVersion={Number.NaN}
      />,
    );
    expect(screen.getByText('Instance version unavailable')).toBeInTheDocument();
    expect(screen.getByText(/not a non-negative integer/)).toBeInTheDocument();

    rerender(
      <InstanceCodeTab
        snapshot={snapshot}
        workflowId="workflow-1"
        active
        selectedVersion={99}
      />,
    );
    expect(screen.getByText(/v99 is not present/)).toBeInTheDocument();
  });
});
