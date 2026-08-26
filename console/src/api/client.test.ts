import { describe, expect, it } from 'vitest';

import { ApiError, unwrap } from './client';

describe('API errors', () => {
  it('renders the specific typed admission message', async () => {
    const request = Promise.resolve({
      error: {
        error: 'WORKFLOW_CONCURRENCY_LIMIT',
        message: 'Workflow concurrent instance limit 10 reached',
      },
      response: new Response(null, { status: 409, statusText: 'Conflict' }),
    });

    await expect(unwrap(request)).rejects.toEqual(
      new ApiError(409, 'Workflow concurrent instance limit 10 reached'),
    );
  });

  it('retains the stable code when an error has no message', async () => {
    const request = Promise.resolve({
      error: { error: 'TENANT_CONCURRENCY_LIMIT' },
      response: new Response(null, { status: 409, statusText: 'Conflict' }),
    });

    await expect(unwrap(request)).rejects.toEqual(new ApiError(409, 'TENANT_CONCURRENCY_LIMIT'));
  });
});
