import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it } from 'vitest';
import { OperatorCode } from './OperatorCode';

const FIRST = '00000000-0000-0000-0000-000000001d0c';
const SECOND = '00000000-0000-0000-0000-0000000024be';

describe('OperatorCode', () => {
  it('keeps colliding codes stable while keyboard-revealing both authoritative UUIDs', async () => {
    const user = userEvent.setup();
    render(
      <div>
        <OperatorCode code="SE-CX8BJJ" uuid={FIRST} label="Server Event 1" />
        <OperatorCode code="SE-CX8BJJ" uuid={SECOND} label="Server Event 2" />
      </div>,
    );

    expect(screen.getAllByText('SE-CX8BJJ')).toHaveLength(2);
    expect(screen.queryByText(FIRST)).not.toBeInTheDocument();
    expect(screen.queryByText(SECOND)).not.toBeInTheDocument();

    await user.tab();
    await user.keyboard('{Enter}');
    expect(screen.getByText(FIRST)).toBeVisible();

    await user.tab();
    await user.tab();
    await user.keyboard('{Enter}');
    expect(screen.getByText(SECOND)).toBeVisible();
    expect(screen.getAllByText('SE-CX8BJJ')).toHaveLength(2);
  });

  it('copies the full UUID rather than the display code', async () => {
    const user = userEvent.setup();
    render(<OperatorCode code="WI-6X3GHZ" uuid={FIRST} label="Workflow instance" />);

    await user.click(screen.getByRole('button', { name: 'Copy full Workflow instance UUID' }));
    expect(await navigator.clipboard.readText()).toBe(FIRST);
  });
});
