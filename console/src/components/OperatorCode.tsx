import { useState } from 'react';
import { Check, Copy } from 'lucide-react';
import { cn } from '@/lib/utils';

interface OperatorCodeProps {
  code: string;
  uuid: string;
  label: string;
  className?: string;
}

/**
 * Stable typed correlation code with one-action UUID reveal and copy. The UUID
 * remains the authoritative route/support identity; the code is display-only.
 */
export function OperatorCode({ code, uuid, label, className }: OperatorCodeProps) {
  const [revealed, setRevealed] = useState(false);
  const [copied, setCopied] = useState(false);

  return (
    <span
      className={cn('inline-flex max-w-full flex-wrap items-center gap-1 font-mono text-xs', className)}
      data-operator-code={code}
    >
      <button
        type="button"
        className="rounded border border-border bg-muted/40 px-1.5 py-0.5 text-foreground hover:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
        aria-label={`Reveal full ${label} UUID`}
        aria-expanded={revealed}
        onClick={(event) => {
          event.stopPropagation();
          setRevealed((value) => !value);
        }}
      >
        {code}
      </button>
      {revealed && (
        <span className="max-w-full break-all text-muted-foreground" data-operator-uuid={uuid}>
          {uuid}
        </span>
      )}
      <button
        type="button"
        className="inline-flex h-6 w-6 items-center justify-center rounded text-muted-foreground hover:bg-accent hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
        aria-label={`Copy full ${label} UUID`}
        onClick={(event) => {
          event.stopPropagation();
          void navigator.clipboard?.writeText(uuid);
          setCopied(true);
          window.setTimeout(() => setCopied(false), 1_500);
        }}
      >
        {copied ? <Check size={12} aria-hidden /> : <Copy size={12} aria-hidden />}
      </button>
    </span>
  );
}
