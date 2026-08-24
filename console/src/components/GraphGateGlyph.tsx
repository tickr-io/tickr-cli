import { Clock, Diamond, Radio } from 'lucide-react';

export type GraphGateKind = 'signal' | 'timer' | 'predicate';

export function GraphGateGlyph({ kind, size = 13 }: { kind: string; size?: number }) {
  const Icon = kind === 'signal' ? Radio : kind === 'timer' ? Clock : kind === 'predicate' ? Diamond : null;
  return Icon ? <Icon size={size} aria-hidden /> : null;
}
