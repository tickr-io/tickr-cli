import { createContext, useContext, useEffect, useState, type ReactNode } from 'react';
import type { TenantInfo } from '@/api/client';
import { useTenant } from '@/api/hooks';

export type GuestLifecyclePresentation = 'active' | 'draining' | 'expired' | 'unavailable';

export interface TenantLifecycleState {
  tenant?: TenantInfo;
  isGuest: boolean;
  lifecycle?: GuestLifecyclePresentation;
  mutationAllowed: boolean;
}

const defaultState: TenantLifecycleState = {
  isGuest: false,
  mutationAllowed: true,
};

const TenantLifecycleContext = createContext<TenantLifecycleState>(defaultState);

export function deriveTenantLifecycle(
  tenant?: TenantInfo,
  now = Date.now(),
): TenantLifecycleState {
  if (!tenant) {
    return { isGuest: false, mutationAllowed: false };
  }
  if (tenant.tier !== 'guest') {
    return { tenant, isGuest: false, mutationAllowed: true };
  }

  const leaseDeadline = Date.parse(tenant.lease_deadline ?? '');
  const drainDeadline = Date.parse(tenant.drain_deadline ?? '');
  const deadlinesValid =
    Number.isFinite(leaseDeadline) &&
    Number.isFinite(drainDeadline) &&
    leaseDeadline < drainDeadline;
  const persisted =
    tenant.lifecycle === 'active'
      ? 'active'
      : tenant.lifecycle === 'draining'
        ? 'draining'
        : tenant.lifecycle === 'fenced' || tenant.lifecycle === 'expired'
          ? 'expired'
          : 'unavailable';
  const lifecycle: GuestLifecyclePresentation =
    persisted === 'expired'
      ? 'expired'
      : !deadlinesValid
        ? 'unavailable'
        : now >= drainDeadline
          ? 'expired'
          : now >= leaseDeadline
            ? 'draining'
            : persisted;

  return {
    tenant,
    isGuest: true,
    lifecycle,
    mutationAllowed:
      lifecycle === 'active' && tenant.mutation_admission === 'allowed',
  };
}

export function TenantLifecycleProvider({ children }: { children: ReactNode }) {
  const tenant = useTenant({ refetchInterval: 30_000 });
  const [now, setNow] = useState(() => Date.now());

  useEffect(() => {
    const deadlines = [tenant.data?.lease_deadline, tenant.data?.drain_deadline]
      .map((value) => Date.parse(value ?? ''))
      .filter((deadline) => Number.isFinite(deadline) && deadline > now);
    const nextDeadline = deadlines.length === 0 ? undefined : Math.min(...deadlines);
    if (nextDeadline === undefined) return;
    const timer = window.setTimeout(
      () => setNow(Date.now()),
      Math.min(nextDeadline - now + 1, 2_147_483_647),
    );
    return () => window.clearTimeout(timer);
  }, [now, tenant.data?.drain_deadline, tenant.data?.lease_deadline]);

  const state = deriveTenantLifecycle(tenant.data, now);
  return (
    <TenantLifecycleContext.Provider value={state}>
      {children}
    </TenantLifecycleContext.Provider>
  );
}

export function useTenantLifecycle(): TenantLifecycleState {
  return useContext(TenantLifecycleContext);
}
