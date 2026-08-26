import { useState } from 'react';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card';
import { Button } from '@/components/ui/button';
import { useTheme } from '@/contexts/ThemeContext';
import { useTenantLifecycle } from '@/contexts/TenantLifecycleContext';
import { useTenant } from '@/api/hooks';
import { Sun, Moon, Monitor } from 'lucide-react';

function TenantCard() {
  const { data, isLoading, isError } = useTenant();
  const { isGuest, lifecycle, mutationAllowed } = useTenantLifecycle();
  const [handoff, setHandoff] = useState<'guest' | 'signup'>();
  const frontend = data?.guest_frontend_url;
  const command =
    handoff === 'guest'
      ? frontend
        ? `tickr setup --guest --frontend ${frontend}`
        : undefined
      : handoff === 'signup'
        ? frontend
          ? `tickr auth login --provider email --frontend ${frontend}`
          : undefined
        : undefined;

  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base">Tenant</CardTitle>
        <CardDescription>The Tenant this Tickr Installation serves.</CardDescription>
      </CardHeader>
      <CardContent className="space-y-5">
        {isLoading ? (
          <p className="text-sm text-muted-foreground">Loading…</p>
        ) : isError || !data ? (
          <p className="text-sm text-muted-foreground">Tenant info unavailable.</p>
        ) : (
          <>
            <dl className="grid grid-cols-[max-content_1fr] gap-x-6 gap-y-2 text-sm">
              <dt className="text-muted-foreground">Slug</dt>
              <dd className="font-medium">{data.slug}</dd>
              <dt className="text-muted-foreground">ID</dt>
              <dd className="break-all font-mono text-xs">{data.id}</dd>
              <dt className="text-muted-foreground">Tier</dt>
              <dd className="font-medium capitalize">{data.tier ?? 'Unavailable'}</dd>
              <dt className="text-muted-foreground">Workflows</dt>
              <dd className="font-medium tabular-nums">{data.workflow_count}</dd>
              {isGuest && (
                <>
                  <dt className="text-muted-foreground">Lifecycle</dt>
                  <dd className="font-medium capitalize">{lifecycle}</dd>
                  <dt className="text-muted-foreground">Lease deadline</dt>
                  <dd className="font-mono text-xs">{data.lease_deadline ?? 'Unavailable'}</dd>
                  <dt className="text-muted-foreground">Drain deadline</dt>
                  <dd className="font-mono text-xs">{data.drain_deadline ?? 'Unavailable'}</dd>
                  <dt className="text-muted-foreground">Changes</dt>
                  <dd className="font-medium">{mutationAllowed ? 'Available' : 'Closed'}</dd>
                </>
              )}
            </dl>

            {isGuest && lifecycle === 'expired' && (
              <div className="border-l-2 border-destructive/60 pl-4">
                <p className="text-sm font-medium">Choose a fresh Tenant</p>
                <p className="mt-1 max-w-2xl text-xs text-muted-foreground">
                  These handoffs never copy, merge, promote, or overwrite this expired Guest
                  Installation. It stays selected for local diagnosis unless a CLI flow succeeds.
                </p>
                <div className="mt-3 flex flex-wrap gap-2">
                  <Button
                    type="button"
                    size="sm"
                    onClick={() => setHandoff('guest')}
                    disabled={!frontend}
                  >
                    Start fresh Guest
                  </Button>
                  <Button
                    type="button"
                    size="sm"
                    variant="outline"
                    onClick={() => setHandoff('signup')}
                    disabled={!frontend}
                  >
                    Sign up
                  </Button>
                </div>
                {!frontend && (
                  <p className="mt-2 text-xs text-muted-foreground">
                    The configured Frontend URL is unavailable; no handoff can start.
                  </p>
                )}
                {command && (
                  <div className="mt-3 rounded-md border bg-muted/50 p-3">
                    <p className="text-xs text-muted-foreground">Run in a terminal</p>
                    <code className="mt-1 block overflow-x-auto text-xs">{command}</code>
                  </div>
                )}
              </div>
            )}
          </>
        )}
      </CardContent>
    </Card>
  );
}

export function SettingsPage() {
  const { theme, setTheme } = useTheme();
  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-2xl font-semibold tracking-tight">Settings</h1>
        <p className="text-sm text-muted-foreground">App preferences.</p>
      </div>
      <TenantCard />
      <Card>
        <CardHeader>
          <CardTitle className="text-base">Appearance</CardTitle>
          <CardDescription>Choose how Tickr looks.</CardDescription>
        </CardHeader>
        <CardContent className="flex gap-2">
          <Button variant={theme === 'light' ? 'default' : 'outline'} onClick={() => setTheme('light')}>
            <Sun size={16} className="mr-2" />
            Light
          </Button>
          <Button variant={theme === 'dark' ? 'default' : 'outline'} onClick={() => setTheme('dark')}>
            <Moon size={16} className="mr-2" />
            Dark
          </Button>
          <Button variant={theme === 'system' ? 'default' : 'outline'} onClick={() => setTheme('system')}>
            <Monitor size={16} className="mr-2" />
            System
          </Button>
        </CardContent>
      </Card>
    </div>
  );
}
