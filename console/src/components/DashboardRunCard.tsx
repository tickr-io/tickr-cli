import { useMemo } from 'react';
import { ChevronDown } from 'lucide-react';
import { Link } from 'react-router-dom';
import { useInstanceSnapshot } from '@/api/hooks';
import type { ClockInstance, SnapshotTaskDef, SnapshotTaskInstance } from '@/api/client';
import { StateBadge } from '@/components/StateBadge';
import { OperatorCode } from '@/components/OperatorCode';
import { Button } from '@/components/ui/button';
import { cn } from '@/lib/utils';

function localHHMM(iso: string | null | undefined): string {
  if (!iso) return '—';
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return '—';
  return `${String(date.getHours()).padStart(2, '0')}:${String(date.getMinutes()).padStart(2, '0')}`;
}

function latestFirst(
  rows: SnapshotTaskInstance[],
  taskOrder: ReadonlyMap<string, number>,
): SnapshotTaskInstance[] {
  return [...rows].sort((a, b) => {
    const taskDelta = (taskOrder.get(a.task_id) ?? Number.MAX_SAFE_INTEGER)
      - (taskOrder.get(b.task_id) ?? Number.MAX_SAFE_INTEGER);
    return taskDelta || b.attempt - a.attempt || a.id.localeCompare(b.id);
  });
}

interface DashboardRunCardProps {
  instance: ClockInstance;
  expanded: boolean;
  onExpandedChange: (expanded: boolean) => void;
  onNavigate: () => void;
}

/**
 * One concrete Workflow instance selected from the radial day-clock. The clock
 * row carries enough identity for the always-visible summary; the full snapshot
 * is fetched only while Tasks is expanded.
 */
export function DashboardRunCard({
  instance,
  expanded,
  onExpandedChange,
  onNavigate,
}: DashboardRunCardProps) {
  const snapshot = useInstanceSnapshot(instance.id, { enabled: expanded });
  const route = `/workflows/${instance.workflow_id}/instances/${instance.id}`;
  const taskRegionId = `dashboard-run-tasks-${instance.id}`;

  const taskModel = useMemo(() => {
    if (!snapshot.data) {
      return {
        rows: [] as SnapshotTaskInstance[],
        definitions: new Map<string, SnapshotTaskDef>(),
      };
    }
    const definitions = new Map(snapshot.data.tasks.map((task) => [task.id, task]));
    const taskOrder = new Map(snapshot.data.tasks.map((task, index) => [task.id, index]));
    return {
      rows: latestFirst(snapshot.data.task_instances, taskOrder),
      definitions,
    };
  }, [snapshot.data]);

  return (
    <article
      className={cn(
        'overflow-hidden rounded-lg border bg-card text-card-foreground transition-colors',
        expanded && 'border-primary/40',
      )}
    >
      <div className="space-y-2.5 px-3.5 py-3">
        <div className="flex items-start gap-3">
          <Link
            to={route}
            onClick={onNavigate}
            className="line-clamp-2 min-w-0 flex-1 text-sm font-semibold leading-snug hover:text-primary hover:underline hover:underline-offset-2 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
          >
            {instance.name || 'Unnamed run'}
          </Link>
          <StateBadge state={instance.state} />
        </div>

        <div className="flex min-w-0 items-center gap-1.5 text-xs text-muted-foreground">
          <span>Workflow</span>
          <span aria-hidden>·</span>
          <span className="truncate font-mono">{instance.workflow_name || 'unnamed'}</span>
        </div>

        <div className="flex items-center gap-2 border-t pt-2 text-xs text-muted-foreground">
          <span className="tabular-nums text-foreground/80">{localHHMM(instance.scheduled_at)}</span>
          <span aria-hidden className="text-border">·</span>
          <OperatorCode
            code={instance.workflow_instance_code}
            uuid={instance.id}
            label={`Workflow instance ${instance.name}`}
          />
          <Link
            to={route}
            onClick={onNavigate}
            className="ml-auto hover:text-primary focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
          >
            Open run ↗
          </Link>
        </div>

        <nav
          aria-label={`Views for ${instance.name || 'Workflow instance'}`}
          className="flex flex-wrap items-center gap-1.5 border-t pt-2"
        >
          {[
            ['Graph', 'graph'],
            ['Timeline', 'timeline'],
            ['Context', 'context'],
            ['Gates', 'gates'],
          ].map(([label, tab]) => (
            <Button key={tab} asChild variant="outline" size="sm" className="h-7 px-2 text-xs">
              <Link to={`${route}?tab=${tab}`} onClick={onNavigate}>
                {label}
              </Link>
            </Button>
          ))}
          <Button
            type="button"
            variant="ghost"
            size="sm"
            className="ml-auto h-7 gap-1 px-2 text-xs"
            aria-expanded={expanded}
            aria-controls={taskRegionId}
            onClick={() => onExpandedChange(!expanded)}
          >
            Tasks
            <ChevronDown
              size={14}
              aria-hidden
              className={cn('transition-transform', expanded && 'rotate-180')}
            />
          </Button>
        </nav>
      </div>

      {expanded && (
        <div id={taskRegionId} className="border-t bg-muted/20 px-3.5 py-3">
          {snapshot.isLoading && !snapshot.data ? (
            <p className="text-xs text-muted-foreground">Loading Task instances…</p>
          ) : snapshot.error ? (
            <div className="flex items-center justify-between gap-3 text-xs text-destructive">
              <span>Task instances could not be loaded.</span>
              <Button variant="outline" size="sm" className="h-7 px-2 text-xs" onClick={() => snapshot.refetch()}>
                Retry
              </Button>
            </div>
          ) : snapshot.data ? (
            <div className="space-y-2.5">
              <div className="flex items-center justify-between gap-2 text-xs">
                <strong>Task instances</strong>
                <span className="text-muted-foreground">
                  {snapshot.data.task_instances.length} minted · {snapshot.data.tasks.length} declared
                </span>
              </div>
              {taskModel.rows.length === 0 ? (
                <p className="rounded-md border border-dashed px-3 py-4 text-center text-xs text-muted-foreground">
                  No Task instances have been minted.
                </p>
              ) : (
                <ul className="space-y-1.5">
                  {taskModel.rows.map((task) => {
                    const taskDef = taskModel.definitions.get(task.task_id);
                    const taskRoute = `${route}/tasks/${task.id}`;
                    return (
                      <li key={task.id} className="rounded-md border bg-card px-2.5 py-2">
                        <div className="flex items-start gap-2">
                          <Link
                            to={taskRoute}
                            onClick={onNavigate}
                            className="line-clamp-2 min-w-0 flex-1 text-xs font-medium leading-snug hover:text-primary hover:underline hover:underline-offset-2 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                          >
                            {task.name}
                          </Link>
                          <StateBadge state={task.state} reason={task.cancel_reason} />
                        </div>
                        <div className="mt-1">
                          <OperatorCode
                            code={task.task_instance_code}
                            uuid={task.id}
                            label={`Task instance ${task.name}`}
                          />
                        </div>
                        <div className="mt-2 flex flex-wrap items-center gap-1.5">
                          <span className="mr-auto font-mono text-[11px] text-muted-foreground">
                            attempt {task.attempt + 1}
                            {taskDef ? ` / ${taskDef.max_attempts}` : ''}
                          </span>
                          {[
                            ['Logs', 'logs'],
                            ['Gates', 'gates'],
                            ['Events', 'events'],
                          ].map(([label, tab]) => (
                            <Button key={tab} asChild variant="outline" size="sm" className="h-7 px-2 text-[11px]">
                              <Link to={`${taskRoute}?tab=${tab}`} onClick={onNavigate}>
                                {label}
                              </Link>
                            </Button>
                          ))}
                        </div>
                      </li>
                    );
                  })}
                </ul>
              )}
            </div>
          ) : null}
        </div>
      )}
    </article>
  );
}
