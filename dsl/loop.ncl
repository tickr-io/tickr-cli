# tickr/dsl/loop.ncl
#
# Internal module — do not import directly; see `lib.ncl`.
#
# `mkLoop` remains group-shaped for `mkWorkflow`, but exports complete,
# explicit Loop-region metadata. It emits no routing variable, scheduling edge,
# predicate gate, or compatibility alias.
let contracts = import "contracts.ncl" in
let Identifier = contracts.Identifier in
let PositiveIterations = std.contract.from_validator (fun value =>
  if !std.is_number value then
    'Error { message = "maxIterations must be a positive whole number" }
  else if value % 1 != 0 then
    'Error { message = "maxIterations must be a positive whole number" }
  else if value <= 0 then
    'Error { message = "maxIterations must be positive" }
  else
    'Ok) in

# A direct member is either a Task-shaped record or another `mkLoop` value.
let LoopMemberRef = std.contract.from_validator (fun value =>
  if !std.is_record value || !std.record.has_field "name" value then
    'Error {
      message = "Loop member must be an `mkTask` or nested `mkLoop` value",
      notes = [ "pass a named value produced by `mkTask` or `mkLoop`" ],
    }
  else
    'Ok) in

let LoopEntrySourceRef = std.contract.from_validator (fun value =>
  if !std.is_record value || !std.record.has_field "kind" value then
    'Error {
      message = "Loop entry source must declare `kind`",
      notes = [ "use workflow-start, task, or parent-selection" ],
    }
  else
    let kind = value.kind in
    if kind == "task" then
      if !std.record.has_field "task" value
        || !std.is_record value.task
        || !std.record.has_field "name" value.task
      then
        'Error { message = "Loop task entry source must name an `mkTask` value" }
      else
        'Ok
    else if kind == "workflow-start" || kind == "parent-selection" then
      if std.record.has_field "task" value then
        'Error { message = "Only a task Loop entry source may carry `task`" }
      else
        'Ok
    else
      'Error {
        message = "Loop entry source kind must be workflow-start, task, or parent-selection",
      }) in

let LoopEntryRef = {
  source | LoopEntrySourceRef,
  to | LoopMemberRef,
} in

let Nullable = contracts.Nullable in
let LoopInput = {
  name | Identifier,
  tasks | Array LoopMemberRef,
  entries | Array LoopEntryRef,
  maxIterations | PositiveIterations,
  exitTo | Nullable LoopMemberRef,
  exhaustedTo | Nullable LoopMemberRef,
} in

let rejectLegacyField = fun field cfg =>
  if std.record.has_field field cfg then
    std.fail_with ("mkLoop `" ++ field ++ "` is no longer supported")
  else
    cfg
in

{
  mkLoop = fun cfg =>
    let cfg = rejectLegacyField "task" cfg in
    let cfg = rejectLegacyField "entryFrom" cfg in
    let cfg = rejectLegacyField "producer" cfg in
    let cfg = rejectLegacyField "exitFrom" cfg in
    let c = (
      {
        exitTo | default = null,
        exhaustedTo | default = null,
      }
      & cfg
    ) | LoopInput in
    let body =
      if std.array.length c.tasks == 0 then
        std.fail_with "mkLoop `tasks` must be non-empty"
      else
        c.tasks
    in
    let entries =
      if std.array.length c.entries == 0 then
        std.fail_with "mkLoop `entries` must be non-empty"
      else
        c.entries
    in
    let isLoop = fun member =>
      std.is_record member
      && (std.record.get_or "kind" "" member) == "loop-region"
    in

    # Keep ordinary Workflow-integrity validation unchanged by projecting the
    # complete leaf Task list once at the top-level group. Direct membership and
    # hierarchy remain separately preserved in `loop_members`.
    let flatTasks = std.array.flat_map (fun member =>
      if isLoop member then member.tasks else [ member ]) body
    in
    let loopMembers = std.array.map (fun member =>
      if isLoop member then
        { kind = "loop", region = member }
      else
        { kind = "task", task = member.name }) body
    in
    let projectedEntries = std.array.map_with_index (fun i entry =>
      {
        source =
          { kind = entry.source.kind }
          & (if entry.source.kind == "task" then
              { task = entry.source.task.name }
            else
              {}),
        to = entry.to.name,
        ordinal = i,
      }) entries
    in

    {
      kind = "loop-region",
      name = c.name,
      args = [],
      tasks = flatTasks,
      outputs = [],
      edges = [],
      loop_members = loopMembers,
      entries = projectedEntries,
      max_iterations = c.maxIterations,
    }
    & (if c.exitTo != null then { exit_to = c.exitTo.name } else {})
    & (if c.exhaustedTo != null then { exhausted_to = c.exhaustedTo.name } else {}),
}
