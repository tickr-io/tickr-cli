# tickr/dsl/loop.ncl
#
# Internal module — do not import directly; see `lib.ncl`.
#
# `mkLoop` remains group-shaped for `mkWorkflow`, but now exports explicit,
# dormant Loop-region metadata. It deliberately emits no `loop_control`
# routing-variable declaration, `kind = "loop"` scheduling edge, or predicate
# gate. The Conductor lowers `loop_members` recursively before ordinary group
# flattening and keeps normal registration/dispatch fail-closed until the
# complete Loop-regions capability is available.
let contracts = import "contracts.ncl" in
let Identifier = contracts.Identifier in
let TaskRef = contracts.TaskRef in
let Nullable = contracts.Nullable in

# A direct member is either a Task-shaped record or another `mkLoop` value.
# Both expose an author name; the `kind = "loop-region"` discriminant is
# projected by `mkLoop` and consumed by the recursive lowering boundary.
let LoopMemberRef = std.contract.from_validator (fun value =>
  if !std.is_record value || !std.record.has_field "name" value then
    'Error {
      message = "Loop member must be an `mkTask` or nested `mkLoop` value",
      notes = [ "pass a named value produced by `mkTask` or `mkLoop`" ],
    }
  else
    'Ok) in

let LoopEntryRef = {
  from | TaskRef,
  to | TaskRef,
} in

let PositiveIterations = std.contract.from_validator (fun value =>
  if !std.is_number value then
    'Error { message = "maxIterations must be a positive whole number" }
  else if value % 1 != 0 then
    'Error { message = "maxIterations must be a positive whole number" }
  else if value <= 0 then
    'Error { message = "maxIterations must be positive" }
  else
    'Ok) in

# `task` and `entryFrom` are compatibility aliases. `producer` and `exitFrom`
# remain accepted only so the parser can emit deprecation diagnostics; neither
# grants canonical control or teardown authority.
let LoopInput = {
  name | Identifier,
  task | Nullable TaskRef,
  tasks | Nullable (Array LoopMemberRef),
  entries | Array LoopEntryRef,
  entryFrom | Nullable TaskRef,
  exitTo | Nullable TaskRef,
  exhaustedTo | Nullable TaskRef,
  maxIterations | Nullable PositiveIterations,
  producer | Nullable TaskRef,
  exitFrom | Nullable (Array TaskRef),
} in

{
  mkLoop = fun cfg =>
    let c = (
      {
        task | default = null,
        tasks | default = null,
        entries | default = [],
        entryFrom | default = null,
        exitTo | default = null,
        exhaustedTo | default = null,
        maxIterations | default = null,
        producer | default = null,
        exitFrom | default = null,
      }
      & cfg
    ) | LoopInput in

    # `tasks` wins over the historical single-member `task` alias.
    let body =
      if c.tasks != null then
        c.tasks
      else if c.task != null then
        [ c.task ]
      else
        std.fail_with "mkLoop requires `tasks` (an ordered list) or `task` (a single task)"
    in
    let body =
      if std.array.length body == 0 then
        std.fail_with "mkLoop `tasks` must be non-empty"
      else
        body
    in
    let head = std.array.first body in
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

    # `entryFrom` is the one-entry compatibility alias and always targets the
    # ordered first direct member. Explicit `entries` wins when both are given.
    let authoredEntries =
      if std.array.length c.entries > 0 then
        c.entries
      else if c.entryFrom != null then
        [ { from = c.entryFrom, to = head } ]
      else
        []
    in
    let projectedEntries = std.array.map_with_index (fun i entry => {
      from = entry.from.name,
      to = entry.to.name,
      ordinal = i,
    }) authoredEntries in

    {
      kind = "loop-region",
      name = c.name,
      args = [],
      tasks = flatTasks,
      outputs = [],
      edges = [],
      loop_members = loopMembers,
      entries = projectedEntries,
      max_iterations = if c.maxIterations == null then 10 else c.maxIterations,
    }
    & (if c.exitTo != null then { exit_to = c.exitTo.name } else {})
    & (if c.exhaustedTo != null then { exhausted_to = c.exhaustedTo.name } else {})
    & (if c.producer != null then { legacy_producer = c.producer.name } else {})
    & (if c.exitFrom != null then {
      legacy_exit_from = std.array.map (fun task => task.name) c.exitFrom,
    } else {}),
}
