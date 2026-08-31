# tickr/dsl/loop_test.ncl
#
# Positive-path projection tests for canonical explicit Loop regions. Structural
# cross-region rejection remains authoritative at the Conductor boundary.
let { mkTask, mkLoop, .. } = import "lib.ncl" in
let check = fun value => (value | std.test.Assert) in
let upstream = mkTask { name = "upstream", args = [], nix_expression_path = "x" } in
let source = mkTask { name = "source", args = [], nix_expression_path = "x" } in
let inspect = mkTask { name = "inspect", args = [], nix_expression_path = "x" } in
let repair = mkTask { name = "repair", args = [], nix_expression_path = "x" } in
let publish = mkTask { name = "publish", args = [], nix_expression_path = "x" } in

let inner = mkLoop {
  name = "inner",
  tasks = [ inspect, repair ],
  entries = [
    { source = { kind = "parent-selection" }, to = inspect },
    { source = { kind = "task", task = source }, to = repair },
  ],
  maxIterations = 5,
  exitTo = publish,
} in
let outer = mkLoop {
  name = "outer",
  tasks = [ source, inner, publish ],
  entries = [
    { source = { kind = "workflow-start" }, to = source },
  ],
  maxIterations = 10,
  exhaustedTo = upstream,
} in

[
  check (inner.kind == "loop-region"),
  check (inner.max_iterations == 5),
  check (std.array.length inner.loop_members == 2),
  check ((std.array.at 0 inner.loop_members).kind == "task"),
  check ((std.array.at 1 inner.loop_members).task == "repair"),
  check ((std.array.at 0 inner.entries).ordinal == 0),
  check ((std.array.at 0 inner.entries).source.kind == "parent-selection"),
  check (!std.record.has_field "task" (std.array.at 0 inner.entries).source),
  check ((std.array.at 1 inner.entries).source.kind == "task"),
  check ((std.array.at 1 inner.entries).source.task == "source"),
  check ((std.array.at 1 inner.entries).to == "repair"),
  check (inner.exit_to == "publish"),
  check (inner.edges == []),
  check (outer.max_iterations == 10),
  check (std.array.length outer.tasks == 4),
  check ((std.array.at 1 outer.loop_members).kind == "loop"),
  check ((std.array.at 1 outer.loop_members).region.name == "inner"),
  check ((std.array.at 0 outer.entries).source.kind == "workflow-start"),
  check ((std.array.at 0 outer.entries).to == "source"),
  check (outer.exhausted_to == "upstream"),
]
