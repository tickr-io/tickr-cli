# tickr/dsl/loop_test.ncl
#
# Positive-path projection tests for canonical dormant Loop regions. Structural
# rejection cases are covered at the Conductor lowering boundary, which is the
# authoritative cross-region scope validator.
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
  entries = [ { from = source, to = repair } ],
  maxIterations = 5,
  exitTo = publish,
} in
let outer = mkLoop {
  name = "outer",
  tasks = [ source, inner, publish ],
  entryFrom = upstream,
  exhaustedTo = publish,
} in
let alias = mkLoop { name = "alias", task = inspect, producer = inspect, exitFrom = [ inspect ] } in

[
  check (inner.kind == "loop-region"),
  check (inner.max_iterations == 5),
  check (std.array.length inner.loop_members == 2),
  check ((std.array.at 0 inner.loop_members).kind == "task"),
  check ((std.array.at 1 inner.loop_members).task == "repair"),
  check ((std.array.at 0 inner.entries).ordinal == 0),
  check ((std.array.at 0 inner.entries).from == "source"),
  check ((std.array.at 0 inner.entries).to == "repair"),
  check (inner.exit_to == "publish"),
  check (inner.edges == []),
  check (outer.max_iterations == 10),
  check (std.array.length outer.tasks == 4),
  check ((std.array.at 1 outer.loop_members).kind == "loop"),
  check ((std.array.at 1 outer.loop_members).region.name == "inner"),
  check ((std.array.at 0 outer.entries).to == "source"),
  check (outer.exhausted_to == "publish"),
  check (alias.legacy_producer == "inspect"),
  check (alias.legacy_exit_from == [ "inspect" ]),
  check (!std.record.has_field "routing_vars" (std.array.first alias.tasks)),
]
