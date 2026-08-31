# Two disjoint canonical Loop regions, one nested through depth four. This is
# definition-only evidence; normal registration and dispatch remain dormant.
let tickr = import "lib.ncl" in
let t = fun n => tickr.mkTask { name = n, args = [], nix_expression_path = "x" } in
let source_a = t "source_a" in
let source_b = t "source_b" in
let publish_a = t "publish_a" in
let publish_b = t "publish_b" in
let outer_head = t "outer_head" in
let inner_task = t "inner_task" in
let depth_3_task = t "depth_3_task" in
let depth_4_task = t "depth_4_task" in
let outer_after = t "outer_after" in
let other_first = t "other_first" in
let other_second = t "other_second" in
let depth_4 = tickr.mkLoop {
  name = "depth-4",
  tasks = [ depth_4_task ],
  entries = [ { source = { kind = "parent-selection" }, to = depth_4_task } ],
  maxIterations = 4,
} in
let depth_3 = tickr.mkLoop {
  name = "depth-3",
  tasks = [ depth_3_task, depth_4 ],
  entries = [
    { source = { kind = "parent-selection" }, to = depth_3_task },
    { source = { kind = "task", task = inner_task }, to = depth_4 },
  ],
  maxIterations = 3,
} in
let inner = tickr.mkLoop {
  name = "inner",
  tasks = [ inner_task, depth_3 ],
  entries = [
    { source = { kind = "parent-selection" }, to = inner_task },
    { source = { kind = "task", task = outer_head }, to = depth_3 },
  ],
  maxIterations = 2,
  exitTo = outer_after,
  exhaustedTo = outer_after,
} in
let outer = tickr.mkLoop {
  name = "outer",
  tasks = [ outer_head, inner, outer_after ],
  entries = [ { source = { kind = "task", task = source_a }, to = outer_head } ],
  maxIterations = 8,
  exitTo = publish_a,
} in
let other = tickr.mkLoop {
  name = "other",
  tasks = [ other_first, other_second ],
  entries = [ { source = { kind = "task", task = source_b }, to = other_first } ],
  maxIterations = 6,
  exitTo = publish_b,
} in
tickr.mkWorkflow {
  slug = "nested-regions",
  name = "nested_regions",
  args = [],
  outputs = [],
  tasks = [
    tickr.mkTaskGroup {
      name = "external",
      args = [],
      outputs = [],
      tasks = [ source_a, source_b, publish_a, publish_b ],
    },
    outer,
    other,
  ],
}
