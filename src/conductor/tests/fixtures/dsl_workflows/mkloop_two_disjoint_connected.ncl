let tickr = import "lib.ncl" in
let t = fun n => tickr.mkTask { name = n, args = [], nix_expression_path = "x" } in
let prepare = t "prepare" in
let left_first = t "left-first" in
let left_second = t "left-second" in
let left_complete = t "left-complete" in
let right_first = t "right-first" in
let right_second = t "right-second" in
let right_complete = t "right-complete" in
let finish = t "finish" in
let left = tickr.mkLoop {
  name = "left-review",
  tasks = [ left_first, left_second ],
  entries = [ { source = { kind = "task", task = prepare }, to = left_first } ],
  maxIterations = 3,
  exitTo = left_complete,
} in
let right = tickr.mkLoop {
  name = "right-review",
  tasks = [ right_first, right_second ],
  entries = [ { source = { kind = "task", task = prepare }, to = right_first } ],
  maxIterations = 3,
  exitTo = right_complete,
} in
tickr.mkWorkflow {
  slug = "two-disjoint-connected",
  name = "two_disjoint_connected",
  args = [], outputs = [],
  tasks = [
    tickr.mkTaskGroup {
      name = "outside-loops", args = [], outputs = [],
      tasks = [ prepare, left_complete, right_complete, finish ],
      edges = [ tickr.mkEdge { from = [ left_complete, right_complete ], to = finish } ],
    },
    left,
    right,
  ],
}
