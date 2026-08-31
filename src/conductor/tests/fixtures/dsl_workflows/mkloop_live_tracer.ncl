# Runnable production-path fixture. Each Loop member stays Running long enough
# to observe the preceding member's Parked state in the live Console.
let tickr = import "lib.ncl" in
let member = fun taskName => tickr.mkTask {
  name = taskName,
  args = [ taskName, "90" ],
  nix_expression_path = "path:./examples#loopTracer",
  outputs = [],
} in
let a = member "A" in
let b = member "B" in
let c = member "C" in
let finish = member "finish" in
tickr.mkWorkflow {
  slug = "loop-live-tracer",
  name = "loop-live-tracer",
  args = [],
  outputs = [],
  tasks = [
    tickr.mkLoop {
      name = "root-cycle",
      tasks = [ a, b, c ],
      entries = [ { source = { kind = "workflow-start" }, to = b } ],
      maxIterations = 4,
      exitTo = finish,
    },
    tickr.mkTaskGroup {
      name = "after-loop",
      args = [],
      outputs = [],
      tasks = [ finish ],
    },
  ],
}
