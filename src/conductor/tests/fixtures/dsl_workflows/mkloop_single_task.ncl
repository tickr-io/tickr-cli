# One canonical root Loop with an explicit WorkflowStart entry, finite limit,
# and no routing declaration, predicate gate, or scheduling self-edge.
let utils = import "lib.ncl" in
let poll = utils.mkTask {
  name = "poll",
  args = [],
  nix_expression_path = "x",
  outputs = [],
} in
utils.mkWorkflow {
  slug = "poll-loop",
  name = "poll_loop",
  args = [],
  outputs = [],
  tasks = [ utils.mkLoop {
    name = "poll-loop-group",
    tasks = [ poll ],
    entries = [ { source = { kind = "workflow-start" }, to = poll } ],
    maxIterations = 5,
  } ],
}
