# One dormant canonical Loop region authored with the historical single-member
# `task` alias. It carries an explicit finite limit and emits no legacy
# `loop_control` declaration, predicate gate, or Loop scheduling self-edge.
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
  tasks = [ utils.mkLoop { name = "poll-loop-group", task = poll, maxIterations = 5 } ],
}
