# Compatibility fixture: deprecated `producer` remains accepted and retained
# as legacy-control identity, but it emits no `loop_control` declaration,
# predicate gate, or Loop scheduling edge.
let utils = import "lib.ncl" in
let inspect = utils.mkTask {
  name = "inspect",
  args = [],
  nix_expression_path = "x",
  outputs = [],
} in
let decide = utils.mkTask {
  name = "decide",
  args = [],
  nix_expression_path = "x",
  outputs = [],
} in
let finalize = utils.mkTask {
  name = "finalize",
  args = [],
  nix_expression_path = "x",
  outputs = [],
} in
utils.mkWorkflow {
  slug = "non-head-loop-controller",
  name = "non_head_loop_controller",
  args = [],
  outputs = [],
  tasks = [
    utils.mkLoop {
      name = "controlled-body",
      tasks = [ inspect, decide ],
      producer = decide,
      exitTo = finalize,
    },
    utils.mkTaskGroup {
      name = "after-loop",
      args = [],
      outputs = [],
      tasks = [ finalize ],
    },
  ],
}
