# A two-member canonical Loop region authored with one `mkLoop` call.
# Direct member order is `griller`, `grilly`; successful completion points at
# ordinary downstream Task `judge`. The dormant definition emits no legacy
# routing-control declaration or Loop scheduling edges.
let utils = import "lib.ncl" in
let griller = utils.mkTask {
  name = "griller",
  args = [],
  nix_expression_path = "x",
  outputs = [],
} in
let grilly = utils.mkTask {
  name = "grilly",
  args = [],
  nix_expression_path = "x",
  outputs = [],
} in
let judge = utils.mkTask {
  name = "judge",
  args = [],
  nix_expression_path = "x",
  outputs = [],
} in
utils.mkWorkflow {
  slug = "debate",
  name = "debate",
  args = [],
  outputs = [],
  tasks = [
    utils.mkLoop {
      name = "debate-body",
      tasks = [ griller, grilly ],
      entries = [ { source = { kind = "workflow-start" }, to = grilly } ],
      maxIterations = 10,
      exitTo = judge,
    },
    utils.mkTaskGroup { name = "verdict", args = [], outputs = [], tasks = [ judge ] },
  ],
}
