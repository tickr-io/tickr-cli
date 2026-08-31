let tickr = import "lib.ncl" in
let poll = tickr.mkTask { name = "poll", args = [], nix_expression_path = "x" } in
tickr.mkLoop {
  name = "review",
  tasks = [],
  entries = [ { source = { kind = "workflow-start" }, to = poll } ],
  maxIterations = 2,
}
