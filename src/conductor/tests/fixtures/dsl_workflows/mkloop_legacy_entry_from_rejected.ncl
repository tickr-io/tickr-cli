let tickr = import "lib.ncl" in
let poll = tickr.mkTask { name = "poll", args = [], nix_expression_path = "x" } in
tickr.mkLoop {
  name = "review",
  entryFrom = poll,
  tasks = [ poll ],
  entries = [ { source = { kind = "workflow-start" }, to = poll } ],
  maxIterations = 2,
}
