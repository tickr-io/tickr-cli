use prost::Message;
use tickr_proto::runnable as rp;
use tickr_proto::workflow as wf;
use uuid::Uuid;

#[test]
fn loop_boundary_hyperedge_round_trips_exact_authority() {
    let loop_id = Uuid::new_v4();
    let route_id = Uuid::new_v5(&loop_id, b"loop-boundary/ENTRY/0");
    let edge = wf::Edge {
        id: route_id.to_string(),
        sources: vec![Uuid::new_v4().to_string()],
        targets: vec![Uuid::new_v4().to_string()],
        kind: wf::EdgeKind::LoopBoundary as i32,
        gates: Vec::new(),
        loop_boundary: Some(wf::LoopBoundary {
            loop_id: loop_id.to_string(),
            kind: wf::LoopBoundaryKind::Entry as i32,
            entry_ordinal: Some(0),
        }),
    };

    let decoded =
        wf::Edge::decode(edge.encode_to_vec().as_slice()).expect("Loop boundary HyperEdge decodes");
    assert_eq!(decoded, edge);
}

#[test]
fn runnable_loop_boundary_preserves_runtime_graph_authority() {
    let loop_id = Uuid::new_v4();
    let boundary = wf::LoopBoundary {
        loop_id: loop_id.to_string(),
        kind: wf::LoopBoundaryKind::Succeeded as i32,
        entry_ordinal: None,
    };
    let edge = rp::RunnableEdge {
        id: Uuid::new_v5(&loop_id, b"loop-boundary/SUCCEEDED").to_string(),
        sources: vec![Uuid::new_v4().to_string()],
        targets: vec![Uuid::new_v4().to_string()],
        kind: wf::EdgeKind::LoopBoundary as i32,
        gates: Vec::new(),
        loop_boundary: Some(boundary),
    };

    let decoded = rp::RunnableEdge::decode(edge.encode_to_vec().as_slice())
        .expect("runnable Loop boundary decodes");
    assert_eq!(decoded, edge);
}
