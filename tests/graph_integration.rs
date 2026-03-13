use plumbing_rs::{
    Graph, connect, source, sink,
    actors::{MapActor, FilterActor, CopyActor, DiscardActor},
};

#[tokio::test]
async fn end_to_end_map_filter_copy() {
    let (map_actor, map_in, map_out) = MapActor::new(|x: i32| x * 2);
    let (filter_actor, filter_in, filter_out) = FilterActor::new(|x: &i32| *x > 5);
    let (copy_actor, copy_in, copy_out1, copy_out2) = CopyActor::<i32>::new();
    let (discard_actor, discard_in) = DiscardActor::<i32>::new();

    connect(map_out, filter_in);
    connect(filter_out, copy_in);
    connect(copy_out2, discard_in);

    let tx = source(map_in);
    let mut rx = sink(copy_out1);

    let mut graph = Graph::new();
    graph.add(map_actor.run());
    graph.add(filter_actor.run());
    graph.add(copy_actor.run());
    graph.add(discard_actor.run());

    tx.send(1).await.unwrap(); // 1*2=2, filtered out (<=5)
    tx.send(3).await.unwrap(); // 3*2=6, passes, copied
    tx.send(5).await.unwrap(); // 5*2=10, passes, copied
    drop(tx);

    assert_eq!(rx.recv().await.unwrap(), 6);
    assert_eq!(rx.recv().await.unwrap(), 10);
    assert!(rx.recv().await.is_none());

    graph.run().await;
}

// To verify compile-time port enforcement, temporarily uncomment this:
// fn _compile_error_test() {
//     let (_actor, _in, _out) = MapActor::new(|x: i32| x);
//     // _out is an unused OutputPort — with #![deny(unused_must_use)] this is a compile error
// }
