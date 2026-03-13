use tokio::sync::{mpsc, oneshot};

use crate::port::{InputPort, OutputPort};

pub struct MergeActor<T> {
    input1_rx: oneshot::Receiver<mpsc::Receiver<T>>,
    input2_rx: oneshot::Receiver<mpsc::Receiver<T>>,
    output_tx: oneshot::Receiver<mpsc::Sender<T>>,
}

impl<T: Send + 'static> MergeActor<T> {
    pub fn new() -> (Self, InputPort<T>, InputPort<T>, OutputPort<T>) {
        let (in1_tx, in1_rx) = oneshot::channel();
        let (in2_tx, in2_rx) = oneshot::channel();
        let (out_tx, out_rx) = oneshot::channel();
        (
            MergeActor { input1_rx: in1_rx, input2_rx: in2_rx, output_tx: out_rx },
            InputPort(in1_tx),
            InputPort(in2_tx),
            OutputPort(out_tx),
        )
    }

    pub async fn run(self) {
        let mut rx1 = self.input1_rx.await.unwrap();
        let mut rx2 = self.input2_rx.await.unwrap();
        let tx = self.output_tx.await.unwrap();
        let mut rx1_done = false;
        let mut rx2_done = false;
        loop {
            if rx1_done && rx2_done {
                break;
            }
            tokio::select! {
                msg = rx1.recv(), if !rx1_done => match msg {
                    Some(v) => { if tx.send(v).await.is_err() { break; } }
                    None => { rx1_done = true; }
                },
                msg = rx2.recv(), if !rx2_done => match msg {
                    Some(v) => { if tx.send(v).await.is_err() { break; } }
                    None => { rx2_done = true; }
                },
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{graph::Graph, port::{source, sink}};

    #[tokio::test]
    async fn merge_forwards_from_both_inputs() {
        let (actor, in1, in2, output) = MergeActor::<i32>::new();
        let tx1 = source(in1);
        let tx2 = source(in2);
        let mut rx = sink(output);

        let mut graph = Graph::new();
        graph.add(actor.run());

        tx1.send(1).await.unwrap();
        tx2.send(2).await.unwrap();
        drop(tx1);
        drop(tx2);

        let mut results = vec![rx.recv().await.unwrap(), rx.recv().await.unwrap()];
        results.sort();
        assert_eq!(results, vec![1, 2]);

        assert!(rx.recv().await.is_none());
        graph.run().await;
    }
}
