use tokio::sync::{mpsc, oneshot};

use crate::port::{InputPort, OutputPort};

pub struct CopyActor<T> {
    input_rx: oneshot::Receiver<mpsc::Receiver<T>>,
    output1_tx: oneshot::Receiver<mpsc::Sender<T>>,
    output2_tx: oneshot::Receiver<mpsc::Sender<T>>,
}

impl<T: Clone + Send + 'static> CopyActor<T> {
    pub fn new() -> (Self, InputPort<T>, OutputPort<T>, OutputPort<T>) {
        let (in_tx, in_rx) = oneshot::channel();
        let (out1_tx, out1_rx) = oneshot::channel();
        let (out2_tx, out2_rx) = oneshot::channel();
        (
            CopyActor { input_rx: in_rx, output1_tx: out1_rx, output2_tx: out2_rx },
            InputPort(in_tx),
            OutputPort(out1_tx),
            OutputPort(out2_tx),
        )
    }

    pub async fn run(self) {
        let mut rx = self.input_rx.await.unwrap();
        let tx1 = self.output1_tx.await.unwrap();
        let tx2 = self.output2_tx.await.unwrap();
        while let Some(msg) = rx.recv().await {
            if tx1.send(msg.clone()).await.is_err() {
                break;
            }
            if tx2.send(msg).await.is_err() {
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{graph::Graph, port::{source, sink}};

    #[tokio::test]
    async fn copy_broadcasts_to_both_outputs() {
        let (actor, input, out1, out2) = CopyActor::<i32>::new();
        let tx = source(input);
        let mut rx1 = sink(out1);
        let mut rx2 = sink(out2);

        let mut graph = Graph::new();
        graph.add(actor.run());

        tx.send(42).await.unwrap();
        drop(tx);

        assert_eq!(rx1.recv().await.unwrap(), 42);
        assert_eq!(rx2.recv().await.unwrap(), 42);

        graph.run().await;
    }
}
