use tokio::sync::{mpsc, oneshot};

use crate::port::{InputPort, OutputPort};

pub struct BarrierActor<A, B> {
    input_a_rx: oneshot::Receiver<mpsc::Receiver<A>>,
    input_b_rx: oneshot::Receiver<mpsc::Receiver<B>>,
    output_tx: oneshot::Receiver<mpsc::Sender<(A, B)>>,
}

impl<A: Send + 'static, B: Send + 'static> BarrierActor<A, B> {
    pub fn new() -> (Self, InputPort<A>, InputPort<B>, OutputPort<(A, B)>) {
        let (in_a_tx, in_a_rx) = oneshot::channel();
        let (in_b_tx, in_b_rx) = oneshot::channel();
        let (out_tx, out_rx) = oneshot::channel();
        (
            BarrierActor {
                input_a_rx: in_a_rx,
                input_b_rx: in_b_rx,
                output_tx: out_rx,
            },
            InputPort(in_a_tx),
            InputPort(in_b_tx),
            OutputPort(out_tx),
        )
    }

    pub async fn run(self) {
        let mut rx_a = self.input_a_rx.await.unwrap();
        let mut rx_b = self.input_b_rx.await.unwrap();
        let tx = self.output_tx.await.unwrap();
        loop {
            let (a_opt, b_opt) = tokio::join!(rx_a.recv(), rx_b.recv());
            match (a_opt, b_opt) {
                (Some(a), Some(b)) => {
                    if tx.send((a, b)).await.is_err() {
                        break;
                    }
                }
                _ => break,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        graph::Graph,
        port::{sink, source},
    };

    #[tokio::test]
    async fn barrier_pairs_one_from_each_input() {
        let (actor, in_a, in_b, output) = BarrierActor::<i32, &'static str>::new();
        let tx_a = source(in_a);
        let tx_b = source(in_b);
        let mut rx = sink(output);

        let mut graph = Graph::new();
        graph.add(actor.run());

        tx_a.send(42).await.unwrap();
        tx_b.send("hello").await.unwrap();
        drop(tx_a);
        drop(tx_b);

        assert_eq!(rx.recv().await.unwrap(), (42, "hello"));
        assert!(rx.recv().await.is_none());

        graph.run().await;
    }
}
