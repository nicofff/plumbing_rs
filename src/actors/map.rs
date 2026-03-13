use tokio::sync::{mpsc, oneshot};

use crate::port::{InputPort, OutputPort};

pub struct MapActor<A, B> {
    input_rx: oneshot::Receiver<mpsc::Receiver<A>>,
    output_tx: oneshot::Receiver<mpsc::Sender<B>>,
    f: Box<dyn Fn(A) -> B + Send + 'static>,
}

impl<A: Send + 'static, B: Send + 'static> MapActor<A, B> {
    pub fn new(f: impl Fn(A) -> B + Send + 'static) -> (Self, InputPort<A>, OutputPort<B>) {
        let (in_tx, in_rx) = oneshot::channel();
        let (out_tx, out_rx) = oneshot::channel();
        (
            MapActor {
                input_rx: in_rx,
                output_tx: out_rx,
                f: Box::new(f),
            },
            InputPort(in_tx),
            OutputPort(out_tx),
        )
    }

    pub async fn run(self) {
        let mut rx = self.input_rx.await.unwrap();
        let tx = self.output_tx.await.unwrap();
        while let Some(msg) = rx.recv().await {
            if tx.send((self.f)(msg)).await.is_err() {
                break;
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
    async fn map_transforms_each_message() {
        let (actor, input, output) = MapActor::new(|x: i32| x * 2);
        let tx = source(input);
        let mut rx = sink(output);

        let mut graph = Graph::new();
        graph.add(actor.run());

        tx.send(5).await.unwrap();
        assert_eq!(rx.recv().await.unwrap(), 10);

        tx.send(3).await.unwrap();
        assert_eq!(rx.recv().await.unwrap(), 6);

        drop(tx);
        graph.run().await;
    }

    #[tokio::test]
    async fn map_closes_output_when_input_closes() {
        let (actor, input, output) = MapActor::new(|x: i32| x + 1);
        let tx = source(input);
        let mut rx = sink(output);

        let mut graph = Graph::new();
        graph.add(actor.run());

        drop(tx);
        graph.run().await;
        assert!(rx.recv().await.is_none());
    }
}
