use tokio::sync::{mpsc, oneshot};

use crate::port::{InputPort, OutputPort};

pub struct FilterActor<T> {
    input_rx: oneshot::Receiver<mpsc::Receiver<T>>,
    output_tx: oneshot::Receiver<mpsc::Sender<T>>,
    f: Box<dyn Fn(&T) -> bool + Send + 'static>,
}

impl<T: Send + 'static> FilterActor<T> {
    pub fn new(f: impl Fn(&T) -> bool + Send + 'static) -> (Self, InputPort<T>, OutputPort<T>) {
        let (in_tx, in_rx) = oneshot::channel();
        let (out_tx, out_rx) = oneshot::channel();
        (
            FilterActor {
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
            if (self.f)(&msg) && tx.send(msg).await.is_err() {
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
    async fn filter_passes_matching_messages() {
        let (actor, input, output) = FilterActor::new(|x: &i32| *x > 5);
        let tx = source(input);
        let mut rx = sink(output);

        let mut graph = Graph::new();
        graph.add(actor.run());

        tx.send(3).await.unwrap(); // dropped
        tx.send(7).await.unwrap(); // passes
        tx.send(2).await.unwrap(); // dropped
        tx.send(9).await.unwrap(); // passes
        drop(tx);

        assert_eq!(rx.recv().await.unwrap(), 7);
        assert_eq!(rx.recv().await.unwrap(), 9);
        assert!(rx.recv().await.is_none());

        graph.run().await;
    }
}
