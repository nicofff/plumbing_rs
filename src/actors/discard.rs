use tokio::sync::{mpsc, oneshot};

use crate::port::InputPort;

pub struct DiscardActor<T> {
    input_rx: oneshot::Receiver<mpsc::Receiver<T>>,
}

impl<T: Send + 'static> DiscardActor<T> {
    pub fn new() -> (Self, InputPort<T>) {
        let (tx, rx) = oneshot::channel();
        (DiscardActor { input_rx: rx }, InputPort(tx))
    }

    pub async fn run(self) {
        let mut rx = self.input_rx.await.unwrap();
        while rx.recv().await.is_some() {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{graph::Graph, port::source};

    #[tokio::test]
    async fn discard_consumes_all_messages() {
        let (actor, input) = DiscardActor::<i32>::new();
        let tx = source(input);

        let mut graph = Graph::new();
        graph.add(actor.run());

        tx.send(1).await.unwrap();
        tx.send(2).await.unwrap();
        tx.send(3).await.unwrap();
        drop(tx);

        graph.run().await;
    }
}
