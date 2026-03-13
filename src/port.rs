use tokio::sync::{mpsc, oneshot};

const CHANNEL_BUFFER: usize = 32;

/// A handle representing the output of an actor. Must be connected or passed to `sink()`.
/// Wraps a oneshot that delivers the mpsc::Sender to the producing actor at connect time.
#[must_use]
pub struct OutputPort<T>(pub(crate) oneshot::Sender<mpsc::Sender<T>>);

/// A handle representing the input of an actor. Must be connected or passed to `source()`.
/// Wraps a oneshot that delivers the mpsc::Receiver to the consuming actor at connect time.
#[must_use]
pub struct InputPort<T>(pub(crate) oneshot::Sender<mpsc::Receiver<T>>);

/// Wires an output port to an input port, creating the underlying mpsc channel.
/// Consumes both ports — all ports must be connected for the graph to compile.
pub fn connect<T: Send + 'static>(out: OutputPort<T>, inp: InputPort<T>) {
    let (tx, rx) = mpsc::channel(CHANNEL_BUFFER);
    let _ = out.0.send(tx);
    let _ = inp.0.send(rx);
}

/// Connects an external mpsc::Sender to an actor's input port.
/// Use this to inject data into the graph from outside.
pub fn source<T: Send + 'static>(inp: InputPort<T>) -> mpsc::Sender<T> {
    let (tx, rx) = mpsc::channel(CHANNEL_BUFFER);
    let _ = inp.0.send(rx);
    tx
}

/// Connects an actor's output port to an external mpsc::Receiver.
/// Use this to collect data from the graph from outside.
pub fn sink<T: Send + 'static>(out: OutputPort<T>) -> mpsc::Receiver<T> {
    let (tx, rx) = mpsc::channel(CHANNEL_BUFFER);
    let _ = out.0.send(tx);
    rx
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::{mpsc, oneshot};

    #[tokio::test]
    async fn connect_delivers_channel_endpoints() {
        let (out_oneshot_tx, out_oneshot_rx) = oneshot::channel::<mpsc::Sender<i32>>();
        let (in_oneshot_tx, in_oneshot_rx) = oneshot::channel::<mpsc::Receiver<i32>>();

        let out_port = OutputPort(out_oneshot_tx);
        let in_port = InputPort(in_oneshot_tx);

        connect(out_port, in_port);

        let tx = out_oneshot_rx.await.unwrap();
        let mut rx = in_oneshot_rx.await.unwrap();

        tx.send(42).await.unwrap();
        assert_eq!(rx.recv().await.unwrap(), 42);
    }

    #[tokio::test]
    async fn source_delivers_external_sender() {
        let (in_oneshot_tx, in_oneshot_rx) = oneshot::channel::<mpsc::Receiver<i32>>();
        let in_port = InputPort(in_oneshot_tx);

        let tx = source(in_port);
        let mut rx = in_oneshot_rx.await.unwrap();

        tx.send(99).await.unwrap();
        assert_eq!(rx.recv().await.unwrap(), 99);
    }

    #[tokio::test]
    async fn sink_delivers_external_receiver() {
        let (out_oneshot_tx, out_oneshot_rx) = oneshot::channel::<mpsc::Sender<i32>>();
        let out_port = OutputPort(out_oneshot_tx);

        let mut rx = sink(out_port);
        let tx = out_oneshot_rx.await.unwrap();

        tx.send(77).await.unwrap();
        assert_eq!(rx.recv().await.unwrap(), 77);
    }
}
