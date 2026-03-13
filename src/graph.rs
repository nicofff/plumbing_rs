use futures::future::join_all;
use tokio::task::JoinHandle;

pub struct Graph {
    handles: Vec<JoinHandle<()>>,
}

impl Graph {
    pub fn new() -> Self {
        Graph {
            handles: Vec::new(),
        }
    }

    /// Spawn an actor's run future as a tokio task.
    pub fn add<F>(&mut self, fut: F)
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        self.handles.push(tokio::spawn(fut));
    }

    /// Await all spawned actors to completion.
    pub async fn run(self) {
        join_all(self.handles).await;
    }
}

impl Default for Graph {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn graph_runs_all_tasks_to_completion() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        let counter = Arc::new(AtomicUsize::new(0));
        let mut graph = Graph::new();

        for _ in 0..3 {
            let c = Arc::clone(&counter);
            graph.add(async move {
                c.fetch_add(1, Ordering::SeqCst);
            });
        }

        graph.run().await;
        assert_eq!(counter.load(Ordering::SeqCst), 3);
    }
}
