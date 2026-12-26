//! A fixed number of runners share a fair queue. Each peer has at most
//! one in-flight job and one pending update per kind. No runner or
//! semaphore waiter is spawned for an update that must wait.
use crate::identity::NodeId;
use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

pub const WIDTH: usize = 8;

pub struct Fanout<T> {
    inner: Mutex<Queue<T>>,
}

struct Queue<T> {
    running: usize,
    ready: VecDeque<NodeId>,
    pending: HashMap<NodeId, VecDeque<T>>,
}

impl<T> Default for Fanout<T> {
    fn default() -> Self {
        Self {
            inner: Mutex::new(Queue {
                running: 0,
                ready: VecDeque::new(),
                pending: HashMap::new(),
            }),
        }
    }
}

impl<T> Fanout<T> {
    /// Start a runner only if this call reserves capacity for it.
    pub fn offer(
        &self,
        peer: NodeId,
        job: T,
        same_kind: impl Fn(&T, &T) -> bool,
    ) -> Option<(NodeId, T)> {
        let mut q = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(pending) = q.pending.get_mut(&peer) {
            if let Some(old) = pending.iter_mut().find(|old| same_kind(old, &job)) {
                *old = job;
            } else {
                pending.push_back(job);
            }
            return None;
        }
        q.pending.insert(peer, VecDeque::from([job]));
        q.ready.push_back(peer);
        q.take()
    }

    /// Rejoin at the back, so one busy peer cannot monopolize a slot.
    pub fn finish(&self, peer: NodeId) -> Option<(NodeId, T)> {
        let mut q = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        q.running -= 1;
        if q.pending[&peer].is_empty() {
            q.pending.remove(&peer);
        } else {
            q.ready.push_back(peer);
        }
        q.take()
    }
}

impl<T> Queue<T> {
    fn take(&mut self) -> Option<(NodeId, T)> {
        if self.running >= WIDTH {
            return None;
        }
        let peer = self.ready.pop_front()?;
        let job = self.pending.get_mut(&peer)?.pop_front()?;
        self.running += 1;
        Some((peer, job))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slow_members_cannot_multiply_runners_or_starve_waiters() {
        let queue = Fanout::default();
        let id = |i| NodeId::from_bytes([i as u8; 32]);
        let offer = |i, kind, seq| queue.offer(id(i), (kind, seq), |a, b| a.0 == b.0);
        for i in 0..WIDTH {
            assert_eq!(offer(i, 0, 0), Some((id(i), (0, 0))));
        }
        for seq in 1..=50 {
            assert!(offer(0, 0, seq).is_none());
            assert!(offer(WIDTH, 0, seq).is_none());
        }
        assert!(offer(0, 1, 7).is_none());
        assert_eq!(queue.finish(id(0)), Some((id(WIDTH), (0, 50))));
        assert_eq!(queue.finish(id(1)), Some((id(0), (0, 50))));
        assert_eq!(queue.finish(id(0)), Some((id(0), (1, 7))));
        assert!(queue.finish(id(0)).is_none());
        for i in 2..=WIDTH {
            assert!(queue.finish(id(i)).is_none());
        }
        let state = queue.inner.lock().unwrap();
        assert_eq!(state.running, 0);
        assert!(state.pending.is_empty());
    }
}
