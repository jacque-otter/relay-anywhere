//! Who may inject input. Exactly one connection holds the lease at
//! a time: a /control client (an agent) or a /stream?take=1 viewer
//! (a human).
//!
//! The rules match the upstream engine, so SDK clients and the
//! viewer see the same behaviour on both:
//!
//! - /control only acquires an idle lease; otherwise it is `busy`.
//! - take=1 evicts the current holder, which is told at once and
//!   closes with `CLOSE_TAKEN`.
//! - A guest pass can evict another guest, never a holder that
//!   came in with the session token.

use std::sync::Mutex;
use tokio::sync::oneshot;

/// Close code for a connection whose input a viewer took.
pub const CLOSE_TAKEN: u16 = 4001;
/// Close code for a connection refused because input is held.
pub const CLOSE_BUSY: u16 = 4003;

struct Holder {
    connection: u64,
    guest: bool,
    evict: oneshot::Sender<()>,
}

/// Resolves when a later take evicts this connection.
pub type Evicted = oneshot::Receiver<()>;

#[derive(Default)]
pub struct InputLease {
    holder: Mutex<Option<Holder>>,
}

impl InputLease {
    /// Take an idle lease. `None` means input is already held.
    pub fn acquire(&self, connection: u64, guest: bool) -> Option<Evicted> {
        let mut holder = self.holder.lock().unwrap();
        if holder.is_some() {
            return None;
        }
        Some(install(&mut holder, connection, guest))
    }

    /// Take the lease from whoever holds it. `None` means a guest
    /// tried to evict a session-token holder.
    pub fn take(&self, connection: u64, guest: bool) -> Option<Evicted> {
        self.take_with(connection, guest, || {})
    }

    /// Take the lease and enqueue takeover cleanup before any later
    /// input dispatch can proceed.
    pub fn take_with(
        &self,
        connection: u64,
        guest: bool,
        on_take: impl FnOnce(),
    ) -> Option<Evicted> {
        let mut holder = self.holder.lock().unwrap();
        if guest && holder.as_ref().is_some_and(|h| !h.guest) {
            return None;
        }
        if let Some(previous) = holder.take() {
            let _ = previous.evict.send(());
        }
        let evicted = install(&mut holder, connection, guest);
        on_take();
        Some(evicted)
    }

    /// Give the lease back. True only if this connection still held
    /// it: an evicted one must not touch the new holder's keys.
    pub fn release(&self, connection: u64) -> bool {
        self.release_with(connection, || {})
    }

    /// Release the lease and enqueue cleanup before another holder can
    /// dispatch input.
    pub fn release_with(&self, connection: u64, on_release: impl FnOnce()) -> bool {
        let mut holder = self.holder.lock().unwrap();
        let held = holder.as_ref().is_some_and(|h| h.connection == connection);
        if held {
            *holder = None;
            on_release();
        }
        held
    }

    pub fn holds(&self, connection: u64) -> bool {
        self.holder
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|h| h.connection == connection)
    }

    /// Run a synchronous enqueue operation only while this connection
    /// holds the lease. The callback must not block or await.
    pub fn dispatch_if_held<T>(&self, connection: u64, dispatch: impl FnOnce() -> T) -> Option<T> {
        let holder = self.holder.lock().unwrap();
        if holder.as_ref().is_some_and(|h| h.connection == connection) {
            Some(dispatch())
        } else {
            None
        }
    }

    /// Run a synchronous enqueue operation only while input is idle.
    /// The callback must not block or await.
    pub fn dispatch_if_idle<T>(&self, dispatch: impl FnOnce() -> T) -> Option<T> {
        let holder = self.holder.lock().unwrap();
        if holder.is_none() {
            Some(dispatch())
        } else {
            None
        }
    }
}

fn install(slot: &mut Option<Holder>, connection: u64, guest: bool) -> Evicted {
    let (evict, evicted) = oneshot::channel();
    *slot = Some(Holder {
        connection,
        guest,
        evict,
    });
    evicted
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_is_busy_while_input_is_held() {
        let lease = InputLease::default();
        let _human = lease.take(1, false).unwrap();
        assert!(lease.acquire(2, false).is_none());
        assert!(lease.release(1));
        assert!(lease.acquire(2, false).is_some());
    }

    #[test]
    fn take_evicts_the_holder_and_tells_it() {
        let lease = InputLease::default();
        let mut agent = lease.acquire(1, false).unwrap();
        assert!(agent.try_recv().is_err());
        let _human = lease.take(2, false).unwrap();
        assert!(agent.try_recv().is_ok());
        assert!(!lease.holds(1));
        assert!(lease.holds(2));
    }

    #[test]
    fn an_evicted_connection_cannot_release_the_new_holder() {
        let lease = InputLease::default();
        let _agent = lease.acquire(1, false).unwrap();
        let _human = lease.take(2, false).unwrap();
        assert!(!lease.release(1));
        assert!(lease.holds(2));
    }

    #[test]
    fn a_guest_evicts_guests_but_not_the_session_owner() {
        let lease = InputLease::default();
        let _owner = lease.acquire(1, false).unwrap();
        assert!(lease.take(2, true).is_none());
        assert!(lease.holds(1));
        assert!(lease.release(1));
        let _guest = lease.take(2, true).unwrap();
        assert!(lease.take(3, true).is_some());
        assert!(lease.holds(3));
    }

    #[test]
    fn input_dispatch_and_takeover_cleanup_are_serialized() {
        let lease = InputLease::default();
        let _agent = lease.acquire(1, false).unwrap();
        let mut queued = Vec::new();

        assert!(lease
            .dispatch_if_held(1, || queued.push("agent input"))
            .is_some());
        let _human = lease
            .take_with(2, false, || queued.push("release all"))
            .unwrap();
        assert!(lease
            .dispatch_if_held(1, || queued.push("stale agent input"))
            .is_none());
        assert!(lease
            .dispatch_if_held(2, || queued.push("human input"))
            .is_some());

        assert_eq!(queued, ["agent input", "release all", "human input"]);
    }

    #[test]
    fn one_shot_dispatch_cannot_cross_a_takeover() {
        let lease = InputLease::default();
        let mut queued = Vec::new();

        assert!(lease
            .dispatch_if_idle(|| queued.push("one-shot input"))
            .is_some());
        let _human = lease
            .take_with(2, false, || queued.push("release all"))
            .unwrap();
        assert!(lease
            .dispatch_if_idle(|| queued.push("stale one-shot input"))
            .is_none());

        assert_eq!(queued, ["one-shot input", "release all"]);
    }
}
