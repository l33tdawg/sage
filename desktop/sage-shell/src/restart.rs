use std::process::{Child, ExitStatus};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use crate::control::DaemonState;

#[derive(Default)]
pub struct Supervisor {
    observed: bool,
    owner: Option<(String, mpsc::Receiver<ExitStatus>)>,
    ready_since: Option<Instant>,
    retries: u32,
    retry_at: Option<Instant>,
}

#[derive(Debug, PartialEq)]
pub enum Action {
    Launch,
    Waiting,
    Offline,
    Exhausted,
}

// Treat administrative stops, ordinary exit codes and ambiguous failures
// conservatively. Go exits with code 2 on an unhandled panic.
fn crashed(status: ExitStatus) -> bool {
    #[cfg(target_os = "macos")]
    {
        use std::os::unix::process::ExitStatusExt;
        status.code() == Some(2)
            || matches!(
                status.signal(),
                Some(
                    libc::SIGKILL
                        | libc::SIGABRT
                        | libc::SIGILL
                        | libc::SIGSEGV
                        | libc::SIGBUS
                        | libc::SIGFPE
                )
            )
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = status;
        false
    }
}

impl Supervisor {
    pub fn incompatible(&mut self) {
        self.observed = true;
        self.owner = None;
        self.ready_since = None;
        self.retry_at = None;
    }

    // Called only after this child has proved its identity and become renderable.
    pub fn track(&mut self, generation: String, mut child: Child) {
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            if let Ok(status) = child.wait() {
                let _ = tx.send(status);
            }
        });
        self.owner = Some((generation, rx));
    }

    // A live endpoint always cancels a queued launch. Never take over a
    // previously observed external service just because it goes quiet.
    pub fn contact(&mut self, generation: &str, state: DaemonState, now: Instant) {
        self.observed = true;
        self.retry_at = None;
        if self.owner.as_ref().is_some_and(|(id, _)| id != generation)
            || matches!(state, DaemonState::Draining | DaemonState::Failed)
        {
            self.owner = None;
        }
        if self.owner.is_some() && state == DaemonState::Ready {
            if now.duration_since(*self.ready_since.get_or_insert(now)) >= Duration::from_secs(60) {
                self.retries = 0;
            }
        } else {
            self.ready_since = None;
        }
    }

    pub fn unavailable(&mut self, now: Instant) -> Action {
        self.ready_since = None;
        if !self.observed {
            self.observed = true;
            return Action::Launch;
        }
        if let Some((_, rx)) = &self.owner {
            let Ok(exit) = rx.try_recv() else {
                return Action::Offline;
            };
            self.owner = None;
            if crashed(exit) {
                self.retries += 1;
                if self.retries <= 3 {
                    self.retry_at = Some(now + Duration::from_secs(1 << self.retries));
                }
            }
        }
        match self.retry_at {
            Some(deadline) if now < deadline => Action::Waiting,
            Some(_) => {
                self.retry_at = None;
                Action::Launch
            }
            None if self.retries > 3 => Action::Exhausted,
            None => Action::Offline,
        }
    }
}

#[cfg(all(test, target_os = "macos"))]
mod tests {
    use super::*;
    use std::os::unix::process::ExitStatusExt;

    fn owned(now: Instant, raw: i32) -> Supervisor {
        let (tx, rx) = mpsc::channel();
        tx.send(ExitStatus::from_raw(raw)).unwrap();
        let mut s = Supervisor {
            owner: Some(("mine".into(), rx)),
            ..Default::default()
        };
        s.contact("mine", DaemonState::Ready, now);
        s
    }

    #[test]
    fn leave_stops_and_other_owners_alone() {
        let now = Instant::now();
        for raw in [0, libc::SIGINT, libc::SIGTERM, 1 << 8, 73 << 8] {
            assert_eq!(owned(now, raw).unavailable(now), Action::Offline);
        }
        let mut s = owned(now, libc::SIGKILL);
        s.contact("mine", DaemonState::Draining, now);
        assert_eq!(s.unavailable(now), Action::Offline);
        let mut s = owned(now, libc::SIGKILL);
        assert_eq!(s.unavailable(now), Action::Waiting);
        s.contact("external", DaemonState::Starting, now);
        assert_eq!(s.unavailable(now + Duration::from_secs(5)), Action::Offline);
        let mut s = Supervisor::default();
        s.contact("external", DaemonState::Ready, now);
        assert_eq!(s.unavailable(now), Action::Offline);
    }

    #[test]
    fn a_lost_status_check_cannot_start_a_second_child() {
        let now = Instant::now();
        let (tx, rx) = mpsc::channel();
        let mut s = Supervisor::default();
        assert_eq!(s.unavailable(now), Action::Launch);
        assert_eq!(s.unavailable(now), Action::Offline);
        s.owner = Some(("mine".into(), rx));
        s.contact("mine", DaemonState::Ready, now);
        assert_eq!(s.unavailable(now), Action::Offline);
        tx.send(ExitStatus::from_raw(libc::SIGKILL)).unwrap();
        assert_eq!(s.unavailable(now), Action::Waiting);
        s.incompatible();
        assert_eq!(
            s.unavailable(now + Duration::from_secs(10)),
            Action::Offline
        );
    }

    #[test]
    fn only_continuous_ready_time_restores_the_retry_budget() {
        let now = Instant::now();
        for seconds in [59, 60] {
            let mut s = owned(now, 2 << 8);
            s.retries = 3;
            let later = now + Duration::from_secs(seconds);
            s.contact("mine", DaemonState::Ready, later);
            if seconds == 59 {
                assert_eq!(s.unavailable(later), Action::Exhausted);
            } else {
                assert_eq!(s.unavailable(later), Action::Waiting);
                assert_eq!(
                    s.unavailable(later + Duration::from_secs(2)),
                    Action::Launch
                );
                assert_eq!(
                    s.unavailable(later + Duration::from_secs(3)),
                    Action::Offline
                );
            }
        }
    }
}
