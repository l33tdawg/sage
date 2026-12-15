use std::process::{Child, ExitStatus};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use crate::control::DaemonState;

struct Owner {
    pid: u32,
    generation: String,
    suspended: bool,
    exit: mpsc::Receiver<ExitStatus>,
}

#[derive(Default)]
pub struct Supervisor {
    observed: bool,
    owner: Option<Owner>,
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
        let pid = child.id();
        std::thread::spawn(move || {
            if let Ok(status) = child.wait() {
                let _ = tx.send(status);
            }
        });
        self.owner = Some(Owner {
            pid,
            generation,
            suspended: false,
            exit: rx,
        });
    }

    // Stop only a daemon this shell launched (or adopted from its own previous
    // generation). Returns true for a clean stop and false if a forced kill was
    // required. An externally owned node is never signaled.
    #[cfg(target_os = "macos")]
    pub fn stop_owned_for_backup(&mut self, timeout: Duration) -> Result<bool, String> {
        let Some(pid) = self.owner.as_ref().map(|owner| owner.pid as i32) else {
            return Err(
                "SAGE is not running as a child of this app; a full backup cannot stop it safely"
                    .into(),
            );
        };
        let signal = unsafe { libc::kill(pid, libc::SIGTERM) };
        if signal != 0 {
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() != Some(libc::ESRCH) {
                return Err(format!("stop SAGE before full backup: {error}"));
            }
        }
        let owner = self.owner.take().expect("owner was checked above");
        let deadline = Instant::now() + timeout;
        loop {
            match owner.exit.try_recv() {
                Ok(_) => {
                    self.ready_since = None;
                    self.retry_at = None;
                    self.retries = 0;
                    return Ok(true);
                }
                Err(mpsc::TryRecvError::Disconnected) => {
                    self.ready_since = None;
                    self.retry_at = None;
                    self.retries = 0;
                    return Ok(false);
                }
                Err(mpsc::TryRecvError::Empty) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(50));
                }
                Err(mpsc::TryRecvError::Empty) => break,
            }
        }
        let _ = unsafe { libc::kill(pid, libc::SIGKILL) };
        let kill_deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < kill_deadline {
            match owner.exit.try_recv() {
                Ok(_) | Err(mpsc::TryRecvError::Disconnected) => {
                    self.ready_since = None;
                    self.retry_at = None;
                    self.retries = 0;
                    return Ok(false);
                }
                Err(mpsc::TryRecvError::Empty) => {
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
        }
        self.owner = Some(owner);
        Err("SAGE could not be stopped for a full backup".into())
    }

    #[cfg(not(target_os = "macos"))]
    pub fn stop_owned_for_backup(&mut self, _timeout: Duration) -> Result<bool, String> {
        let _ = self;
        Err("native full backup coordination is only available on macOS".into())
    }

    // A live endpoint always cancels a queued launch. Never take over a
    // previously observed external service just because it goes quiet.
    pub fn contact(
        &mut self,
        generation: &str,
        state: DaemonState,
        peer: Option<u32>,
        now: Instant,
    ) {
        self.observed = true;
        self.retry_at = None;
        if let Some(owner) = &mut self.owner {
            // An in-place restart can skip the draining observation. Never
            // extend supervision to a new generation based on its name alone.
            if state == DaemonState::Failed || peer.is_some_and(|pid| pid != owner.pid) {
                self.owner = None;
            } else if owner.generation != generation {
                self.ready_since = None;
                if peer != Some(owner.pid)
                    || !matches!(owner.exit.try_recv(), Err(mpsc::TryRecvError::Empty))
                {
                    self.owner = None;
                } else if state.can_render() {
                    owner.generation = generation.to_owned();
                    owner.suspended = false;
                } else {
                    owner.suspended = true;
                }
            } else if state == DaemonState::Draining {
                owner.suspended = true;
            }
        }
        if self.owner.as_ref().is_some_and(|owner| !owner.suspended) && state == DaemonState::Ready
        {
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
        if let Some(owner) = &self.owner {
            let suspended = owner.suspended;
            let Ok(exit) = owner.exit.try_recv() else {
                return Action::Offline;
            };
            self.owner = None;
            if !suspended && crashed(exit) {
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
            owner: Some(Owner {
                pid: 42,
                generation: "mine".into(),
                suspended: false,
                exit: rx,
            }),
            ..Default::default()
        };
        s.contact("mine", DaemonState::Ready, Some(42), now);
        s
    }

    #[test]
    fn leave_stops_and_other_owners_alone() {
        let now = Instant::now();
        for raw in [0, libc::SIGINT, libc::SIGTERM, 1 << 8, 73 << 8] {
            assert_eq!(owned(now, raw).unavailable(now), Action::Offline);
        }
        let mut s = owned(now, libc::SIGKILL);
        s.contact("mine", DaemonState::Draining, Some(42), now);
        assert_eq!(s.unavailable(now), Action::Offline);
        let mut s = owned(now, libc::SIGKILL);
        assert_eq!(s.unavailable(now), Action::Waiting);
        s.contact("external", DaemonState::Starting, Some(42), now);
        assert_eq!(s.unavailable(now + Duration::from_secs(5)), Action::Offline);
        let mut s = Supervisor::default();
        s.contact("external", DaemonState::Ready, Some(42), now);
        assert_eq!(s.unavailable(now), Action::Offline);
    }

    #[test]
    fn a_lost_status_check_cannot_start_a_second_child() {
        let now = Instant::now();
        let (tx, rx) = mpsc::channel();
        let mut s = Supervisor::default();
        assert_eq!(s.unavailable(now), Action::Launch);
        assert_eq!(s.unavailable(now), Action::Offline);
        s.owner = Some(Owner {
            pid: 42,
            generation: "mine".into(),
            suspended: false,
            exit: rx,
        });
        s.contact("mine", DaemonState::Ready, Some(42), now);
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
    fn only_the_same_live_child_can_resume_after_a_coordinated_restart() {
        let now = Instant::now();
        for (peer, state, expected) in [
            (Some(42), DaemonState::Ready, Action::Waiting),
            (Some(42), DaemonState::Starting, Action::Offline),
            (Some(43), DaemonState::Ready, Action::Offline),
            (None, DaemonState::Ready, Action::Offline),
        ] {
            let (tx, exit) = mpsc::channel();
            let mut s = Supervisor {
                owner: Some(Owner {
                    pid: 42,
                    generation: "before".into(),
                    suspended: false,
                    exit,
                }),
                ..Default::default()
            };
            s.contact("before", DaemonState::Draining, Some(42), now);
            assert_eq!(s.unavailable(now), Action::Offline);
            s.contact("after", state, peer, now);
            let _ = tx.send(ExitStatus::from_raw(libc::SIGKILL));
            assert_eq!(s.unavailable(now), expected);
        }
        // An already reaped child cannot be revived by a reused PID.
        let mut dead = owned(now, libc::SIGKILL);
        dead.contact("after", DaemonState::Ready, Some(42), now);
        assert_eq!(dead.unavailable(now), Action::Offline);
    }

    #[test]
    fn only_continuous_ready_time_restores_the_retry_budget() {
        let now = Instant::now();
        for seconds in [59, 60] {
            let mut s = owned(now, 2 << 8);
            s.retries = 3;
            let later = now + Duration::from_secs(seconds);
            s.contact("mine", DaemonState::Ready, Some(42), later);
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

    #[test]
    fn full_backup_stop_refuses_an_externally_owned_daemon() {
        let mut supervisor = Supervisor::default();
        let error = supervisor
            .stop_owned_for_backup(Duration::from_secs(1))
            .expect_err("external service must not be stopped");
        assert!(error.contains("not running as a child"));
    }

    #[test]
    fn full_backup_stop_terminates_an_owned_daemon_and_waits() {
        let child = std::process::Command::new("/bin/sleep")
            .arg("30")
            .spawn()
            .expect("spawn sleep fixture");
        let mut supervisor = Supervisor::default();
        supervisor.track("fixture".into(), child);
        assert!(
            supervisor
                .stop_owned_for_backup(Duration::from_secs(5))
                .expect("stop owned daemon")
        );
        assert!(supervisor.owner.is_none());
    }
}
