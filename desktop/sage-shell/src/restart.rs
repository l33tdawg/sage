use std::process::{Child, ExitStatus};
use std::time::{Duration, Instant};

use crate::control::DaemonState;

struct Owner {
    pid: u32,
    generation: String,
    suspended: bool,
    child: Option<Child>,
    status: Option<ExitStatus>,
}

impl Owner {
    // Keep an exited child unreaped until this poll observes it. Reaping it in
    // a detached waiter would free its PID for reuse before the supervisor
    // could distinguish an exit from a live process and would make any later
    // signal unsafe.
    fn poll(&mut self) -> std::io::Result<Option<ExitStatus>> {
        if let Some(status) = &self.status {
            return Ok(Some(*status));
        }
        let Some(child) = self.child.as_mut() else {
            return Ok(None);
        };
        match child.try_wait()? {
            Some(status) => {
                self.child = None;
                self.status = Some(status);
                Ok(Some(status))
            }
            None => Ok(None),
        }
    }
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
fn crashed(status: &ExitStatus) -> bool {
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
        self.detach_owner();
        self.ready_since = None;
        self.retry_at = None;
    }

    fn detach_owner(&mut self) {
        let Some(mut owner) = self.owner.take() else {
            return;
        };
        // Once ownership is relinquished we must never signal this process
        // again, but we still reap it if it has not exited so it cannot remain
        // a zombie for the lifetime of the shell.
        if let Some(mut child) = owner.child.take() {
            std::thread::spawn(move || {
                let _ = child.wait();
            });
        }
    }

    // Called only after this child has proved its identity and become renderable.
    pub fn track(&mut self, generation: String, child: Child) {
        let pid = child.id();
        self.owner = Some(Owner {
            pid,
            generation,
            suspended: false,
            child: Some(child),
            status: None,
        });
    }

    // Stop only a daemon this shell launched (or adopted from its own previous
    // generation). The Go daemon handles SIGTERM, drains the node and exits 0
    // on success. A signal or nonzero exit is not a clean stop, even if we
    // observed the exit before the menu request. Never signal another owner.
    #[cfg(target_os = "macos")]
    pub fn stop_owned_for_backup(&mut self, timeout: Duration) -> Result<bool, String> {
        if self.owner.is_none() {
            return Err(
                "SAGE is not running as a child of this app; a full backup cannot stop it safely"
                    .into(),
            );
        }
        // The child remains unreaped until poll() observes it, so its PID cannot
        // be reused between this check and either stop signal.
        match self.owner.as_mut().expect("owner was checked above").poll() {
            Ok(Some(status)) => {
                self.owner = None;
                self.ready_since = None;
                self.retry_at = None;
                self.retries = 0;
                return Ok(status.success());
            }
            Ok(None) => {}
            Err(error) => {
                self.detach_owner();
                return Err(format!("inspect SAGE before full backup: {error}"));
            }
        }
        let pid = self.owner.as_ref().expect("owner was checked above").pid as i32;
        let signal = unsafe { libc::kill(pid, libc::SIGTERM) };
        if signal != 0 {
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() != Some(libc::ESRCH) {
                return Err(format!("stop SAGE before full backup: {error}"));
            }
            match self.owner.as_mut().expect("owner was checked above").poll() {
                Ok(Some(status)) => {
                    self.owner = None;
                    self.ready_since = None;
                    self.retry_at = None;
                    self.retries = 0;
                    return Ok(status.success());
                }
                Ok(None) | Err(_) => {
                    self.detach_owner();
                    return Ok(false);
                }
            }
        }
        let mut owner = self.owner.take().expect("owner was checked above");
        let deadline = Instant::now() + timeout;
        loop {
            match owner.poll() {
                Ok(Some(status)) => {
                    self.ready_since = None;
                    self.retry_at = None;
                    self.retries = 0;
                    return Ok(status.success());
                }
                Ok(None) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(50));
                }
                Ok(None) => break,
                Err(error) => {
                    self.owner = Some(owner);
                    return Err(format!(
                        "inspect SAGE while stopping for full backup: {error}"
                    ));
                }
            }
        }
        if let Some(child) = owner.child.as_mut() {
            let _ = child.kill();
        }
        let kill_deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < kill_deadline {
            match owner.poll() {
                Ok(Some(_)) => {
                    self.ready_since = None;
                    self.retry_at = None;
                    self.retries = 0;
                    return Ok(false);
                }
                Ok(None) => std::thread::sleep(Duration::from_millis(50)),
                Err(error) => {
                    self.owner = Some(owner);
                    return Err(format!(
                        "inspect SAGE after stopping for full backup: {error}"
                    ));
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
        let mut detach = false;
        if let Some(owner) = &mut self.owner {
            let exited = match owner.poll() {
                Ok(status) => status.is_some(),
                Err(_) => true,
            };
            // An in-place restart can skip the draining observation. Never
            // extend supervision to a new generation based on its name alone.
            if state == DaemonState::Failed || peer.is_some_and(|pid| pid != owner.pid) {
                detach = true;
            } else if owner.generation != generation {
                self.ready_since = None;
                if peer != Some(owner.pid) || exited {
                    detach = true;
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
        if detach {
            self.detach_owner();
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
        if self.owner.is_some() {
            let suspended = self
                .owner
                .as_ref()
                .expect("owner was checked above")
                .suspended;
            let polled = self.owner.as_mut().expect("owner was checked above").poll();
            let exit = match polled {
                Ok(Some(exit)) => exit,
                Ok(None) => return Action::Offline,
                Err(_) => {
                    self.detach_owner();
                    return Action::Offline;
                }
            };
            self.owner = None;
            if !suspended && crashed(&exit) {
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
        let mut s = Supervisor {
            owner: Some(Owner {
                pid: 42,
                generation: "mine".into(),
                suspended: false,
                child: None,
                status: Some(ExitStatus::from_raw(raw)),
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
        let mut s = Supervisor::default();
        assert_eq!(s.unavailable(now), Action::Launch);
        assert_eq!(s.unavailable(now), Action::Offline);
        s.owner = Some(Owner {
            pid: 42,
            generation: "mine".into(),
            suspended: false,
            child: None,
            status: None,
        });
        s.contact("mine", DaemonState::Ready, Some(42), now);
        assert_eq!(s.unavailable(now), Action::Offline);
        s.owner.as_mut().unwrap().status = Some(ExitStatus::from_raw(libc::SIGKILL));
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
            let mut s = Supervisor {
                owner: Some(Owner {
                    pid: 42,
                    generation: "before".into(),
                    suspended: false,
                    child: None,
                    status: None,
                }),
                ..Default::default()
            };
            s.contact("before", DaemonState::Draining, Some(42), now);
            assert_eq!(s.unavailable(now), Action::Offline);
            s.contact("after", state, peer, now);
            if let Some(owner) = s.owner.as_mut() {
                owner.status = Some(ExitStatus::from_raw(libc::SIGKILL));
            }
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
    fn full_backup_rejects_an_unhandled_termination_signal() {
        let _fixture_guard = crate::lock_test_exec_fixture();
        let child = std::process::Command::new("/bin/sleep")
            .arg("30")
            .spawn()
            .expect("spawn sleep fixture");
        let mut supervisor = Supervisor::default();
        supervisor.track("fixture".into(), child);
        assert!(
            !supervisor
                .stop_owned_for_backup(Duration::from_secs(5))
                .expect("stop owned daemon")
        );
        assert!(supervisor.owner.is_none());
    }

    #[test]
    fn full_backup_never_signals_a_reused_pid_after_observed_exit() {
        let _fixture_guard = crate::lock_test_exec_fixture();
        let mut unrelated = std::process::Command::new("/bin/sleep")
            .arg("30")
            .spawn()
            .expect("spawn unrelated process");
        let mut supervisor = Supervisor {
            owner: Some(Owner {
                pid: unrelated.id(),
                generation: "already-exited".into(),
                suspended: false,
                child: None,
                status: Some(ExitStatus::from_raw(libc::SIGKILL)),
            }),
            ..Default::default()
        };

        assert!(
            !supervisor
                .stop_owned_for_backup(Duration::from_secs(1))
                .expect("previous crash must prevent backup")
        );
        assert!(
            unrelated
                .try_wait()
                .expect("query unrelated process")
                .is_none(),
            "full backup must not signal a process that reused a reaped child PID"
        );

        let _ = unrelated.kill();
        let _ = unrelated.wait();
    }
}
