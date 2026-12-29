use std::process::{Child, ExitStatus};
use std::time::{Duration, Instant};

use crate::control::DaemonState;

struct Owner {
    pid: u32,
    generation: String,
    suspended: bool,
    backup_pending: bool,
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
    incompatible_external: bool,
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
        if !self.observed && self.owner.is_none() {
            self.incompatible_external = true;
        }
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
        self.observed = true;
        self.incompatible_external = false;
        self.owner = Some(Owner {
            pid,
            generation,
            suspended: false,
            backup_pending: false,
            child: Some(child),
            status: None,
        });
    }

    #[cfg(target_os = "macos")]
    pub fn backup_source_matches(
        &self,
        generation: &str,
        state: DaemonState,
        peer: Option<u32>,
    ) -> bool {
        state.can_render()
            && self.owner.as_ref().is_some_and(|owner| {
                owner.child.is_some()
                    && !owner.suspended
                    && !owner.backup_pending
                    && owner.generation == generation
                    && peer == Some(owner.pid)
            })
    }

    // Only a clean exit permits an archive. The retained child cannot have
    // its PID reused before poll observes its exit. Never escalate to SIGKILL:
    // a slow drain or an in-place update can still be using the same PID.
    #[cfg(target_os = "macos")]
    pub fn stop_owned_for_backup(&mut self, timeout: Duration) -> Result<bool, String> {
        let owner = self.owner.as_mut().ok_or_else(|| {
            "SAGE is not running as a child of this app; a full backup cannot stop it safely"
                .to_owned()
        })?;
        if owner.suspended || owner.backup_pending {
            return Err("SAGE is already stopping or restarting. Wait for the dashboard to reconnect before trying again.".into());
        }
        match owner.poll() {
            Ok(Some(status)) => return Ok(self.finish_backup_stop(status)),
            Ok(None) => {}
            Err(error) => {
                self.detach_owner();
                return Err(format!("inspect SAGE before full backup: {error}"));
            }
        }
        // SAFETY: the PID belongs to the live, unreaped child checked above.
        if unsafe { libc::kill(owner.pid as i32, libc::SIGTERM) } != 0 {
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() != Some(libc::ESRCH) {
                return Err(format!("stop SAGE before full backup: {error}"));
            }
        }
        owner.backup_pending = true;
        let deadline = Instant::now() + timeout;
        loop {
            match owner.poll() {
                Ok(Some(status)) => return Ok(self.finish_backup_stop(status)),
                Ok(None) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(50));
                }
                Ok(None) => return Err("SAGE is still stopping. No backup was saved. Wait for the dashboard to reconnect before trying again.".into()),
                Err(error) => return Err(format!("inspect SAGE while stopping for full backup: {error}")),
            }
        }
    }

    #[cfg(target_os = "macos")]
    fn finish_backup_stop(&mut self, status: ExitStatus) -> bool {
        self.owner = None;
        self.ready_since = None;
        self.retry_at = None;
        self.retries = 0;
        status.success()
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
        self.incompatible_external = false;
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
                // A restart won the race. Never carry a late backup relaunch
                // over to the replacement, even if it retained the PID.
                owner.backup_pending = false;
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
        if !self.observed || self.incompatible_external {
            self.observed = true;
            self.incompatible_external = false;
            return Action::Launch;
        }
        if self.owner.is_some() {
            let polled = self.owner.as_mut().expect("owner was checked above").poll();
            let exit = match polled {
                Ok(Some(exit)) => exit,
                Ok(None) => return Action::Offline,
                Err(_) => {
                    self.detach_owner();
                    return Action::Offline;
                }
            };
            let owner = self
                .owner
                .take()
                .expect("the polled child is still tracked");
            if owner.backup_pending {
                // The backup deadline expired, but the original daemon has
                // now exited. Resume service once, without saving an archive.
                self.retries = 0;
                self.retry_at = None;
                return Action::Launch;
            }
            if !owner.suspended && crashed(&exit) {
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
                backup_pending: false,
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
            backup_pending: false,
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
    fn incompatible_external_daemon_exiting_launches_bundled_daemon_once() {
        let now = Instant::now();
        let mut s = Supervisor::default();
        // Repeatedly observing an older v11 daemon on startup stays incompatible,
        // and as soon as the user quits that older app the shell launches v12 once.
        s.incompatible();
        s.incompatible();
        assert_eq!(s.unavailable(now), Action::Launch);
        // Subsequent unavailable polls while the newly launched daemon starts
        // must not trigger a second launch.
        assert_eq!(s.unavailable(now), Action::Offline);
        // If a second incompatible status appears after we already attempted launch,
        // do not auto-launch again.
        s.incompatible();
        assert_eq!(s.unavailable(now), Action::Offline);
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
                    backup_pending: false,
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
                backup_pending: false,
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
