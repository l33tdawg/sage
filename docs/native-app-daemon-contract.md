# Native app-daemon trust and compatibility contract

**Contract:** SAGE Shell Control Protocol 1 (SSCP/1)
**Scope:** native shell lifecycle only; never application administration

## Boundaries

`sage-gui` is authoritative for process ownership, consensus, storage,
authorization, sessions, updates, and recovery. The native shell is untrusted
presentation code. It may discover status and the exact CEREBRUM origin; it
never receives validator/admin keys, a vault passphrase, arbitrary filesystem
access, arbitrary process execution, or a privileged JavaScript bridge.

Browser CEREBRUM, CLI, MCP, and REST continue to work without the shell.

## Endpoint identity

- macOS/Linux: `${SAGE_HOME}/run/shell-control.sock` in a `0700` directory;
  socket mode `0600`; reject symlinks and non-sockets; verify peer credentials
  where the OS exposes them.
- Windows: `\\.\pipe\sage-shell-control-<profile-hash>`, where the hash binds
  both the current user SID and normalized absolute `SAGE_HOME`; the pipe DACL
  grants that SID only. Separate profiles cannot collide or attach across data
  roots. Local administrators are not treated as renderer peers.
- The daemon creates the endpoint only after acquiring the existing SAGE
  instance lock and removes only the endpoint generation it owns.
- The shell never accepts PID files, HTTP health, port ownership, or the
  endpoint pathname alone as proof of daemon identity.

When the shell starts a bundled daemon, a 256-bit startup challenge is sent on
an inherited anonymous pipe/handle. It is never placed in argv, environment,
URL, log output, or a persistent file. The daemon returns only its lowercase
SHA-256 proof in SSCP; the shell requires that proof before treating its spawned
process as ready. Attaching to an existing daemon relies on endpoint
ownership/ACL plus SSCP negotiation and a fresh instance generation.

## Framing and limits

Messages are UTF-8 JSON preceded by an unsigned big-endian 32-bit length.
Frames are at most 16 KiB. Unknown fields are rejected, reads/writes have a
two-second deadline, and one connection handles one request. Malformed,
oversized, partial, or repeated frames close without a response.

SSCP/1 supports one unprivileged request:

```json
{"control_protocol":1,"shell_protocol":1,"operation":"status"}
```

The response is:

```json
{
  "control_protocol": 1,
  "daemon_version": "11.11.0",
  "api_schema": 1,
  "min_shell_protocol": 1,
  "max_shell_protocol": 1,
  "instance_generation": "base64url-256-bit-random",
  "state": "starting|locked|ready|degraded|draining|failed",
  "ui_origin": "http://127.0.0.1:8080",
  "startup_proof": "optional-lowercase-sha256-of-shell-startup-challenge"
}
```

`ui_origin` is present only for `ready` or `degraded`, is loopback HTTP, has no
userinfo/query/fragment, and is canonicalized before comparison. `startup_proof`
is omitted for ordinary daemon starts and is never a credential. A later protocol
may add bounded restart/stop and one-time launch tickets, but SSCP/1 intentionally
cannot mutate daemon state.

## Compatibility

Shell protocol, SSCP, HTTP API schema, binary version, and consensus app version
are independent values.

1. The shell sends its protocol and requires it to fall within the daemon's
   inclusive range before loading CEREBRUM.
2. A matching release gets normal operation.
3. The immediately prior release may get only the bundled recovery screen and
   browser fallback. It never gets guessed API compatibility.
4. Unknown/future protocol, invalid ranges, or malformed semantic versions fail
   closed with an update/recovery action.
5. After daemon restart the shell discards all prior state, reconnects, and
   requires a different valid `instance_generation` before restoring its route.

Release evidence covers new shell/old daemon and old shell/new daemon. A full
bundle rollback must restore a compatible pair without altering `~/.sage`.

## Navigation and authorization

After a successful handshake the shell pins one `(scheme, host, port)` tuple.
Only that exact origin plus its paths/fragments may render. Explicit `https:`
links open in the system browser after validation. Everything else is denied,
including other loopback ports. Redirects are checked by the same rule.

The WebView keeps the daemon's CSP, Host/DNS-rebinding checks, same-origin
policy, cookies, and ordinary session/login flow. A control handshake grants no
RBAC role, agent identity, federation identity, or signing authority.

## Lifecycle and recovery

Repeated launch focuses the one window and queues a validated `sage://` route,
including `sage://explore` for the v12 Explorer and the existing legacy
destinations. The dashboard accepts bounded page roots such as `sage://tasks`
and `sage://search`; `sage://search/<agent>` maps to the dashboard's
`#/search?agent=<agent>` filter rather than an unsupported nested page path.
Unknown routes, credentials, queries, fragments, and out-of-bounds values are
rejected. Startup consumes a cold open URL before registering the live
listener; repeated agent-search links replace the active filter without leaving
Search, and a validated filtered Search route survives daemon reattachment.
If its initial control check finds no service, the shell may start one fixed
daemon executable bundled in its resource directory with `serve` and
`SAGE_NO_BROWSER=1`; it never resolves a command from `PATH`. The daemon's
instance lock remains authoritative. If an already-starting daemon wins that
race, the losing child exits and the shell attaches through SSCP instead. A
startup timeout does not start a second daemon. If the shell first sees an
existing service, it remains a client even when that service disappears.

On macOS, the open shell watches only a bundled child that proved its
identity and reached a renderable state. It retries after an unexpected
exit (Go panic exit 2 or a fatal signal including SIGKILL) **and** an
unavailable endpoint. A missed status check alone never triggers a restart.
Normal exit, SIGINT, SIGTERM, failure or incompatibility ends supervision.
Draining suspends retries. The daemon handles coordinated restarts by
replacing its process image. The Mac shell resumes supervision only when a
new generation can render, the original child has not exited and macOS
identifies that child as the peer on the new control connection. Missing
or different peer identity at the transition leaves the shell a client.
This is a lifecycle check only; it does not replace startup verification.
The shell does not manage services started by the Dock app or an operator.

Retries wait 2, 4 and 8 seconds. A responding endpoint cancels a pending
launch. Every replacement must pass the same startup checks. A replacement
that never becomes renderable is not retried. After three retries, another
crash leaves the window checking for a service without starting one. A
continuous minute of ready status restores the budget. Closing the shell
ends its supervision without stopping the service.

Daemon loss becomes visible
within two seconds and leaves the shell open with retry, browser fallback, and
log-location guidance. Output from a daemon started by the shell is appended to
the existing `$SAGE_HOME/logs/sage.log`. A browser-fallback action is shown only
when an authenticated SSCP response supplied a validated, ready loopback UI
origin; the shell never guesses the configured REST port. For a shell-launched
daemon the fallback remains withheld until startup proof succeeds, unless the
child's dedicated lock-contention exit proves that an existing daemon won the
race. Window close and explicit "Stop SAGE node" remain separate operations;
SSCP/1 provides no stop operation.

The separate macOS Dock app offers Stop and Restart only for its own
running child. Each command targets the process shown when the menu opened.
After Stop, clicking the Dock icon asks before starting again. A pending
restart or health check during startup does not offer a second Start.
For a service already running elsewhere, the menu offers Open CEREBRUM
and Quit Dock App Only. This menu distinction does not disable the Dock
app’s existing health and CPU monitoring of adopted services.

On macOS, `bash scripts/test-dock-menu.sh` exercises the delegate with
AppKit menus and temporary child processes. It does not exercise the
installed Dock icon, VoiceOver or a live connection between the two apps.
