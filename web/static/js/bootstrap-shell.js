(() => {
    "use strict";

    const diagnosticCodes = Object.freeze({
        timeout: "ui-bootstrap/timeout",
        "module-load": "ui-bootstrap/module-load",
        "script-load": "ui-bootstrap/script-load",
        runtime: "ui-bootstrap/runtime",
        rejection: "ui-bootstrap/rejection",
        render: "ui-bootstrap/render",
        unknown: "ui-bootstrap/unknown",
    });
    let isReady = false;
    let timeoutID = 0;
    let pendingCode = "";

    function presentFailure() {
        if (isReady || !pendingCode) return;
        const shell = document.getElementById("sage-bootstrap-shell");
        if (!shell) {
            document.addEventListener("DOMContentLoaded", presentFailure, { once: true });
            return;
        }
        const root = document.getElementById("app");
        const title = document.getElementById("sage-bootstrap-title");
        const message = document.getElementById("sage-bootstrap-message");
        const diagnostic = document.getElementById("sage-bootstrap-diagnostic");
        const reload = document.getElementById("sage-bootstrap-reload");
        const pulse = document.getElementById("sage-bootstrap-pulse");
        if (root) {
            root.dataset.sageBootstrapState = "failed";
            root.setAttribute("aria-busy", "false");
        }
        shell.setAttribute("role", "alert");
        if (title) title.textContent = "CEREBRUM could not start";
        if (message) {
            message.textContent = "Your SAGE node is still running and your memories were not changed. Reload once; if this repeats, install the latest SAGE update and include the diagnostic code below.";
        }
        if (diagnostic) {
            diagnostic.textContent = "Diagnostic code: " + pendingCode;
            diagnostic.hidden = false;
        }
        if (pulse) pulse.hidden = true;
        if (reload) {
            reload.hidden = false;
            reload.onclick = () => window.location.reload();
        }
    }

    function fail(code, detail) {
        if (isReady) return;
        pendingCode = diagnosticCodes[code] || diagnosticCodes.unknown;
        if (timeoutID) window.clearTimeout(timeoutID);
        if (detail !== undefined) {
            console.error("CEREBRUM bootstrap failure", detail);
        } else {
            console.error("CEREBRUM bootstrap failure:", pendingCode);
        }
        presentFailure();
    }

    window.__sageBootstrap = Object.freeze({
        ready() {
            isReady = true;
            if (timeoutID) window.clearTimeout(timeoutID);
            const root = document.getElementById("app");
            if (root) {
                root.dataset.sageBootstrapState = "ready";
                root.setAttribute("aria-busy", "false");
            }
            // Preact intentionally preserves the dependency-free shell as
            // an unmatched sibling while it mounts the real application.
            // Remove it only after render succeeds; otherwise a healthy,
            // fully rendered CEREBRUM stays hidden behind "Loading local
            // controls…" forever.
            const shell = document.getElementById("sage-bootstrap-shell");
            if (shell) shell.remove();
        },
        fail,
    });

    window.addEventListener("error", (event) => {
        const target = event && event.target;
        if (target && target !== window && target.tagName === "SCRIPT") {
            fail(target.type === "module" ? "module-load" : "script-load");
            return;
        }
        fail("runtime", event && (event.error || event.message));
    }, true);
    window.addEventListener("unhandledrejection", (event) => {
        fail("rejection", event && event.reason);
    });
    timeoutID = window.setTimeout(() => fail("timeout"), 10000);
})();
