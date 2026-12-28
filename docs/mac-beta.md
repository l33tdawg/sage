# Test the SAGE v12 Mac release candidate

**RC 1 is in private testing.** Stay on [stable SAGE v11.26.8](https://github.com/l33tdawg/sage/releases/tag/v11.26.8) until a signed candidate is approved for testing. The steps below are for that signed build.

CEREBRUM opens in a standalone Mac window. Use sample data on an Apple Silicon test Mac running macOS 26 or later, on hardware eligible for macOS 28.

## Before replacing SAGE

The candidate replaces SAGE.app and reuses your data directory. Use the arm64 DMG and checksum from the same approved prerelease, even when moving from another beta. The in-app updater follows the stable channel.

1. If SAGE is installed, fully quit the app and stop its node. Keep the matching old app and a verified [full backup of the stopped node](UPGRADING.md#step-2--stop-the-node-and-take-a-real-backup) on encrypted storage. Save a [separate Secrets backup](reference/secrets.md#storage-and-recovery) if enabled. A portable export cannot restore your node.
2. Download the DMG and its matching `.sha256` from Assets to the same folder. In Terminal, change to that folder and type `shasum -a 256 -c ` followed by the downloaded checksum filename, then press Return. Continue only if the exact DMG reports `OK`. Stop on a verification warning from macOS.
3. Open the DMG, drag SAGE into Applications, then launch it from Applications. If you expected your existing profile and see setup, stop before creating anything. [Check the profile and connection path](UPGRADING.md#moving-from-v11-to-v12-on-mac).
4. If your AI client used the old app executable, point it to `/Applications/SAGE.app/Contents/Resources/binaries/sage-gui`. Keep the existing arguments and agent identity. Restart the client.

## What to try

Reconnect your assistant. Review an import by keyboard in a small window. Minimize a filtered search, reopen SAGE and check that the original window returns with your search intact. Record unexpected delays.

[Report a beta issue](https://github.com/l33tdawg/sage/issues/new). Include the exact beta tag, Mac model, macOS and previous SAGE versions, steps, and expected versus actual behavior. Reports are public. Leave out memories, logs, backups, keys and pairing codes.

## Roll back an upgrade

Disconnect the test Mac, quit SAGE and stop the node. Save test changes separately. Reinstall the matching old app **without launching it**. Restore the full pre-upgrade backup on APFS before starting that app. Restore the previous client path if needed. Never open v12 data with an older app or run both nodes together.
