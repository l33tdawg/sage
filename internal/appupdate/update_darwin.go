//go:build darwin

package appupdate

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"golang.org/x/mod/semver"
	"golang.org/x/sys/unix"
)

const (
	sageBundleIdentifier = "com.sage.brain"
	sageSigningTeamID    = "2N7GKZ8D8Z"
	sageGUIIdentifier    = "sage-gui"
	sageHelperIdentifier = "sage-update-helper"

	updateHdiutilAttachAttempts   = 5
	updateHdiutilAttachRetryDelay = time.Second
)

type macOSBundleLayout uint8

const (
	macOSBundleLayoutUnknown macOSBundleLayout = iota
	macOSBundleLayoutLegacy
	macOSBundleLayoutNativeShell
)

func (layout macOSBundleLayout) String() string {
	switch layout {
	case macOSBundleLayoutLegacy:
		return "legacy v11"
	case macOSBundleLayoutNativeShell:
		return "v12 native-shell"
	default:
		return "unknown"
	}
}

type macOSBundlePaths struct {
	Root               string
	Layout             macOSBundleLayout
	Daemon             string
	Launcher           string
	LauncherIdentifier string
}

func macOSBundlePathsForLayout(root string, layout macOSBundleLayout) (macOSBundlePaths, error) {
	root = filepath.Clean(root)
	switch layout {
	case macOSBundleLayoutLegacy:
		return macOSBundlePaths{
			Root:               root,
			Layout:             layout,
			Daemon:             filepath.Join(root, "Contents", "MacOS", "sage-gui"),
			Launcher:           filepath.Join(root, "Contents", "MacOS", "sage-tray"),
			LauncherIdentifier: sageBundleIdentifier,
		}, nil
	case macOSBundleLayoutNativeShell:
		return macOSBundlePaths{
			Root:               root,
			Layout:             layout,
			Daemon:             filepath.Join(root, "Contents", "Resources", "binaries", "sage-gui"),
			Launcher:           filepath.Join(root, "Contents", "MacOS", "sage-shell"),
			LauncherIdentifier: sageBundleIdentifier,
		}, nil
	default:
		return macOSBundlePaths{}, fmt.Errorf("unsupported macOS bundle layout")
	}
}

func macOSBundleForExecutable(execPath string) (macOSBundlePaths, bool) {
	clean := filepath.Clean(execPath)
	for dir := filepath.Dir(clean); dir != filepath.Dir(dir); dir = filepath.Dir(dir) {
		if !strings.HasSuffix(strings.ToLower(filepath.Base(dir)), ".app") {
			continue
		}
		rel, err := filepath.Rel(dir, clean)
		if err != nil {
			return macOSBundlePaths{}, false
		}
		var layout macOSBundleLayout
		switch filepath.ToSlash(rel) {
		case "Contents/MacOS/sage-gui":
			layout = macOSBundleLayoutLegacy
		case "Contents/Resources/binaries/sage-gui":
			layout = macOSBundleLayoutNativeShell
		default:
			return macOSBundlePaths{}, false
		}
		paths, _ := macOSBundlePathsForLayout(dir, layout)
		return paths, true
	}
	return macOSBundlePaths{}, false
}

func macOSAppBundleForExecutable(execPath string) string {
	paths, ok := macOSBundleForExecutable(execPath)
	if !ok {
		return ""
	}
	return paths.Root
}

func macOSBundleAt(root string) (macOSBundlePaths, error) {
	root = filepath.Clean(root)
	hasEntry := func(paths ...string) (bool, error) {
		for _, path := range paths {
			_, err := os.Lstat(path)
			if err == nil {
				return true, nil
			}
			if !os.IsNotExist(err) {
				return false, err
			}
		}
		return false, nil
	}
	legacy, err := hasEntry(
		filepath.Join(root, "Contents", "MacOS", "sage-gui"),
		filepath.Join(root, "Contents", "MacOS", "sage-tray"),
	)
	if err != nil {
		return macOSBundlePaths{}, fmt.Errorf("inspect legacy SAGE.app layout: %w", err)
	}
	nativeShell, err := hasEntry(
		filepath.Join(root, "Contents", "Resources", "binaries", "sage-gui"),
		filepath.Join(root, "Contents", "MacOS", "sage-shell"),
	)
	if err != nil {
		return macOSBundlePaths{}, fmt.Errorf("inspect native-shell SAGE.app layout: %w", err)
	}
	switch {
	case legacy && nativeShell:
		return macOSBundlePaths{}, fmt.Errorf("SAGE.app mixes legacy v11 and v12 native-shell layouts")
	case legacy:
		return macOSBundlePathsForLayout(root, macOSBundleLayoutLegacy)
	case nativeShell:
		return macOSBundlePathsForLayout(root, macOSBundleLayoutNativeShell)
	default:
		return macOSBundlePaths{}, fmt.Errorf("SAGE.app has no recognized legacy v11 or v12 native-shell layout")
	}
}

func macOSBundleAtForLayout(root string, expected macOSBundleLayout) (macOSBundlePaths, error) {
	paths, err := macOSBundleAt(root)
	if err != nil {
		return macOSBundlePaths{}, err
	}
	if paths.Layout != expected {
		return macOSBundlePaths{}, fmt.Errorf(
			"SAGE.app layout changed from %s to %s",
			expected,
			paths.Layout,
		)
	}
	return paths, nil
}

func validateMacOSBundleUpdateLayout(current, candidate macOSBundleLayout) error {
	if current == candidate {
		return nil
	}
	return fmt.Errorf(
		"in-app update from %s to %s bundle layout is disabled; fully quit SAGE and install the signed v12 DMG",
		current,
		candidate,
	)
}

func parseMacOSVersionParts(raw string) ([]int, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, false
	}
	segments := strings.Split(trimmed, ".")
	parts := make([]int, 0, len(segments))
	for _, seg := range segments {
		if seg == "" {
			return nil, false
		}
		v, err := strconv.Atoi(seg)
		if err != nil || v < 0 {
			return nil, false
		}
		parts = append(parts, v)
	}
	return parts, true
}

func validateMacOSMinimumSystemVersion(currentOS, requiredOS string) error {
	requiredOS = strings.TrimSpace(requiredOS)
	if requiredOS == "" {
		return nil
	}
	reqParts, ok := parseMacOSVersionParts(requiredOS)
	if !ok {
		return fmt.Errorf("invalid LSMinimumSystemVersion %q in signed SAGE.app Info.plist", requiredOS)
	}
	curParts, ok := parseMacOSVersionParts(currentOS)
	if !ok {
		return fmt.Errorf("could not parse host macOS version %q", strings.TrimSpace(currentOS))
	}
	maxLen := len(reqParts)
	if len(curParts) > maxLen {
		maxLen = len(curParts)
	}
	for i := 0; i < maxLen; i++ {
		curVal := 0
		if i < len(curParts) {
			curVal = curParts[i]
		}
		reqVal := 0
		if i < len(reqParts) {
			reqVal = reqParts[i]
		}
		if curVal < reqVal {
			return fmt.Errorf(
				"signed SAGE.app requires macOS %s or later, but this Mac is running macOS %s",
				requiredOS,
				strings.TrimSpace(currentOS),
			)
		}
		if curVal > reqVal {
			return nil
		}
	}
	return nil
}

func readMacOSBundleMinimumSystemVersion(ctx context.Context, bundleRoot string) (string, error) {
	plistPath := filepath.Join(bundleRoot, "Contents", "Info.plist")
	data, err := os.ReadFile(plistPath)
	if err != nil {
		if os.IsNotExist(err) {
			return "", nil
		}
		return "", fmt.Errorf("read signed app Info.plist: %w", err)
	}
	if bytes.HasPrefix(data, []byte("bplist")) {
		out, plErr := exec.CommandContext(ctx, "/usr/bin/plutil", "-extract", "LSMinimumSystemVersion", "raw", "-o", "-", plistPath).Output() // #nosec G204 -- fixed Apple system tool and mounted bundle Info.plist
		if plErr != nil {
			// Missing key exits non-zero; treat absent key as no floor.
			return "", nil
		}
		return strings.TrimSpace(string(out)), nil
	}
	dec := xml.NewDecoder(bytes.NewReader(data))
	expectValue := false
	for {
		tok, tokErr := dec.Token()
		if errors.Is(tokErr, io.EOF) {
			break
		}
		if tokErr != nil {
			return "", fmt.Errorf("parse signed app Info.plist: %w", tokErr)
		}
		start, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		switch start.Name.Local {
		case "key":
			var key string
			if err := dec.DecodeElement(&key, &start); err != nil {
				return "", fmt.Errorf("parse signed app Info.plist key: %w", err)
			}
			expectValue = key == "LSMinimumSystemVersion"
		case "string":
			if expectValue {
				var value string
				if err := dec.DecodeElement(&value, &start); err != nil {
					return "", fmt.Errorf("parse signed app Info.plist LSMinimumSystemVersion: %w", err)
				}
				return strings.TrimSpace(value), nil
			}
		default:
			if expectValue {
				expectValue = false
			}
		}
	}
	return "", nil
}

func currentMacOSProductVersion(ctx context.Context) (string, error) {
	out, err := exec.CommandContext(ctx, "/usr/bin/sw_vers", "-productVersion").Output() // #nosec G204 -- fixed Apple system tool
	if err != nil {
		return "", fmt.Errorf("determine host macOS version: %w", err)
	}
	return strings.TrimSpace(string(out)), nil
}

func verifyMacOSBundleMinimumSystemVersion(ctx context.Context, bundleRoot string) error {
	requiredOS, err := readMacOSBundleMinimumSystemVersion(ctx, bundleRoot)
	if err != nil || requiredOS == "" {
		return err
	}
	currentOS, err := currentMacOSProductVersion(ctx)
	if err != nil {
		return err
	}
	return validateMacOSMinimumSystemVersion(currentOS, requiredOS)
}

func platformPendingUpdateMarker(execPath string) string {
	if bundle := macOSAppBundleForExecutable(execPath); bundle != "" {
		return bundle + pendingUpdateSuffix
	}
	return execPath + pendingUpdateSuffix
}

type hdiutilRunner func(context.Context, ...string) ([]byte, error)

func transientDarwinUpdateAttachFailure(output []byte) bool {
	diagnostics := string(output)
	return strings.Contains(diagnostics, "Resource temporarily unavailable") ||
		strings.Contains(diagnostics, "Resource busy")
}

func runHdiutilAttachWithRetry(
	ctx context.Context,
	attempts int,
	retryDelay time.Duration,
	run hdiutilRunner,
	mountArgs ...string,
) (int, error) {
	if attempts < 1 {
		attempts = 1
	}
	if retryDelay < 0 {
		retryDelay = 0
	}
	args := append([]string{"attach"}, mountArgs...)
	for attempt := 1; attempt <= attempts; attempt++ {
		output, err := run(ctx, args...)
		if err == nil {
			return attempt, nil
		}
		if ctx.Err() != nil {
			return attempt, fmt.Errorf("mount signed DMG: %w", ctx.Err())
		}
		detail := strings.TrimSpace(string(output))
		prefix := "mount signed DMG"
		if attempt > 1 {
			prefix = fmt.Sprintf("mount signed DMG after %d attempts", attempt)
		}
		if !transientDarwinUpdateAttachFailure(output) || attempt == attempts {
			if detail == "" {
				return attempt, fmt.Errorf("%s: %w", prefix, err)
			}
			return attempt, fmt.Errorf("%s: %w (%s)", prefix, err, detail)
		}
		timer := time.NewTimer(retryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return attempt, fmt.Errorf("mount signed DMG: %w", ctx.Err())
		case <-timer.C:
		}
	}
	return attempts, errors.New("mount signed DMG: attach retry loop exhausted")
}

func mountDarwinUpdateDMG(ctx context.Context, mountDir, dmgPath string) error {
	_, err := runHdiutilAttachWithRetry(
		ctx,
		updateHdiutilAttachAttempts,
		updateHdiutilAttachRetryDelay,
		func(ctx context.Context, args ...string) ([]byte, error) {
			return exec.CommandContext(ctx, "/usr/bin/hdiutil", args...).CombinedOutput() // #nosec G204 -- fixed tool; verified local temp paths
		},
		"-nobrowse",
		"-readonly",
		"-mountpoint",
		mountDir,
		dmgPath,
	)
	return err
}

func InstallDarwinAppUpdate(ctx context.Context, dmgPath, execPath, expectedVersion string, prepareCandidate func(string) (func(), error)) (string, error) {
	currentPaths, currentBundleOK := macOSBundleForExecutable(execPath)
	if !currentBundleOK {
		return "", fmt.Errorf("SAGE is not running from a macOS .app bundle")
	}
	destination := currentPaths.Root
	mountDir, err := os.MkdirTemp("", "sage-update-dmg-*")
	if err != nil {
		return "", fmt.Errorf("create DMG mount point: %w", err)
	}
	defer func() { _ = os.RemoveAll(mountDir) }()

	if err = mountDarwinUpdateDMG(ctx, mountDir, dmgPath); err != nil {
		return "", err
	}
	defer func() {
		detachCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_ = exec.CommandContext(detachCtx, "/usr/bin/hdiutil", "detach", mountDir, "-force").Run() // #nosec G204 -- fixed tool and updater-owned mount point
	}()

	sourceBundle := filepath.Join(mountDir, "SAGE.app")
	if err = requireRealDirectory(sourceBundle, "signed DMG SAGE.app"); err != nil {
		return "", err
	}
	if err = verifySignedSAGEApp(ctx, sourceBundle); err != nil {
		return "", err
	}
	sourcePaths, err := macOSBundleAt(sourceBundle)
	if err != nil {
		return "", err
	}
	if err = validateMacOSBundleUpdateLayout(currentPaths.Layout, sourcePaths.Layout); err != nil {
		return "", err
	}
	if err = verifyMacOSBundleMinimumSystemVersion(ctx, sourceBundle); err != nil {
		return "", err
	}
	if err = verifySignedSAGELeaf(ctx, filepath.Join(sourceBundle, "Contents", "MacOS", sageUpdateHelperName), sageHelperIdentifier); err != nil {
		return "", fmt.Errorf("signed app recovery helper: %w", err)
	}
	stagedVersion := DiskBinaryVersion(ctx, sourcePaths.Daemon)
	if stagedVersion == "" || stagedVersion == "dev" {
		return "", fmt.Errorf("signed app does not contain a runnable release binary")
	}
	if !SameReleaseVersion(stagedVersion, expectedVersion) {
		return "", fmt.Errorf("signed app reports %s but selected release is %s", stagedVersion, expectedVersion)
	}
	if prepareCandidate == nil {
		return "", errors.New("replacement compatibility preparation is unavailable")
	}
	release, prepareErr := prepareCandidate(sourcePaths.Daemon)
	if prepareErr != nil {
		return "", prepareErr
	}
	if release == nil {
		return "", errors.New("replacement compatibility preparation returned no release fence")
	}
	defer release()
	// The destination becomes the rollback bundle. Verify it before relying on
	// it as recovery state; a damaged or foreign app must be replaced manually,
	// not silently preserved as an automatic rollback target.
	if err = requireRealDirectory(destination, "installed SAGE.app"); err != nil {
		return "", err
	}
	if err = verifySignedSAGEApp(ctx, destination); err != nil {
		return "", fmt.Errorf("verify current app before preserving rollback: %w", err)
	}
	installedPaths, err := macOSBundleAtForLayout(destination, currentPaths.Layout)
	if err != nil {
		return "", fmt.Errorf("verify current app layout before preserving rollback: %w", err)
	}
	currentVersion := DiskBinaryVersion(ctx, installedPaths.Daemon)
	if currentVersion == "" || currentVersion == "dev" {
		return "", fmt.Errorf("installed signed app does not contain a runnable release binary")
	}

	stageDir, err := os.MkdirTemp(filepath.Dir(destination), ".sage-app-stage-*")
	if err != nil {
		return "", fmt.Errorf("stage app beside installation: %w", err)
	}
	defer func() { _ = os.RemoveAll(stageDir) }()
	stagedBundle := filepath.Join(stageDir, filepath.Base(destination))
	ditto := exec.CommandContext(ctx, "/usr/bin/ditto", sourceBundle, stagedBundle) // #nosec G204 -- fixed tool; source is verified mounted app, destination is updater-owned
	if out, copyErr := ditto.CombinedOutput(); copyErr != nil {
		return "", fmt.Errorf("stage signed app: %w (%s)", copyErr, strings.TrimSpace(string(out)))
	}
	if err = verifySignedSAGEApp(ctx, stagedBundle); err != nil {
		return "", fmt.Errorf("verify staged app: %w", err)
	}
	stagedPaths, err := macOSBundleAtForLayout(stagedBundle, sourcePaths.Layout)
	if err != nil {
		return "", fmt.Errorf("verify staged app layout: %w", err)
	}
	if err = verifySignedSAGELeaf(ctx, filepath.Join(stagedBundle, "Contents", "MacOS", sageUpdateHelperName), sageHelperIdentifier); err != nil {
		return "", fmt.Errorf("verify staged app recovery helper: %w", err)
	}
	if copiedVersion := DiskBinaryVersion(ctx, stagedPaths.Daemon); !SameReleaseVersion(copiedVersion, expectedVersion) {
		return "", fmt.Errorf("staged app reports %s but selected release is %s", copiedVersion, expectedVersion)
	}
	if err = installPendingAppBundle(ctx, execPath, stagedBundle, stagedVersion, currentVersion); err != nil {
		return "", err
	}
	return stagedVersion, nil
}

func verifySignedSAGEApp(ctx context.Context, appPath string) error {
	if err := verifySignedSAGEAppCryptographic(ctx, appPath); err != nil {
		return err
	}
	assess := exec.CommandContext(ctx, "/usr/sbin/spctl", "--assess", "--type", "execute", "--verbose=2", appPath) // #nosec G204 -- fixed Gatekeeper verifier and updater-owned path
	if out, err := assess.CombinedOutput(); err != nil {
		return fmt.Errorf("macOS did not accept the signed SAGE.app: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func verifySignedSAGEAppCryptographic(ctx context.Context, appPath string) error {
	if err := requireRealDirectory(appPath, "SAGE.app"); err != nil {
		return err
	}
	for _, directory := range []string{
		filepath.Join(appPath, "Contents"),
		filepath.Join(appPath, "Contents", "MacOS"),
	} {
		if err := requireRealDirectory(directory, "SAGE executable directory"); err != nil {
			return err
		}
	}
	// Gatekeeper answers whether policy accepts an app; it is not a substitute
	// for cryptographically verifying every sealed executable and resource.
	// In particular, `codesign -dv` below only displays signature metadata and
	// can succeed for a bundle whose signed contents no longer verify.
	verify := exec.CommandContext(ctx, "/usr/bin/codesign", "--verify", "--deep", "--strict", "--verbose=2", appPath) // #nosec G204 -- fixed verifier and updater-owned path
	if out, err := verify.CombinedOutput(); err != nil {
		return fmt.Errorf("SAGE.app code signature is invalid: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	details := exec.CommandContext(ctx, "/usr/bin/codesign", "-dv", "--verbose=4", appPath) // #nosec G204 -- fixed verifier and updater-owned path
	out, err := details.CombinedOutput()
	if err != nil {
		return fmt.Errorf("read SAGE.app signature identity: %w", err)
	}
	identity := string(out)
	if !strings.Contains(identity, "Identifier="+sageBundleIdentifier+"\n") ||
		!strings.Contains(identity, "TeamIdentifier="+sageSigningTeamID+"\n") {
		return fmt.Errorf("SAGE.app is not signed by the expected SAGE developer identity")
	}
	bundlePaths, err := macOSBundleAt(appPath)
	if err != nil {
		return err
	}
	if bundlePaths.Layout == macOSBundleLayoutNativeShell {
		for _, directory := range []string{
			filepath.Join(appPath, "Contents", "Resources"),
			filepath.Join(appPath, "Contents", "Resources", "binaries"),
		} {
			if err := requireRealDirectory(directory, "SAGE bundled daemon directory"); err != nil {
				return err
			}
		}
	}
	// --deep proves that sealed nested code is internally consistent, but it
	// does not constrain each nested signature to our Developer ID. Verify the
	// launchable leaves explicitly so a valid outer bundle cannot smuggle a
	// foreign or ad-hoc executable under the expected application identity.
	if err := verifySignedSAGELeaf(ctx, bundlePaths.Daemon, sageGUIIdentifier); err != nil {
		return err
	}
	if err := verifySignedSAGELeaf(ctx, bundlePaths.Launcher, bundlePaths.LauncherIdentifier); err != nil {
		return err
	}
	helperPath := filepath.Join(appPath, "Contents", "MacOS", sageUpdateHelperName)
	if _, statErr := os.Lstat(helperPath); statErr == nil {
		if err := verifySignedSAGELeaf(ctx, helperPath, sageHelperIdentifier); err != nil {
			return err
		}
	} else if !os.IsNotExist(statErr) {
		return fmt.Errorf("inspect SAGE update recovery helper: %w", statErr)
	} else if bundlePaths.Layout == macOSBundleLayoutNativeShell {
		return fmt.Errorf("v12 native-shell SAGE.app is missing its signed update recovery helper")
	}
	return nil
}

func verifySignedSAGELeaf(ctx context.Context, path, expectedIdentifier string) error {
	if err := requireRealRegularFile(path, "SAGE executable"); err != nil {
		return err
	}
	verify := exec.CommandContext(ctx, "/usr/bin/codesign", "--verify", "--strict", "--verbose=2", path) // #nosec G204 -- fixed verifier and updater-owned path
	if out, err := verify.CombinedOutput(); err != nil {
		return fmt.Errorf("SAGE executable code signature is invalid: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	details := exec.CommandContext(ctx, "/usr/bin/codesign", "-dv", "--verbose=4", path) // #nosec G204 -- fixed verifier and updater-owned path
	out, err := details.CombinedOutput()
	if err != nil {
		return fmt.Errorf("read SAGE executable signature identity: %w", err)
	}
	identity := string(out)
	if !strings.Contains(identity, "Identifier="+expectedIdentifier+"\n") ||
		!strings.Contains(identity, "TeamIdentifier="+sageSigningTeamID+"\n") {
		return fmt.Errorf("SAGE executable is not signed by the expected SAGE developer identity")
	}
	return nil
}

func requireRealDirectory(path, label string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("%s is unavailable: %w", label, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("%s must be a real directory, not a link", label)
	}
	return nil
}

func requireRealRegularFile(path, label string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("%s is unavailable: %w", label, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return fmt.Errorf("%s must be a real regular file, not a link", label)
	}
	if info.Size() <= 0 || info.Size() > MaxBinarySize {
		return fmt.Errorf("%s has an invalid size", label)
	}
	if info.Mode().Perm()&0111 == 0 {
		return fmt.Errorf("%s is not executable", label)
	}
	return nil
}

func installPendingAppBundle(ctx context.Context, execPath, stagedBundle, version, rollbackVersion string) error {
	verifyVersion := func(appPath, expectedVersion string) error {
		verifyCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		verifySignature := verifySignedSAGEApp
		if strings.HasSuffix(appPath, ".update-old") {
			// Gatekeeper assesses launchable .app paths. The rollback archive has a
			// non-.app suffix, so enforce its seal and identity here and perform the
			// full Gatekeeper assessment after the fresh copy reaches SAGE.app.
			verifySignature = verifySignedSAGEAppCryptographic
		}
		if err := verifySignature(verifyCtx, appPath); err != nil {
			return err
		}
		bundlePaths, layoutErr := macOSBundleAt(appPath)
		if layoutErr != nil {
			return layoutErr
		}
		installedVersion := DiskBinaryVersion(verifyCtx, bundlePaths.Daemon)
		if !SameReleaseVersion(installedVersion, expectedVersion) {
			return fmt.Errorf("activated app reports %s, expected %s", installedVersion, expectedVersion)
		}
		return nil
	}
	helperDestination, err := installExternalUpdateHelper(execPath, stagedBundle)
	if err != nil {
		return err
	}
	err = installPendingAppBundleWithVerifier(
		execPath,
		stagedBundle,
		version,
		rollbackVersion,
		func(appPath string) error { return verifyVersion(appPath, version) },
		func(appPath string) error { return verifyVersion(appPath, rollbackVersion) },
	)
	if err != nil {
		cleanupExternalUpdateHelperAfterFailure(execPath, helperDestination)
	}
	return err
}

func ensureNoPendingAppUpdate(execPath string) error {
	markerPath, exists, err := existingPendingUpdateMarker(execPath)
	if err != nil {
		return fmt.Errorf("inspect pending app update state: %w", err)
	}
	if !exists {
		return nil
	}
	pending := PendingUpdateVersion(execPath)
	if pending == "" {
		pending = "with an unreadable marker at " + markerPath
	}
	return fmt.Errorf("update %s is still pending boot confirmation", pending)
}

func installExternalUpdateHelper(execPath, stagedBundle string) (string, error) {
	if err := ensureNoPendingAppUpdate(execPath); err != nil {
		return "", err
	}
	helperSource := filepath.Join(stagedBundle, "Contents", "MacOS", sageUpdateHelperName)
	helperDestination := pendingAppExternalHelper(execPath)
	// With no pending marker, an existing external helper is an orphan from a
	// crash before marker creation or an older cleanup gap. Replace it only
	// after the pending-state check above proves no live recovery owns it.
	if err := removeFileDurable(helperDestination); err != nil {
		return "", fmt.Errorf("clear previous external update recovery helper: %w", err)
	}
	if err := copyFileDurable(helperSource, helperDestination, 0755); err != nil {
		return "", fmt.Errorf("install external update recovery helper: %w", err)
	}
	return helperDestination, nil
}

// Once pending state exists, the external helper is part of recovery ownership
// even if activation verification or cleanup failed. Remove it only when no
// pending marker remains and its absence is unambiguous.
func cleanupExternalUpdateHelperAfterFailure(execPath, helperPath string) {
	if _, exists, err := existingPendingUpdateMarker(execPath); err != nil || exists {
		return
	}
	_ = removeFileDurable(helperPath)
}

// installPendingAppBundleWithVerifier atomically activates a bundle that was
// already verified in staging, then verifies the exact path macOS will launch.
// The second verification closes the staging-to-destination gap without ever
// writing into either signed bundle. If it fails, the previous app is swapped
// back before the rejected bundle and pending marker are removed.
func installPendingAppBundleWithVerifier(execPath, stagedBundle, version, rollbackVersion string, verifyInstalled, verifyRollback func(string) error) error {
	destination := macOSAppBundleForExecutable(execPath)
	if destination == "" {
		return fmt.Errorf("cannot locate installed SAGE.app")
	}
	if err := ensureNoPendingAppUpdate(execPath); err != nil {
		return err
	}
	version = strings.TrimSpace(version)
	rollbackVersion = strings.TrimSpace(rollbackVersion)
	if version == "" || rollbackVersion == "" {
		return fmt.Errorf("app update requires exact pending and rollback versions")
	}
	markerPath := platformPendingUpdateMarker(execPath)
	backupPath := destination + ".update-old"
	if backupInfo, statErr := os.Lstat(backupPath); statErr == nil {
		if backupInfo.Mode()&os.ModeSymlink != 0 || !backupInfo.IsDir() {
			return fmt.Errorf("existing app rollback must be a real directory")
		}
		if err := removeAppBundleDurable(backupPath); err != nil {
			return fmt.Errorf("remove previous app rollback: %w", err)
		}
	} else if !os.IsNotExist(statErr) {
		return fmt.Errorf("inspect previous app rollback: %w", statErr)
	}
	// Preserve the current app before activation. The copy has a fresh inode so
	// rollback never depends on moving a bundle whose CodeDirectory macOS may
	// already have cached under a different path.
	if err := copyFreshAppBundle(destination, backupPath); err != nil {
		return fmt.Errorf("prepare app rollback copy: %w", err)
	}
	// Different SAGE_HOME profiles can share this app. Don't let startup
	// mistake a live prepare/activate interval for an interrupted update.
	guard, err := lockPreparedAppCopy(backupPath)
	if err != nil {
		return err
	}
	defer func() { _ = guard.Close() }()
	activationDir, err := os.MkdirTemp(filepath.Dir(destination), ".sage-app-activate-*")
	if err != nil {
		_ = os.RemoveAll(backupPath)
		return fmt.Errorf("prepare app activation directory: %w", err)
	}
	defer func() { _ = os.RemoveAll(activationDir) }()
	activationBundle := filepath.Join(activationDir, filepath.Base(destination))
	// stagedBundle has already been verified and executed for its version. On
	// macOS, moving that same vnode to /Applications can leave the kernel's code
	// signature cache bound to its staging path. Copy it once more without
	// verifying or executing the copy; its first validation happens only after
	// the atomic swap places it at the final launch path.
	if err = copyFreshAppBundle(stagedBundle, activationBundle); err != nil {
		_ = os.RemoveAll(backupPath)
		return fmt.Errorf("prepare fresh app activation copy: %w", err)
	}
	markerData, err := json.Marshal(pendingUpdateRecord{
		Version:         strings.TrimSpace(version),
		RollbackVersion: strings.TrimSpace(rollbackVersion),
	})
	if err != nil {
		_ = os.RemoveAll(activationDir)
		cleanupErr := removeAppBundleDurable(backupPath)
		return errors.Join(fmt.Errorf("encode pending app update: %w", err), cleanupErr)
	}
	markerData = append(markerData, '\n')
	// Only a new installation, never a restart retry, retires the previous
	// startup proof. No new recovery watch can attach before marker creation.
	if err = removeFileDurable(pendingAppStartupMarker(execPath)); err != nil {
		return errors.Join(fmt.Errorf("clear prior update startup guard: %w", err), removeAppBundleDurable(backupPath))
	}
	if err = writeFileAtomicDurable(markerPath, markerData, 0600); err != nil {
		_ = os.RemoveAll(activationDir)
		cleanupErr := cleanupPendingAppRecovery(markerPath, backupPath)
		return errors.Join(fmt.Errorf("record pending app update: %w", err), cleanupErr)
	}
	// An unrelated profile may launch this app while we verify the new
	// installation. Keep startup outside the entire provisional exchange,
	// including any emergency restore before verification succeeds.
	attempt, err := OpenPendingAppRecovery(execPath)
	if err != nil {
		return fmt.Errorf("pin app activation: %w", err)
	}
	defer func() { _ = attempt.Close() }()
	if err = attempt.lock(); err != nil {
		return fmt.Errorf("lock app activation: %w", err)
	}
	if err = attempt.canRestore(execPath); err != nil {
		return fmt.Errorf("check app activation: %w", err)
	}
	// RENAME_SWAP keeps an app at destination throughout activation. The old app
	// moves into activationBundle while backupPath retains its durable copy.
	if err := unix.RenamexNp(activationBundle, destination, unix.RENAME_SWAP); err != nil {
		_ = os.RemoveAll(activationDir)
		cleanupErr := cleanupPendingAppRecovery(markerPath, backupPath)
		return errors.Join(fmt.Errorf("atomically activate staged app: %w", err), cleanupErr)
	}
	if verifyInstalled != nil {
		if verifyErr := verifyInstalled(destination); verifyErr != nil {
			// Restore through another unvalidated fresh inode. Swapping the already
			// verified backup vnode directly would recreate the same path-cache bug.
			if rollbackErr := restoreFreshAppBundle(destination, backupPath, rollbackVersion, verifyRollback, func() error { return attempt.canRestore(execPath) }); rollbackErr != nil {
				return fmt.Errorf("verify activated app: %w; restore previous app: %v", verifyErr, rollbackErr)
			}
			if cleanupErr := cleanupPendingAppRecovery(markerPath, backupPath); cleanupErr != nil {
				return fmt.Errorf("verify activated app: %w; previous app restored but recovery cleanup failed: %v", verifyErr, cleanupErr)
			}
			return fmt.Errorf("verify activated app: %w; previous app restored", verifyErr)
		}
	}
	return syncDirectory(filepath.Dir(destination))
}

func lockPreparedAppCopy(path string) (*os.File, error) {
	dir, err := os.OpenFile(path, os.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, fmt.Errorf("open prepared rollback directory: %w", err)
	}
	if err := unix.Flock(int(dir.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = dir.Close()
		return nil, fmt.Errorf("lock prepared rollback directory: %w", err)
	}
	return dir, nil
}

func removeAppBundleDurable(path string) error {
	if err := os.RemoveAll(path); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(path))
}

// Remove the recovery key durably before deleting its bundle. A crash may
// leave an unreferenced copy, but it must never leave a marker whose only
// rollback app disappeared in an unsynced cleanup window.
func cleanupPendingAppRecovery(markerPath, backupPath string) error {
	if err := removeFileDurable(markerPath); err != nil {
		return fmt.Errorf("clear pending app update marker: %w", err)
	}
	if err := removeAppBundleDurable(backupPath); err != nil {
		return fmt.Errorf("remove pending app rollback bundle: %w", err)
	}
	bundlePath := strings.TrimSuffix(markerPath, pendingUpdateSuffix)
	for _, path := range []string{bundlePath + ".update-started", bundlePath + ".update-helper"} {
		if err := removeFileDurable(path); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("remove pending app recovery helper state: %w", err)
		}
	}
	return nil
}

func copyFreshAppBundle(source, destination string) error {
	if err := requireRealDirectory(source, "source SAGE.app"); err != nil {
		return err
	}
	if _, err := os.Lstat(destination); err == nil {
		return fmt.Errorf("fresh app destination already exists: %s", destination)
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("inspect fresh app destination: %w", err)
	}
	copyCmd := exec.CommandContext(context.Background(), "/usr/bin/ditto", source, destination) // #nosec G204 -- fixed tool; updater-owned verified source and adjacent destination
	if out, err := copyCmd.CombinedOutput(); err != nil {
		return fmt.Errorf("copy app bundle: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	if err := requireRealDirectory(destination, "fresh SAGE.app copy"); err != nil {
		return err
	}
	// A durable marker must never outrun either app tree after a power loss.
	// Flush file contents first, then child directories, then the parent entry.
	if err := syncAppBundleTree(destination); err != nil {
		return fmt.Errorf("sync fresh app bundle: %w", err)
	}
	return syncDirectory(filepath.Dir(destination))
}

func syncAppBundleTree(root string) error {
	var directories []string
	if err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		switch {
		case info.IsDir():
			directories = append(directories, path)
			return nil
		case info.Mode().IsRegular():
			file, openErr := os.Open(path) //nolint:gosec // G122: Walk root is an updater-owned, freshly copied app tree.
			if openErr != nil {
				return openErr
			}
			syncErr := file.Sync()
			closeErr := file.Close()
			if syncErr != nil {
				return syncErr
			}
			return closeErr
		case info.Mode()&os.ModeSymlink != 0:
			// Signed bundles may contain relative framework symlinks. They have no
			// independently flushable payload and must never be followed here.
			return nil
		default:
			return fmt.Errorf("unsupported special file in app bundle: %s", path)
		}
	}); err != nil {
		return err
	}
	for i := len(directories) - 1; i >= 0; i-- {
		if err := syncDirectory(directories[i]); err != nil {
			return err
		}
	}
	return nil
}

func restoreFreshAppBundle(destination, backupPath, expectedVersion string, verifyRestored func(string) error, beforeSwap func() error) error {
	if err := requireRealDirectory(backupPath, "app rollback bundle"); err != nil {
		return err
	}
	// It is safe to inspect this vnode: the actual restore is another fresh copy,
	// whose first validation still occurs only after it reaches the final path.
	if verifyRestored != nil {
		if err := verifyRestored(backupPath); err != nil {
			return fmt.Errorf("verify app rollback bundle: %w", err)
		}
	}
	if expectedVersion != "" {
		bundlePaths, layoutErr := macOSBundleAt(backupPath)
		if layoutErr != nil {
			return fmt.Errorf("inspect app rollback bundle layout: %w", layoutErr)
		}
		if got := DiskBinaryVersion(context.Background(), bundlePaths.Daemon); !SameReleaseVersion(got, expectedVersion) {
			return fmt.Errorf("app rollback bundle reports %s, expected %s", got, expectedVersion)
		}
	}
	restoreDir, err := os.MkdirTemp(filepath.Dir(destination), ".sage-app-restore-*")
	if err != nil {
		return fmt.Errorf("prepare app restore directory: %w", err)
	}
	defer func() { _ = os.RemoveAll(restoreDir) }()
	restoreBundle := filepath.Join(restoreDir, filepath.Base(destination))
	if err = copyFreshAppBundle(backupPath, restoreBundle); err != nil {
		return fmt.Errorf("prepare fresh rollback copy: %w", err)
	}
	if beforeSwap != nil {
		if err = beforeSwap(); err != nil {
			return err
		}
	}
	if err = unix.RenamexNp(restoreBundle, destination, unix.RENAME_SWAP); err != nil {
		return fmt.Errorf("atomically restore fresh rollback copy: %w", err)
	}
	if verifyRestored != nil {
		if err = verifyRestored(destination); err != nil {
			return fmt.Errorf("verify restored app at final path: %w", err)
		}
	}
	if expectedVersion != "" {
		bundlePaths, layoutErr := macOSBundleAt(destination)
		if layoutErr != nil {
			return fmt.Errorf("inspect restored app layout: %w", layoutErr)
		}
		if got := DiskBinaryVersion(context.Background(), bundlePaths.Daemon); !SameReleaseVersion(got, expectedVersion) {
			return fmt.Errorf("restored app reports %s, expected %s", got, expectedVersion)
		}
	}
	return syncDirectory(filepath.Dir(destination))
}

// A path can be replaced underneath the running process. Bind the saved
// executable, and for the daemon our PID, to the verified app's code directory.
func verifyPreparedCodeIdentity(ctx context.Context, installed, saved string, running bool) error {
	details := exec.CommandContext(ctx, "/usr/bin/codesign", "-dv", "--verbose=4", installed) // #nosec G204 -- verified installed SAGE executable
	out, err := details.CombinedOutput()
	if err != nil {
		return fmt.Errorf("read installed executable identity: %w", err)
	}
	var hash string
	for _, line := range strings.Split(string(out), "\n") {
		if value, ok := strings.CutPrefix(line, "CDHash="); ok {
			hash = value
			break
		}
	}
	if _, err := hex.DecodeString(hash); err != nil || len(hash) != 40 {
		return errors.New("installed executable has no valid code directory hash")
	}
	requirement := "=cdhash H\"" + hash + "\""
	args := []string{"--verify", "--verbose=2", "-R", requirement, saved}
	if running {
		args = append(args, strconv.Itoa(os.Getpid()))
	}
	check := exec.CommandContext(ctx, "/usr/bin/codesign", args...) // #nosec G204 -- self and verified rollback executable
	if out, err := check.CombinedOutput(); err != nil {
		return fmt.Errorf("running or saved %s does not match installed code: %w (%s)", filepath.Base(installed), err, strings.TrimSpace(string(out)))
	}
	return nil
}

func reconcilePreparedPendingAppUpdate(execPath, runningVersion string) (bool, error) {
	return reconcilePreparedAppWithVerifier(execPath, runningVersion, func(installed, saved macOSBundlePaths) error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := verifySignedSAGEApp(ctx, installed.Root); err != nil {
			return fmt.Errorf("verify installed app: %w", err)
		}
		if err := verifySignedSAGEAppCryptographic(ctx, saved.Root); err != nil {
			return fmt.Errorf("verify prepared rollback copy: %w", err)
		}
		if err := verifyPreparedCodeIdentity(ctx, installed.Launcher, saved.Launcher, false); err != nil {
			return err
		}
		if err := verifyPreparedCodeIdentity(ctx, filepath.Join(installed.Root, "Contents", "MacOS", sageUpdateHelperName),
			filepath.Join(saved.Root, "Contents", "MacOS", sageUpdateHelperName), false); err != nil {
			return err
		}
		return verifyPreparedCodeIdentity(ctx, installed.Daemon, saved.Daemon, true)
	})
}

// The marker is durable before RENAME_SWAP. If the updater died between
// those operations, no restart helper was launched and the old app is still
// installed. Only clear that exact state; this path must never swap apps.
func reconcilePreparedAppWithVerifier(execPath, runningVersion string, verify func(macOSBundlePaths, macOSBundlePaths) error) (bool, error) {
	installed, ok := macOSBundleForExecutable(execPath)
	if !ok {
		return false, nil
	}
	marker, exists, err := existingPendingUpdateMarker(execPath)
	if err != nil || !exists || marker != installed.Root+pendingUpdateSuffix {
		return false, err
	}
	file, err := os.OpenFile(marker, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return false, err
	}
	defer func() { _ = file.Close() }()
	markerInfo, err := file.Stat()
	if err != nil || !markerInfo.Mode().IsRegular() || markerInfo.Size() <= 0 || markerInfo.Size() > 4096 {
		return false, errors.New("invalid prepared app marker")
	}
	data, err := io.ReadAll(io.LimitReader(file, 4097))
	if err != nil || int64(len(data)) != markerInfo.Size() {
		return false, errors.New("cannot read prepared app marker")
	}
	record := decodePendingUpdateRecord(data)
	if record.RollbackVersion == "" || SameReleaseVersion(record.Version, runningVersion) {
		// Legacy markers have no rollback identity. An activated replacement
		// must retain recovery ownership until it passes the readiness proof.
		return false, nil
	}
	canonical, err := json.Marshal(record)
	if err != nil || !bytes.Equal(bytes.TrimSpace(data), canonical) {
		return false, errors.New("unrecognized prepared app update marker")
	}
	next := "v" + strings.TrimPrefix(record.Version, "v")
	old := "v" + strings.TrimPrefix(record.RollbackVersion, "v")
	if semver.Canonical(next) != next || semver.Canonical(old) != old || semver.Compare(next, old) <= 0 ||
		!SameReleaseVersion(old, runningVersion) {
		return false, errors.New("prepared app update does not identify the running release")
	}

	backup := installed.Root + ".update-old"
	guard, err := lockPreparedAppCopy(backup)
	if err != nil {
		return false, err
	}
	defer func() { _ = guard.Close() }()
	backupInfo, err := guard.Stat()
	if err != nil {
		return false, err
	}
	saved, err := macOSBundleAtForLayout(backup, installed.Layout)
	if err != nil {
		return false, err
	}
	if _, err := macOSBundleAtForLayout(installed.Root, installed.Layout); err != nil {
		return false, err
	}
	// Verification and version probes run external tools. If a profile or
	// installer replaced any recovery input in the meantime, leave it alone.
	identities := map[string]os.FileInfo{marker: markerInfo, backup: backupInfo}
	for _, path := range []string{installed.Root, installed.Daemon, saved.Daemon, installed.Launcher, saved.Launcher,
		filepath.Join(installed.Root, "Contents", "MacOS", sageUpdateHelperName),
		filepath.Join(saved.Root, "Contents", "MacOS", sageUpdateHelperName)} {
		info, err := os.Lstat(path)
		if err != nil || info.Mode()&os.ModeSymlink != 0 {
			return false, fmt.Errorf("cannot establish prepared app identity at %s", path)
		}
		identities[path] = info
	}
	if err := verify(installed, saved); err != nil {
		return false, err
	}
	for _, path := range []string{installed.Daemon, saved.Daemon} {
		if !SameReleaseVersion(DiskBinaryVersion(context.Background(), path), old) {
			return false, fmt.Errorf("prepared app daemon does not report %s: %s", old, path)
		}
	}
	for path, before := range identities {
		after, err := os.Lstat(path)
		if err != nil || !os.SameFile(before, after) || before.Mode() != after.Mode() ||
			before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) {
			return false, fmt.Errorf("prepared app identity changed at %s", path)
		}
	}
	for _, path := range []string{pendingAppExternalHelper(execPath), pendingAppStartupMarker(execPath)} {
		info, err := os.Lstat(path)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil || !info.Mode().IsRegular() {
			return false, fmt.Errorf("unexpected prepared app recovery file at %s", path)
		}
	}
	if lockErr := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB); lockErr != nil {
		return false, fmt.Errorf("lock prepared app marker: %w", lockErr)
	}
	if latest, statErr := os.Lstat(marker); statErr != nil || !samePendingMarker(latest, markerInfo) {
		return false, errors.New("prepared app marker changed before cleanup")
	}
	if err := cleanupPendingAppRecovery(marker, backup); err != nil {
		return false, err
	}
	return true, nil
}

func rollbackPendingAppBundle(execPath string) (bool, bool, error) {
	return rollbackPendingAppBundleWithVerifier(execPath, verifyAppForRollback)
}

func verifyAppForRollback(appPath string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	verifySignature := verifySignedSAGEApp
	if strings.HasSuffix(appPath, ".update-old") {
		verifySignature = verifySignedSAGEAppCryptographic
	}
	if err := verifySignature(ctx, appPath); err != nil {
		return err
	}
	bundlePaths, layoutErr := macOSBundleAt(appPath)
	if layoutErr != nil {
		return layoutErr
	}
	version := DiskBinaryVersion(ctx, bundlePaths.Daemon)
	if version == "" || version == "dev" {
		return fmt.Errorf("restored app does not contain a runnable release binary")
	}
	return nil
}

func rollbackPendingAppBundleWithVerifier(execPath string, verifyRollback func(string) error) (bool, bool, error) {
	destination := macOSAppBundleForExecutable(execPath)
	if destination == "" || platformPendingUpdateMarker(execPath) == execPath+pendingUpdateSuffix {
		return false, false, nil
	}
	pending, err := OpenPendingAppRecovery(execPath)
	if os.IsNotExist(err) {
		// A legacy executable-sibling marker belongs to binary recovery.
		return false, false, nil
	}
	if err != nil {
		return true, false, err
	}
	defer func() { _ = pending.Close() }()
	rolledBack, err := pending.rollback(execPath, verifyRollback)
	return true, rolledBack, err
}

func (p *PendingAppRecovery) rollback(execPath string, verifyRollback func(string) error) (rolledBack bool, retErr error) {
	destination := macOSAppBundleForExecutable(execPath)
	markerPath := p.marker.Name()
	backupPath := destination + ".update-old"
	pendingRecord := p.record
	pendingVersion := pendingRecord.Version
	committing := false
	defer func() {
		// Confirmation or another recovery can retire the backup while an
		// external verifier or ditto is still reading it. That is a lost race,
		// not a failed restore. Never suppress errors after taking ownership.
		if !committing && retErr != nil && (errors.Is(retErr, errAppRecoverySuperseded) ||
			errors.Is(p.canRestore(execPath), errAppRecoverySuperseded)) {
			rolledBack, retErr = false, nil
		}
	}()
	if err := p.canRestore(execPath); err != nil {
		return false, err
	}
	original := make(map[string]os.FileInfo, 2)
	for _, path := range []string{destination, backupPath} {
		info, err := os.Lstat(path)
		if err != nil || !info.IsDir() {
			return false, fmt.Errorf("pending app recovery path must be a real directory: %s", path)
		}
		original[path] = info
	}
	// Do not hold the interprocess lock during slow signature verification
	// and copying: a delayed replacement must still be able to mark startup.
	commit := func() error {
		if err := p.lock(); err != nil {
			return err
		}
		if err := p.canRestore(execPath); err != nil {
			return err
		}
		for path, before := range original {
			after, err := os.Lstat(path)
			if err != nil || !os.SameFile(before, after) {
				return fmt.Errorf("app recovery path changed: %s", path)
			}
		}
		committing = true
		return nil
	}
	installedVersion := DiskBinaryVersion(context.Background(), execPath)
	if installedVersion != "" && !SameReleaseVersion(installedVersion, pendingVersion) {
		// The process stopped after preparing the update but before the atomic
		// exchange. The installed app is still the old one; discard the staged
		// bundle and clear the pending state without swapping anything.
		if pendingRecord.RollbackVersion != "" && !SameReleaseVersion(installedVersion, pendingRecord.RollbackVersion) {
			return false, fmt.Errorf(
				"installed app reports %s; pending update expected either %s or rollback %s",
				installedVersion, pendingVersion, pendingRecord.RollbackVersion,
			)
		}
		if verifyRollback != nil {
			if err := verifyRollback(destination); err != nil {
				return false, fmt.Errorf("verify installed app before clearing prepared update: %w", err)
			}
		}
		if err := commit(); err != nil {
			return false, err
		}
		if err := cleanupPendingAppRecovery(markerPath, backupPath); err != nil {
			return false, fmt.Errorf("clear prepared app update: %w", err)
		}
		return false, nil
	}
	// Keep SAGE.app present throughout rollback while ensuring the restored app
	// receives a fresh vnode at its final launch path.
	// An unreadable installed version is treated as a failed activation, not as
	// a reason to strand the known rollback copy. That is the recovery path's
	// most important case.
	if err := restoreFreshAppBundle(destination, backupPath, pendingRecord.RollbackVersion, verifyRollback, commit); err != nil {
		return false, fmt.Errorf("restore previous app: %w", err)
	}
	if err := cleanupPendingAppRecovery(markerPath, backupPath); err != nil {
		return true, fmt.Errorf("app rollback restored but recovery cleanup failed: %w", err)
	}
	return true, nil
}

func confirmPendingAppBundle(execPath string, expected os.FileInfo) error {
	destination := macOSAppBundleForExecutable(execPath)
	if destination == "" || platformPendingUpdateMarker(execPath) == execPath+pendingUpdateSuffix {
		return nil
	}
	markerPath := platformPendingUpdateMarker(execPath)
	pending, err := OpenPendingAppRecovery(execPath)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect confirmed app update marker: %w", err)
	}
	defer func() { _ = pending.Close() }()
	if err := pending.lock(); err != nil {
		return err
	}
	if !samePendingMarker(pending.info, expected) {
		return errors.New("pending app update changed during confirmation")
	}
	// Remove the legacy executable-sibling marker first and the canonical
	// bundle-sibling marker last. Recovery keys off the canonical marker, so a
	// partial confirmation must keep it visible while the rollback copy exists.
	legacyMarker := execPath + pendingUpdateSuffix
	if legacyMarker != markerPath {
		if _, err := os.Lstat(legacyMarker); err == nil {
			if removeErr := removeFileDurable(legacyMarker); removeErr != nil {
				// Keep the known-good rollback app until the pending marker is
				// definitely gone. A crash or permission failure must never leave a
				// marker that names an update after deleting its only rollback copy.
				return fmt.Errorf("clear confirmed legacy app update marker: %w", removeErr)
			}
		} else if !os.IsNotExist(err) {
			// Keep the known-good rollback app until the pending marker is
			// definitely gone. A crash or permission failure must never leave a
			// marker that names an update after deleting its only rollback copy.
			return fmt.Errorf("inspect confirmed legacy app update marker: %w", err)
		}
	}
	if err := removeFileDurable(markerPath); err != nil {
		return fmt.Errorf("clear confirmed app update marker: %w", err)
	}
	if err := removeAppBundleDurable(destination + ".update-old"); err != nil {
		return fmt.Errorf("remove confirmed app rollback: %w", err)
	}
	// Keep the startup marker until the next update attempt clears it. The
	// external helper may still be between polls while this process confirms the
	// swap; deleting both signals here could make it miss the successful startup
	// and restore the old app after the new process is already running.
	if err := removeFileDurable(pendingAppExternalHelper(execPath)); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove confirmed app recovery helper: %w", err)
	}
	return nil
}
