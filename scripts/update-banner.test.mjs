import assert from 'node:assert/strict';
import test from 'node:test';

import { buildUpdateBanner, safeUpdateReleaseUrl } from '../web/static/js/update-banner.js';

test('safeUpdateReleaseUrl accepts only trusted HTTPS GitHub/Pages release URLs', () => {
    assert.equal(
        safeUpdateReleaseUrl('https://github.com/l33tdawg/sage/releases/tag/v12.0.0'),
        'https://github.com/l33tdawg/sage/releases/tag/v12.0.0',
    );
    assert.equal(
        safeUpdateReleaseUrl('https://l33tdawg.github.io/sage/install.html'),
        'https://l33tdawg.github.io/sage/install.html',
    );
    assert.equal(safeUpdateReleaseUrl('javascript:alert(1)'), '');
    assert.equal(safeUpdateReleaseUrl('https://evil.example/l33tdawg/sage/releases/tag/v12.0.0'), '');
    assert.equal(safeUpdateReleaseUrl('https://github.com/other/repo/releases/tag/v12.0.0'), '');
    assert.equal(safeUpdateReleaseUrl('https://github.com:8443/l33tdawg/sage/releases/tag/v12.0.0'), '');
    assert.equal(safeUpdateReleaseUrl('https://github.com/l33tdawg/sage/releases/../../other/repo'), '');
    assert.equal(safeUpdateReleaseUrl('https://user@github.com/l33tdawg/sage/releases/tag/v12.0.0'), '');
});

test('update banner stays hidden when SAGE is current or the check fails', () => {
    assert.equal(buildUpdateBanner({ latest_version: '11.7.0', update_available: false }), null);
    assert.equal(buildUpdateBanner({ error: 'offline', update_available: true }), null);
});

test('update banner describes a newly available release', () => {
    const banner = buildUpdateBanner({
        latest_version: '11.8.0',
        update_available: true,
        release_url: 'https://example.com/release',
    });
    assert.equal(banner.banner_release, '11.8.0');
    assert.equal(banner.banner_title, 'SAGE 11.8.0 is available');
    assert.equal(banner.banner_action, 'View update');
    assert.equal(banner.banner_can_install, false);
});

test('update banner offers one-click install when the signed artifact is ready', () => {
    const banner = buildUpdateBanner({
        latest_version: '11.8.0',
        update_available: true,
        in_app_update_supported: true,
        download_url: 'https://github.com/l33tdawg/sage/releases/download/v11.8.0/SAGE.dmg',
        checksum: 'abc123',
    });
    assert.equal(banner.banner_action, 'Download & Install');
    assert.equal(banner.banner_can_install, true);

    const untrusted = buildUpdateBanner({
        latest_version: '11.8.0',
        update_available: true,
        in_app_update_supported: true,
        download_url: 'https://evil.example/SAGE.dmg',
        checksum: 'abc123',
    });
    assert.equal(untrusted.banner_can_install, false);
    assert.equal(untrusted.download_url, '');
});

test('dismissal lasts for that release and a newer release appears again', () => {
    assert.equal(buildUpdateBanner({ latest_version: '11.8.0', update_available: true }, '11.8.0'), null);
    assert.ok(buildUpdateBanner({ latest_version: '11.8.1', update_available: true }, '11.8.0'));
});

test('update banner distinguishes an installed release awaiting restart', () => {
    const banner = buildUpdateBanner({
        latest_version: '11.8.0',
        disk_version: 'v11.8.0',
        update_available: false,
        restart_required: true,
		update_instructions: 'Update installed — do not quit or restart while a signer fence is held.',
    });
    assert.equal(banner.banner_release, 'v11.8.0');
	assert.equal(banner.banner_title, 'SAGE 11.8.0 is installed — restart pending');
	assert.equal(banner.banner_message, 'Update installed — do not quit or restart while a signer fence is held.');
    assert.equal(banner.banner_action, 'Restart options');
});
