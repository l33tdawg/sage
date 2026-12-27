export function safeUpdateReleaseUrl(raw) {
    if (typeof raw !== 'string') return '';
    try {
        const parsed = new URL(raw.trim());
        if (parsed.protocol !== 'https:' || parsed.username || parsed.password) return '';
        const host = parsed.hostname.toLowerCase();
        if (host === 'github.com' && parsed.pathname.startsWith('/l33tdawg/sage/releases/')) {
            return parsed.href;
        }
        if (host === 'l33tdawg.github.io' && parsed.pathname.startsWith('/sage/')) {
            return parsed.href;
        }
        return '';
    } catch {
        return '';
    }
}

export function buildUpdateBanner(data, dismissedRelease = '') {
    if (!data || data.error || (!data.update_available && !data.restart_required)) return null;

    const release = String(data.disk_version || data.latest_version || 'available');
    if (dismissedRelease === release) return null;

    const version = String(data.disk_version || data.latest_version || '').replace(/^v/, '');
    const restartRequired = !!data.restart_required;
    const safeDownloadUrl = typeof data.download_url === 'string' && /^https:\/\//i.test(data.download_url.trim())
        ? data.download_url.trim()
        : '';
    const canInstall = !restartRequired
        && data.in_app_update_supported !== false
        && !!safeDownloadUrl
        && !!data.checksum;
    return {
        ...data,
        release_url: safeUpdateReleaseUrl(data.release_url),
        download_url: safeDownloadUrl,
        banner_can_install: canInstall,
        banner_release: release,
        banner_title: restartRequired
            ? `SAGE ${version || 'update'} is installed — restart pending`
            : `SAGE ${version || 'update'} is available`,
        banner_message: restartRequired
            ? (data.update_instructions || 'The update is installed. Check restart safety before restarting SAGE.')
            : 'A newer release is ready when you are.',
        banner_action: restartRequired
            ? 'Restart options'
            : (canInstall ? 'Download & Install' : 'View update'),
    };
}
