import { defineConfig } from '@playwright/test';

// Only include specs that supply their own static assets and API responses.
// The legacy dashboard tests in this directory require a real deployment.
export default defineConfig({
    testDir: './e2e',
    testMatch: [
        '**/agent-continuity.spec.js',
        '**/dashboard-startup.spec.js',
        '**/update-install.spec.js',
        '**/memory-explorer.spec.js',
        '**/federation-directory.spec.js',
        '**/federation-visibility.spec.js',
        '**/federation-connectome.spec.js',
        '**/federation-onboarding.spec.js',
        '**/signer-fence-recovery.spec.js',
        '**/native-recovery.spec.js',
    ],
    retries: 0,
    workers: 1,
    use: { headless: true, screenshot: 'only-on-failure' },
    projects: [
        { name: 'chromium', use: { browserName: 'chromium' } },
        { name: 'webkit', use: { browserName: 'webkit' } },
    ],
});
