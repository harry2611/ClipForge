import { defineConfig } from '@playwright/test'

// Runs against the whole stack: `make up` first.
export default defineConfig({
  testDir: 'e2e',
  timeout: 60_000,
  retries: 0,
  use: { baseURL: process.env.BASE_URL ?? 'http://localhost:3000', channel: 'chrome', screenshot: 'only-on-failure' },
})
