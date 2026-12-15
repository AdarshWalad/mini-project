/**
 * Vitest configuration for API tests
 */

import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    globals: true,
    environment: 'node',
    include: ['tests/**/*.test.ts'],
    testTimeout: 30000,
    hookTimeout: 30000,
    setupFiles: ['tests/setup.ts'],
    sequence: {
      concurrent: false, // Run tests sequentially to avoid DB conflicts
    },
  },
});
