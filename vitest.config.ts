import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    include: ['test/**/*.test.ts'],
    exclude: ['outputs/**', 'node_modules/**', 'dist/**'],
    server: { deps: { external: ['node:sqlite'] } },
  },
});
