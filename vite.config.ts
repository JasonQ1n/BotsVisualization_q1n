import { defineConfig } from 'vite';
import { resolve } from 'node:path';
const mockBuild = process.env.VITE_BUILD_MOCK === '1';
export default defineConfig({
  base: './',
  plugins: [{
    name: 'exclude-fixtures-from-production',
    enforce: 'pre',
    resolveId(source) {
      if (!mockBuild && source.endsWith('/tests/fixtures/synthetic')) return '\0seat-observer-no-fixture';
    },
    load(id) {
      if (id === '\0seat-observer-no-fixture') return 'export function syntheticSnapshot(){throw new Error("mock unavailable")}';
    },
  }],
  build: {
    outDir: mockBuild ? 'dist-mock' : 'dist', emptyOutDir: false,
    rollupOptions: {
      input: {editor: resolve('src/ui/editor/index.html'), panel: resolve('src/ui/panel/index.html')},
      output: {entryFileNames:'assets/[name]-[hash].js',assetFileNames:'assets/[name]-[hash][extname]'},
    },
  },
});
