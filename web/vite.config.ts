import { defineConfig } from 'vite'
import solid from 'vite-plugin-solid'

export default defineConfig({
  plugins: [solid()],
  build: {
    outDir: 'dist',
    emptyOutDir: true,
    target: 'es2022',
  },
  server: {
    proxy: {
      '/stats': 'https://labelview.cute.haus',
      '/healthz': 'https://labelview.cute.haus',
      '/xrpc': 'https://labelview.cute.haus',
    },
  },
})
