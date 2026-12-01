import { defineConfig } from 'vite'

export default defineConfig({
  // Relative asset paths so the built bundle works inside Electron via file://
  base: './',
  server: { port: 5173, strictPort: true },
  build: { outDir: 'dist' },
})
