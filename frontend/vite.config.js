import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
export default defineConfig({
  plugins: [react()],
  server: { proxy: { '/api': 'http://localhost:8000', '/health': 'http://localhost:8000' } },
  build: {
    chunkSizeWarningLimit: 900,
    rollupOptions: {
      output: {
        // Split vendor code so the app chunk stays small and vendor
        // chunks cache immutably across deploys (server sends gzip +
        // Cache-Control: immutable for /assets/*).
        manualChunks: {
          react: ['react', 'react-dom'],
          heroui: ['@heroui/react', 'framer-motion'],
          icons: ['lucide-react'],
        },
      },
    },
  },
})
