import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

// Cầu nối dev: /api -> các service backend để tránh lỗi CORS khi demo.
export default defineConfig({
  plugins: [react()],
  server: {
    port: 5173,
    proxy: {
      '/api/products': 'http://localhost:8081',
      '/api/health': 'http://localhost:8081',
      '/api/inventory': 'http://localhost:8082',
      '/api/catalog': 'http://localhost:8085',
      '/api/dlq': 'http://localhost:8084'
    }
  }
})
