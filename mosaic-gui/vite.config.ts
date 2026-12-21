import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

const daemon = process.env.MOSAIC_DAEMON_URL || 'http://127.0.0.1:8101'
export default defineConfig({
  plugins: [react()],
  server: {
    host: '127.0.0.1',
    proxy: { '/v1': daemon, '/hub': daemon, '/health': daemon },
  },
})
