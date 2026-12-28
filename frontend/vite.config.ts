import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
import tailwindcss from '@tailwindcss/vite'

const backendPort = process.env.TASKMESH_E2E_BACKEND_PORT || '8093'

if (
  !/^[0-9]+$/.test(backendPort) ||
  Number(backendPort) < 1024 ||
  Number(backendPort) > 65535
) {
  throw new Error('Invalid local backend port')
}

const backendHttp = `http://127.0.0.1:${backendPort}`
const backendSocket = `ws://127.0.0.1:${backendPort}`

export default defineConfig({
  plugins: [
    react(),
    tailwindcss(),
  ],

  server: {
    host: '127.0.0.1',
    port: 5183,
    strictPort: true,

    proxy: {
      '/api': {
        target: backendHttp,
        changeOrigin: true,
      },

      '/ws': {
        target: backendSocket,
        ws: true,
        changeOrigin: true,
      },

      '/actuator': {
        target: backendHttp,
        changeOrigin: true,
      },
    },
  },

  preview: {
    host: '127.0.0.1',
    port: 4183,
    strictPort: true,
  },
})
