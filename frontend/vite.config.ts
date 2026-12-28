import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
import tailwindcss from '@tailwindcss/vite'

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
        target: 'http://127.0.0.1:8093',
        changeOrigin: true,
      },

      '/ws': {
        target: 'ws://127.0.0.1:8093',
        ws: true,
        changeOrigin: true,
      },

      '/actuator': {
        target: 'http://127.0.0.1:8093',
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
