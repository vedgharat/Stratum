import react from '@vitejs/plugin-react'
import tailwindcss from '@tailwindcss/vite'
import { defineConfig, loadEnv } from 'vite'

export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, '.', 'STRATUM_DEV_')
  const proxy = { '/api': env.STRATUM_DEV_API_URL || 'http://127.0.0.1:8000' }
  return { plugins: [react(), tailwindcss()], server: { proxy }, preview: { proxy } }
})
