import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

// `npm run dev` proxies API calls to a server on localhost:7280 (docker compose).
export default defineConfig({
  plugins: [react()],
  server: { proxy: { '/api': 'http://localhost:7280' } },
});
