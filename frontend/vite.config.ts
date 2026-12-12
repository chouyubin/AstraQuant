import { defineConfig } from 'vite'

export default defineConfig({
  base: '/assets/v4/',
  build: {
    outDir: '../src/aq_next/static/assets/v4',
    emptyOutDir: false,
    cssCodeSplit: false,
    rollupOptions: {
      input: 'src/main.tsx',
      preserveEntrySignatures: 'strict',
      output: {
        entryFileNames: 'v4-app.js',
        chunkFileNames: '[name].js',
        assetFileNames: (asset: {name?: string}) => asset.name?.endsWith('.css') ? 'v4-app.css' : '[name][extname]',
        manualChunks(id: string) {
          if (/node_modules\/(react|react-dom|scheduler)\//.test(id)) return 'vendor-react'
          if (/node_modules\/(echarts|zrender|tslib)\//.test(id)) return 'vendor-analytics'
          if (/node_modules\/(lightweight-charts|fancy-canvas)\//.test(id)) return 'vendor-charts'
        }
      }
    }
  }
})
