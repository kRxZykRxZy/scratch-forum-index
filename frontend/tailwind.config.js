import { heroui } from '@heroui/react'
export default {
  content: ['./index.html', './src/**/*.{js,jsx}', './node_modules/@heroui/theme/dist/**/*.{js,ts,jsx,tsx}'],
  theme: { extend: {
    fontFamily: { sans: ['Inter','ui-sans-system','system-ui','sans-serif'] },
    colors: { ink: '#070a12' },
    boxShadow: { glow: '0 0 40px -10px rgba(77,163,255,.45)' },
  }},
  darkMode: 'class',
  plugins: [heroui({ themes: { dark: { colors: {
    background: '#070a12', foreground: '#e6ebf5',
    primary: { DEFAULT: '#4da3ff', foreground: '#06101f' },
    secondary: { DEFAULT: '#ffb84d', foreground: '#1f1406' },
    content1: '#101625', content2: '#151d30', content3: '#1b2740', divider: '#232d42',
  }}}} )],
}
