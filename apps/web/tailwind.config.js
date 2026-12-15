/** @type {import('tailwindcss').Config} */
export default {
  content: ['./index.html', './src/**/*.{js,ts,jsx,tsx}'],
  theme: {
    extend: {
      colors: {
        slate: {
          850: '#1a2235',
          900: '#0f172a',
          950: '#080d1a',
        },
      },
    },
  },
  plugins: [],
}
