import { clsx } from 'clsx'
import { twMerge } from 'tailwind-merge'
export const cn = (...a) => twMerge(clsx(a))

const API = import.meta.env.VITE_API_BASE || ''
export async function api(path) {
  const r = await fetch(API + path)
  const data = await r.json().catch(() => ({}))
  if (!r.ok) { const e = new Error(data.error || `Request failed (${r.status})`); e.data = data; e.status = r.status; throw e }
  return data
}
export const fmt = (n) => (n == null ? '—' : Number(n).toLocaleString('en-GB'))
export function timeAgo(s) {
  if (!s) return ''
  const d = new Date(String(s).replace(' ', 'T') + (String(s).includes('Z') ? '' : 'Z'))
  if (isNaN(d)) return s
  const sec = (Date.now() - d) / 1000
  if (sec < 60) return 'just now'
  if (sec < 3600) return `${Math.floor(sec / 60)}m ago`
  if (sec < 86400) return `${Math.floor(sec / 3600)}h ago`
  if (sec < 86400 * 30) return `${Math.floor(sec / 86400)}d ago`
  return d.toLocaleDateString('en-GB', { day: 'numeric', month: 'short', year: 'numeric' })
}
export const scratchPost = (id) => `https://scratch.mit.edu/discuss/post/${id}/`
export const scratchTopic = (id) => `https://scratch.mit.edu/discuss/topic/${id}/`
export const scratchCategory = (id) => `https://scratch.mit.edu/discuss/${id}/`
export const scratchUser = (u) => `https://scratch.mit.edu/users/${encodeURIComponent(u)}/`
