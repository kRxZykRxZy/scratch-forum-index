// shadcn-style primitives (hand-written, Tailwind + cn), used alongside HeroUI.
import React from 'react'
import { cn } from '../../lib'

export function Card({ className, children, ...p }) {
  return <div className={cn('rounded-2xl border border-white/10 bg-content1/80 shadow-sm', className)} {...p}>{children}</div>
}
export function Badge({ className, children }) {
  return <span className={cn('inline-flex items-center gap-1 rounded-full border border-white/10 bg-white/5 px-2.5 py-0.5 text-xs font-medium text-slate-300', className)}>{children}</span>
}
export function Skeleton({ className }) {
  return <div className={cn('animate-pulse rounded-xl bg-white/[0.07]', className)} />
}
export function EmptyState({ icon: Icon, title, hint, action }) {
  return (
    <Card className="fade-up flex flex-col items-center gap-2 px-6 py-14 text-center">
      {Icon && <div className="mb-1 rounded-2xl bg-primary/10 p-3 text-primary"><Icon size={26} /></div>}
      <p className="text-lg font-semibold">{title}</p>
      {hint && <p className="max-w-md text-sm text-slate-400">{hint}</p>}
      {action}
    </Card>
  )
}
export function ErrorState({ error, onRetry }) {
  return (
    <Card className="fade-up border-danger/30 px-6 py-10 text-center">
      <p className="text-lg font-semibold text-danger">Something went wrong</p>
      <p className="mx-auto mt-1 max-w-md text-sm text-slate-400">{error?.message || 'Could not reach the index API. Is the backend running?'}</p>
      {error?.data?.scratch_url && (
        <p className="mt-3 text-sm">Not indexed yet — <a className="text-primary underline" href={error.data.scratch_url} target="_blank" rel="noreferrer">open it on Scratch ↗</a></p>
      )}
      {onRetry && <button onClick={onRetry} className="mt-4 rounded-xl bg-primary px-4 py-2 text-sm font-semibold text-[#06101f] hover:brightness-110">Try again</button>}
    </Card>
  )
}
export function Highlight({ text, q }) {
  if (!q || !text) return <>{text}</>
  const parts = String(text).split(new RegExp(`(${q.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')})`, 'ig'))
  return <>{parts.map((part, i) => part.toLowerCase() === q.toLowerCase() ? <mark key={i}>{part}</mark> : part)}</>
}
export function PostSkeletonList({ n = 5 }) {
  return <div className="space-y-3">{Array.from({ length: n }).map((_, i) => (
    <Card key={i} className="space-y-3 p-5"><Skeleton className="h-4 w-1/3" /><Skeleton className="h-4 w-full" /><Skeleton className="h-4 w-4/5" /></Card>
  ))}</div>
}
