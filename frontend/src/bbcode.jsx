// Safe BBCode -> React renderer. No dangerouslySetInnerHTML anywhere:
// text becomes React text nodes (auto-escaped) and the only elements
// created are from this fixed allow-list, with URLs restricted to
// http/https (relative paths resolve against scratch.mit.edu) and
// colour/size values validated. javascript:/data: URLs are dropped.
import React from 'react'
import { Highlight } from './components/ui/primitives'

const TAG_RE = /\\\[|\[(\/?)([a-zA-Z][a-zA-Z0-9]*)(?:=([^\]\[]*))?\]|\[(\*)\]|\[\/(\*)\]/g
const RAW_TAGS = new Set(['code', 'scratchblocks', 'sb'])
const KNOWN = new Set([
  'b', 'i', 'u', 's', 'sub', 'sup', 'center', 'left', 'right', 'justify',
  'spoiler', 'url', 'img', 'quote', 'list', 'color', 'size', 'hr', 'wiki',
  ...RAW_TAGS,
])

export function safeUrl(url) {
  let u = String(url || '').trim().replace(/^["']|["']$/g, '')
  if (!u || /[\u0000-\u001f"'<> ]/.test(u)) return ''
  if (u.startsWith('//')) u = 'https:' + u
  else if (u.startsWith('/')) u = 'https://scratch.mit.edu' + u
  return /^https?:\/\//i.test(u) ? u : ''
}
function safeColor(v) {
  const s = String(v || '').trim()
  if (/^#[0-9a-fA-F]{3}([0-9a-fA-F]{3})?$/.test(s)) return s
  if (/^[a-zA-Z]{3,20}$/.test(s)) return s.toLowerCase()
  const m = s.match(/^rgb\(\s*(\d{1,3})\s*,\s*(\d{1,3})\s*,\s*(\d{1,3})\s*\)$/)
  if (m && m.slice(1).every((g) => Number(g) <= 255)) return `rgb(${m[1]},${m[2]},${m[3]})`
  return ''
}
function safeSize(v) {
  let n = parseFloat(v)
  if (!Number.isFinite(n)) return 0
  if (n <= 7) n = 10 + n * 2
  return Math.max(8, Math.min(32, Math.round(n)))
}

function parse(bbcode) {
  const root = { tag: 'root', attr: '', children: [] }
  const stack = [root]
  let pos = 0
  let m
  TAG_RE.lastIndex = 0
  while ((m = TAG_RE.exec(bbcode)) !== null) {
    if (m.index > pos) stack[stack.length - 1].children.push(bbcode.slice(pos, m.index))
    pos = TAG_RE.lastIndex
    if (m[0] === '\\[') { stack[stack.length - 1].children.push('['); continue }
    if (m[4]) { // [*]
      if (stack[stack.length - 1].tag === 'li') stack.pop()
      const item = { tag: 'li', attr: '', children: [] }
      stack[stack.length - 1].children.push(item)
      stack.push(item)
      continue
    }
    if (m[5]) { // [/*]
      if (stack[stack.length - 1].tag === 'li') stack.pop()
      continue
    }
    const closing = !!m[1]
    const tag = m[2].toLowerCase()
    const attr = (m[3] || '').trim()
    if (!KNOWN.has(tag)) { stack[stack.length - 1].children.push(m[0]); continue }
    if (tag === 'hr' && !closing) {
      stack[stack.length - 1].children.push({ tag: 'hr', attr: '', children: [] })
      continue
    }
    if (closing) {
      for (let i = stack.length - 1; i > 0; i--) {
        if (stack[i].tag === tag || (tag === 'list' && stack[i].tag === 'li')) {
          stack.length = i
          break
        }
      }
      continue
    }
    const node = { tag, attr, children: [] }
    stack[stack.length - 1].children.push(node)
    if (RAW_TAGS.has(tag)) {
      // Raw content until the matching close tag — brackets verbatim.
      const close = new RegExp(`\\[/${tag}\\]`, 'i').exec(bbcode.slice(pos))
      if (close) {
        node.children.push(bbcode.slice(pos, pos + close.index))
        pos += close.index + close[0].length
      } else {
        node.children.push(bbcode.slice(pos))
        pos = bbcode.length
      }
      TAG_RE.lastIndex = pos
      continue
    }
    stack.push(node)
  }
  if (pos < bbcode.length) stack[stack.length - 1].children.push(bbcode.slice(pos))
  return root
}

function plainText(node) {
  return node.children.map((c) => (typeof c === 'string' ? c : plainText(c))).join('')
}

function renderChildren(node, q, keyPrefix) {
  return node.children.map((child, i) => {
    const key = `${keyPrefix}-${i}`
    if (typeof child === 'string') {
      return q ? <Highlight key={key} text={child} q={q} /> : <React.Fragment key={key}>{child}</React.Fragment>
    }
    return <React.Fragment key={key}>{renderNode(child, q, key)}</React.Fragment>
  })
}

function renderNode(node, q, key) {
  const { tag, attr } = node
  const kids = () => renderChildren(node, q, key)
  switch (tag) {
    case 'b': return <strong>{kids()}</strong>
    case 'i': return <em>{kids()}</em>
    case 'u': return <u>{kids()}</u>
    case 's': return <s>{kids()}</s>
    case 'sub': return <sub>{kids()}</sub>
    case 'sup': return <sup>{kids()}</sup>
    case 'center': return <div className="text-center">{kids()}</div>
    case 'left': return <div className="text-left">{kids()}</div>
    case 'right': return <div className="text-right">{kids()}</div>
    case 'justify': return <div className="text-justify">{kids()}</div>
    case 'hr': return <hr className="my-3 border-white/10" />
    case 'spoiler':
      return (
        <details className="my-2 rounded-xl border border-white/10 bg-white/[0.03] px-3 py-2">
          <summary className="cursor-pointer text-sm font-medium text-slate-300">Spoiler</summary>
          <div className="mt-2">{kids()}</div>
        </details>
      )
    case 'code':
    case 'scratchblocks':
    case 'sb': {
      const scratch = tag !== 'code'
      return (
        <div className="my-2 overflow-hidden rounded-xl border border-white/10 bg-black/40">
          <div className="border-b border-white/10 px-3 py-1 text-[11px] font-semibold uppercase tracking-wide text-slate-400">
            {scratch ? 'Scratchblocks' : 'Code'}
          </div>
          <pre className="scrollbar-thin overflow-x-auto whitespace-pre p-3 font-mono text-[13px] leading-relaxed text-slate-200">
            {plainText(node).replace(/^\n+|\n+$/g, '')}
          </pre>
        </div>
      )
    }
    case 'img': {
      const src = safeUrl(plainText(node))
      if (!src) return null // invalid/blocked image URL: drop it
      return <img src={src} alt="" loading="lazy" referrerPolicy="no-referrer"
        className="my-2 max-h-96 max-w-full rounded-xl border border-white/10 object-contain" />
    }
    case 'url':
    case 'wiki': {
      let href = safeUrl(attr || plainText(node))
      if (tag === 'wiki' && !attr) {
        href = safeUrl('https://en.scratch-wiki.info/wiki/' +
          plainText(node).trim().replace(/ /g, '_'))
      }
      const inner = attr ? kids() : plainText(node)
      if (!href) return <>{inner}</>
      return <a href={href} target="_blank" rel="noreferrer noopener"
        className="break-all text-primary underline decoration-primary/40 underline-offset-2 hover:decoration-primary">{inner}</a>
    }
    case 'quote':
      return (
        <blockquote className="my-2 rounded-r-xl border-l-4 border-primary/50 bg-white/[0.04] px-4 py-2.5">
          {attr && <div className="mb-1 text-xs font-semibold text-slate-400">{attr} wrote:</div>}
          {kids()}
        </blockquote>
      )
    case 'list': {
      const items = node.children
        .filter((c) => typeof c !== 'string' || c.trim())
        .map((c, i) => (typeof c === 'string'
          ? <li key={i}>{q ? <Highlight text={c} q={q} /> : c}</li>
          : <li key={i}>{renderChildren(c, q, `${key}-li${i}`)}</li>))
      return ['1', 'a', 'A', 'i', 'I'].includes(attr)
        ? <ol type={attr} className="my-2 list-decimal space-y-1 pl-6">{items}</ol>
        : <ul className="my-2 list-disc space-y-1 pl-6">{items}</ul>
    }
    case 'li': return <li>{kids()}</li>
    case 'color': {
      const color = safeColor(attr)
      return color ? <span style={{ color }}>{kids()}</span> : <>{kids()}</>
    }
    case 'size': {
      const size = safeSize(attr)
      return size ? <span style={{ fontSize: size }}>{kids()}</span> : <>{kids()}</>
    }
    default: return <>{kids()}</>
  }
}

export function BBCode({ text, q }) {
  const tree = React.useMemo(() => parse(String(text || '')), [text])
  return <div className="post-body">{renderChildren(tree, q, 'bb')}</div>
}
