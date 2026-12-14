import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import {
  Navbar, NavbarBrand, NavbarContent, Button, Input,
  Chip, Avatar, Spinner, Progress, Slider, Tabs, Tab, Divider, Tooltip,
} from '@heroui/react'
import {
  Search, Hash, LayoutGrid, BarChart3, Home, ExternalLink, MessageSquare, Eye,
  Pin, Lock, Clock, User, Database, Zap, RefreshCw, Play, Pause, Gauge,
  ShieldCheck, LogOut, ChevronRight, Sparkles, FolderOpen, FileText, Layers,
  Menu, X, PanelLeftClose, PanelLeftOpen, ListTree, RefreshCcw, Code2, Flame,
} from 'lucide-react'
import { api, fmt, timeAgo, scratchPost, scratchTopic, scratchCategory, scratchUser, cn } from './lib'
import { Card, Badge, Skeleton, EmptyState, ErrorState, Highlight, PostSkeletonList } from './components/ui/primitives'
import { BBCode } from './bbcode'

/* ---------- tiny history router ---------- */
function useRoute() {
  const [loc, setLoc] = useState(() => window.location.pathname + window.location.search)
  useEffect(() => {
    const on = () => setLoc(window.location.pathname + window.location.search)
    window.addEventListener('popstate', on)
    return () => window.removeEventListener('popstate', on)
  }, [])
  const nav = useCallback((to) => {
    window.history.pushState(null, '', to)
    setLoc(to)
    window.scrollTo({ top: 0 })
  }, [])
  const [path, qs] = loc.split('?')
  return { path, params: new URLSearchParams(qs || ''), nav }
}
function useFetch(path, deps = []) {
  const [state, setState] = useState({ data: null, error: null, loading: true })
  const load = useCallback(() => {
    if (!path) { setState({ data: null, error: null, loading: false }); return }
    setState((s) => ({ ...s, loading: true, error: null }))
    api(path).then((data) => setState({ data, error: null, loading: false }))
      .catch((error) => setState({ data: null, error, loading: false }))
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [path, ...deps])
  useEffect(load, [load])
  return { ...state, reload: load }
}

/* ---------- shared bits ---------- */
function AuthorChip({ author, nav }) {
  if (!author) return null
  return (
    <button onClick={(e) => { e.stopPropagation(); nav(`/search?author=${encodeURIComponent(author)}`) }}
      className="inline-flex items-center gap-1.5 font-medium text-slate-200 hover:text-primary">
      <Avatar name={author} size="sm" className="h-5 w-5 text-[10px]" />{author}
    </button>
  )
}
function PostCard({ post, q, nav, full = false }) {
  const [open, setOpen] = useState(full)
  const [raw, setRaw] = useState(false)
  const body = post.body_text || ''
  const bbcode = post.body_bbcode || ''
  const long = !full && body.length > 520
  const expanded = open || !long
  return (
    <Card className="fade-up p-4 sm:p-5 transition hover:border-primary/40">
      <div className="flex flex-wrap items-center gap-2 text-xs text-slate-400">
        {post.category_name && <Badge>{post.category_name}</Badge>}
        <button className="min-w-0 break-words font-semibold text-slate-100 hover:text-primary text-left"
          onClick={() => nav(`/topic/${post.topic_id}`)}>
          <Highlight text={post.topic_title || `Topic ${post.topic_id}`} q={q} />
        </button>
      </div>
      <div className="mt-2 flex flex-wrap items-center gap-x-3 gap-y-1 text-xs text-slate-400">
        <AuthorChip author={post.author} nav={nav} />
        <span className="inline-flex items-center gap-1"><Clock size={12} />{timeAgo(post.created_at)} · {post.created_at}</span>
        <button className="inline-flex items-center gap-1 hover:text-primary" onClick={() => nav(`/post/${post.id}`)}>
          <Hash size={12} />{post.id}</button>
        <a className="inline-flex items-center gap-1 hover:text-primary" href={scratchPost(post.id)} target="_blank" rel="noreferrer">
          original <ExternalLink size={12} /></a>
        {bbcode && expanded && (
          <button className="ml-auto inline-flex items-center gap-1 rounded-full border border-white/10 bg-white/5 px-2.5 py-0.5 font-medium hover:text-primary"
            onClick={() => setRaw(!raw)} aria-pressed={raw}>
            <Code2 size={12} />{raw ? 'Rendered' : 'BBCode'}
          </button>
        )}
      </div>
      <div className="mt-3 min-w-0 text-[15px] leading-relaxed text-slate-200">
        {!expanded
          ? <p className="post-body"><Highlight text={body.slice(0, 520) + '…'} q={q} /></p>
          : raw && bbcode
            ? <pre className="scrollbar-thin overflow-x-auto whitespace-pre-wrap break-words rounded-xl border border-white/10 bg-black/40 p-3 font-mono text-[13px] leading-relaxed text-slate-300">{bbcode}</pre>
            : bbcode
              ? <BBCode text={bbcode} q={q} />
              : <p className="post-body"><Highlight text={body} q={q} /></p>}
      </div>
      {long && <button className="mt-2 text-sm font-medium text-primary" onClick={() => setOpen(!open)}>{open ? 'Show less' : 'Read more'}</button>}
    </Card>
  )
}
function TopicRow({ topic, q, nav }) {
  return (
    <Card className="fade-up flex items-center gap-4 p-4 transition hover:border-primary/40">
      <div className="hidden sm:flex h-11 w-11 shrink-0 items-center justify-center rounded-xl bg-primary/10 text-primary"><MessageSquare size={20} /></div>
      <div className="min-w-0 flex-1">
        <div className="flex flex-wrap items-center gap-2">
          {topic.sticky ? <Chip size="sm" color="warning" variant="flat" startContent={<Pin size={11} />}>Sticky</Chip> : null}
          {topic.closed ? <Chip size="sm" variant="flat" startContent={<Lock size={11} />}>Closed</Chip> : null}
          {topic.category_name && <Badge>{topic.category_name}</Badge>}
          <button className="truncate font-semibold hover:text-primary text-left" onClick={() => nav(`/topic/${topic.id}`)}>
            <Highlight text={topic.title || `Topic ${topic.id}`} q={q} /></button>
        </div>
        <p className="mt-1 text-xs text-slate-400">
          by <AuthorChip author={topic.author} nav={nav} /> · #{topic.id} · last post {timeAgo(topic.last_post_at)}
          {topic.last_post_by ? <> by {topic.last_post_by}</> : null}
        </p>
      </div>
      <div className="hidden md:flex shrink-0 gap-5 text-center text-xs text-slate-400">
        <div><p className="text-base font-bold text-slate-100">{fmt(topic.replies)}</p>replies</div>
        <div><p className="text-base font-bold text-slate-100">{fmt(topic.views)}</p>views</div>
      </div>
      <ChevronRight className="shrink-0 text-slate-500" size={18} />
    </Card>
  )
}
function StatCard({ icon: Icon, label, value, sub, accent }) {
  return (
    <Card className="fade-up p-5">
      <div className={cn('mb-3 inline-flex rounded-xl p-2.5', accent || 'bg-primary/10 text-primary')}><Icon size={20} /></div>
      <p className="text-3xl font-extrabold tracking-tight">{value}</p>
      <p className="mt-0.5 text-sm text-slate-400">{label}</p>
      {sub && <p className="mt-1 text-xs text-slate-500">{sub}</p>}
    </Card>
  )
}
function LoadMore({ onClick, loading, done }) {
  if (done) return <p className="py-6 text-center text-sm text-slate-500">End of results</p>
  return <div className="flex justify-center py-6">
    <Button color="primary" variant="flat" isLoading={loading} onPress={onClick}>Load more</Button></div>
}
function usePaged(pathBase, key) {
  const [items, setItems] = useState([])
  const [offset, setOffset] = useState(0)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState(null)
  const [done, setDone] = useState(false)
  const [extra, setExtra] = useState({})
  const load = useCallback(async (off) => {
    setLoading(true); setError(null)
    try {
      const sep = pathBase.includes('?') ? '&' : '?'
      const data = await api(`${pathBase}${sep}limit=30&offset=${off}`)
      const batch = data[key] || []
      setItems((prev) => (off === 0 ? batch : [...prev, ...batch]))
      setExtra(data)
      setDone(batch.length < 30)
      setOffset(off + batch.length)
    } catch (e) { setError(e) } finally { setLoading(false) }
  }, [pathBase, key])
  useEffect(() => { setItems([]); setOffset(0); load(0) }, [load])
  return { items, extra, loading, error, done, more: () => load(offset), reload: () => load(0) }
}

function NativeSelect({ label, value, onChange, options, className }) {
  return (
    <label className={cn('relative block w-full min-w-0', className)}>
      <span className="sr-only">{label}</span>
      <select aria-label={label} value={value} onChange={(e) => onChange(e.target.value)}
        className="h-12 w-full min-w-0 appearance-none truncate rounded-xl border border-white/10 bg-content1 px-3.5 pr-9 text-[15px] text-slate-100 outline-none transition focus:border-primary/60">
        {options.map((o) => <option key={o.value} value={o.value}>{o.label}</option>)}
      </select>
      <ChevronRight size={16} className="pointer-events-none absolute right-3 top-1/2 -translate-y-1/2 rotate-90 text-slate-400" />
    </label>
  )
}

/* ---------- search bar (keyword + ID) ---------- */
function SearchBar({ nav, initial = '', big = false, categories = [] }) {
  const [q, setQ] = useState(initial)
  const [author, setAuthor] = useState('')
  const [category, setCategory] = useState('0')
  const [idType, setIdType] = useState('topic')
  const [idValue, setIdValue] = useState('')
  const submit = () => {
    const p = new URLSearchParams()
    if (q.trim()) p.set('q', q.trim())
    if (author.trim()) p.set('author', author.trim())
    if (category !== '0') p.set('category', category)
    nav(`/search?${p.toString()}`)
  }
  const submitId = () => {
    const id = idValue.trim().replace(/\D/g, '')
    if (id) nav(`/${idType}/${id}`)
  }
  return (
    <Card className={cn('glass p-4 sm:p-5 shadow-glow', big && 'p-5 sm:p-6')}>
      <Tabs aria-label="Search mode" color="primary" variant="underlined"
        classNames={{ tabList: 'w-full gap-2 sm:gap-6', tab: 'flex-1 sm:flex-none px-1 sm:px-3', tabContent: 'whitespace-nowrap text-sm sm:text-base' }}>
        <Tab key="keyword" title={<span className="flex items-center gap-1.5 whitespace-nowrap"><Search size={16} />Keyword<span className="hidden sm:inline"> search</span></span>}>
          <form className="mt-3 flex flex-col gap-3" onSubmit={(e) => { e.preventDefault(); submit() }}>
            <Input size={big ? 'lg' : 'md'} value={q} onValueChange={setQ} autoFocus={big}
              placeholder="Search posts and topic titles… e.g. cloud variables"
              startContent={<Search size={18} className="text-slate-400" />} isClearable onClear={() => setQ('')} />
            <div className="flex flex-col sm:flex-row gap-3">
              <Input value={author} onValueChange={setAuthor} placeholder="Author (exact username)"
                startContent={<User size={16} className="text-slate-400" />} className="w-full min-w-0 sm:max-w-[240px]" />
              <NativeSelect label="Category" value={category} onChange={setCategory} className="sm:max-w-[280px]"
                options={[{ value: '0', label: 'All categories' },
                  ...categories.map((c) => ({ value: String(c.id), label: c.name }))]} />
              <Button color="primary" size={big ? 'lg' : 'md'} type="submit" className="w-full font-semibold sm:ml-auto sm:w-auto" startContent={<Search size={17} />}>Search</Button>
            </div>
          </form>
        </Tab>
        <Tab key="id" title={<span className="flex items-center gap-1.5 whitespace-nowrap"><Hash size={16} /><span className="hidden sm:inline">Forum </span>ID lookup</span>}>
          <form className="mt-3 flex flex-col sm:flex-row gap-3" onSubmit={(e) => { e.preventDefault(); submitId() }}>
            <NativeSelect label="ID type" value={idType} onChange={setIdType} className="sm:max-w-[180px]"
              options={[{ value: 'topic', label: 'Topic ID' }, { value: 'post', label: 'Post ID' },
                { value: 'category', label: 'Category ID' }]} />
            <Input value={idValue} onValueChange={setIdValue} inputMode="numeric" placeholder="e.g. 916244"
              startContent={<Hash size={16} className="text-slate-400" />} />
            <Button color="secondary" type="submit" className="w-full font-semibold sm:w-auto" startContent={<Zap size={17} />}>Look up</Button>
          </form>
          <p className="mt-2 text-xs text-slate-500">Direct lookup by Scratch forum ID — topic, post or category.</p>
        </Tab>
      </Tabs>
    </Card>
  )
}

/* ---------- pages ---------- */
function HomePage({ nav }) {
  const stats = useFetch('/api/stats')
  const cats = useFetch('/api/categories')
  const latest = usePaged('/api/latest', 'posts')
  const trending = useFetch('/api/trending?limit=15')
  const [tab, setTab] = useState('latest')
  const s = stats.data || {}
  const categories = cats.data?.categories || []
  const tabBtn = (key, label, Icon) => (
    <button key={key} onClick={() => setTab(key)} aria-pressed={tab === key}
      className={cn('flex flex-1 items-center justify-center gap-1.5 whitespace-nowrap rounded-full px-2 py-2.5 text-sm font-semibold transition-all duration-200 sm:flex-none sm:px-5',
        tab === key ? 'bg-primary text-[#06101f] shadow-glow' : 'text-slate-300 hover:bg-white/[0.06] hover:text-white')}>
      <Icon size={15} className="shrink-0" />
      <span className="hidden min-[420px]:inline">{label}</span>
      <span className="min-[420px]:hidden">{label.split(' ')[0]}</span>
    </button>
  )
  return (
    <div className="pb-4">
      <section className="hero-bg -mx-4 px-4 pb-10 pt-10 sm:-mx-6 sm:px-6 sm:pt-16 rounded-b-[2rem]">
        <div className="mx-auto max-w-3xl text-center">
          <Chip color="primary" variant="flat" startContent={<Sparkles size={13} />} className="mb-4">No login · public search</Chip>
          <h1 className="text-4xl sm:text-6xl font-extrabold tracking-tight leading-[1.05]">
            Search the <span className="bg-gradient-to-r from-primary to-secondary bg-clip-text text-transparent">Scratch forums</span>
          </h1>
          <p className="mx-auto mt-4 max-w-xl text-slate-400 sm:text-lg">
            Keyword and ID search over indexed Scratch discussion topics and posts — fast, clean, no account needed.
          </p>
        </div>
        <div className="mx-auto mt-8 max-w-3xl">
          <SearchBar nav={nav} big categories={categories} />
        </div>
        <div className="mx-auto mt-8 grid max-w-5xl grid-cols-2 gap-3 lg:grid-cols-4">
          {stats.loading
            ? Array.from({ length: 4 }).map((_, i) => <Skeleton key={i} className="h-[118px]" />)
            : <>
              <StatCard icon={FileText} label="Posts indexed" value={fmt(s.posts)} sub={s.newest_post_at ? `latest ${timeAgo(s.newest_post_at)}` : ''} />
              <StatCard icon={MessageSquare} label="Topics indexed" value={fmt(s.topics)} accent="bg-secondary/10 text-secondary" />
              <StatCard icon={LayoutGrid} label="Categories" value={fmt(s.categories)} accent="bg-success/10 text-success" />
              <StatCard icon={Zap} label="Posts in fast cache" value={fmt(s.cached_posts)} sub={`~${(s.cache_mb ?? 0).toFixed(1)} / ${fmt(s.cache_budget_mb)} MB RAM`} accent="bg-warning/10 text-warning" />
            </>}
        </div>
      </section>

      <section className="mx-auto max-w-5xl py-8">
        <div className="glass sticky top-16 z-30 mb-6 flex gap-1 rounded-full border border-white/10 p-1.5 lg:top-4"
          role="tablist" aria-label="Homepage sections">
          {tabBtn('latest', 'Latest', Clock)}
          {tabBtn('trending', 'Trending topics', Flame)}
          {tabBtn('categories', 'Categories', LayoutGrid)}
          {tabBtn('stats', 'Stats', BarChart3)}
        </div>

        <div key={tab} className="fade-up">
          {tab === 'latest' && <>
            <h2 className="mb-4 text-2xl font-bold">Latest posts</h2>
            {latest.error && <ErrorState error={latest.error} onRetry={latest.reload} />}
            {latest.loading && latest.items.length === 0 && <PostSkeletonList />}
            {!latest.loading && latest.items.length === 0 && !latest.error && (
              <EmptyState icon={Database} title="No posts indexed yet"
                hint="The indexer fills this in automatically as it scrapes." />)}
            <div className="space-y-3">{latest.items.map((p) => <PostCard key={p.id} post={p} nav={nav} />)}</div>
            {latest.items.length > 0 && <LoadMore onClick={latest.more} loading={latest.loading} done={latest.done} />}
          </>}

          {tab === 'trending' && <>
            <h2 className="mb-1 text-2xl font-bold">Trending topics</h2>
            <p className="mb-4 text-sm text-slate-400">Most replied-to and viewed topics in the index.</p>
            {trending.error && <ErrorState error={trending.error} onRetry={trending.reload} />}
            {trending.loading && <PostSkeletonList n={4} />}
            <div className="space-y-3">
              {(trending.data?.topics || []).map((t) => <TopicRow key={t.id} topic={t} nav={nav} />)}
            </div>
            {!trending.loading && (trending.data?.topics || []).length === 0 && !trending.error && (
              <EmptyState icon={Flame} title="No trending topics yet" hint="Topics appear here as the index grows." />)}
          </>}

          {tab === 'categories' && <>
            <div className="mb-4 flex items-end justify-between gap-3">
              <h2 className="text-2xl font-bold">Categories</h2>
              <button className="shrink-0 text-sm text-primary hover:underline" onClick={() => nav('/categories')}>View all →</button>
            </div>
            {cats.loading && <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
              {Array.from({ length: 6 }).map((_, i) => <Skeleton key={i} className="h-32" />)}</div>}
            <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
              {categories.slice(0, 12).map((c) => (
                <button key={c.id} onClick={() => nav(`/category/${c.id}`)} className="min-w-0 text-left">
                  <Card className="h-full p-5 transition hover:border-primary/50 hover:shadow-glow">
                    <div className="flex items-start justify-between gap-2">
                      <p className="min-w-0 break-words font-bold">{c.name}</p><Badge>#{c.id}</Badge>
                    </div>
                    <p className="mt-1 line-clamp-2 min-h-[40px] text-sm text-slate-400">{c.description || ' '}</p>
                    <p className="mt-3 text-xs text-slate-500">{fmt(c.topic_count)} topics · {fmt(c.post_count)} posts
                      {c.last_post_at ? <> · last post {timeAgo(c.last_post_at)}</> : null}</p>
                  </Card>
                </button>
              ))}
            </div>
          </>}

          {tab === 'stats' && <>
            <h2 className="mb-4 text-2xl font-bold">Index stats</h2>
            <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
              <StatCard icon={FileText} label="Posts indexed" value={fmt(s.posts)} />
              <StatCard icon={MessageSquare} label="Topics indexed" value={fmt(s.topics)} accent="bg-secondary/10 text-secondary" />
              <StatCard icon={User} label="Authors seen" value={fmt(s.authors)} accent="bg-success/10 text-success" />
              <StatCard icon={Code2} label="Posts with BBCode" value={fmt(s.posts_with_bbcode)} accent="bg-warning/10 text-warning" />
            </div>
            <Card className="mt-3 space-y-2 p-5 text-sm">
              <p className="text-slate-400">Newest post: <b className="text-slate-100">{s.newest_post_at || '—'}</b> ({timeAgo(s.newest_post_at)})</p>
              <p className="text-slate-400">Oldest post: <b className="text-slate-100">{s.oldest_post_at || '—'}</b></p>
              <p className="text-slate-400">Fast cache: <b className="text-slate-100">{fmt(s.cached_posts)}</b> posts · ~{(s.cache_mb ?? 0).toFixed(1)} / {fmt(s.cache_budget_mb)} MB (no count cap)</p>
              {s.lifecycle && <p className="text-slate-400">Indexer: <b className="text-slate-100">{s.lifecycle.running ? s.lifecycle.phase : 'idle'}</b>
                {s.lifecycle.next_run_at ? <> · next reindex {s.lifecycle.next_run_at} UTC</> : null}</p>}
              <button className="pt-1 font-medium text-primary hover:underline" onClick={() => nav('/stats')}>Full stats page →</button>
            </Card>
          </>}
        </div>
      </section>
    </div>
  )
}

function SearchPage({ nav, params }) {
  const q = params.get('q') || '', author = params.get('author') || '', category = params.get('category') || '0'
  const cats = useFetch('/api/categories')
  const path = `/api/search?q=${encodeURIComponent(q)}&author=${encodeURIComponent(author)}&category=${category}`
  const results = usePaged(path, 'posts')
  const topics = results.extra?.topics || []
  return (
    <div className="mx-auto max-w-5xl py-8">
      <h1 className="mb-4 text-3xl font-extrabold">Search</h1>
      <SearchBar nav={nav} initial={q} categories={cats.data?.categories || []} />
      {(q || author) && <p className="mt-5 text-sm text-slate-400">
        Results {q && <>for <b className="text-slate-100">“{q}”</b></>} {author && <>by <b className="text-slate-100">{author}</b></>}
      </p>}
      {results.error && <div className="mt-5"><ErrorState error={results.error} onRetry={results.reload} /></div>}
      {topics.length > 0 && <>
        <h2 className="mb-3 mt-8 text-xl font-bold">Matching topics</h2>
        <div className="space-y-3">{topics.map((t) => <TopicRow key={t.id} topic={t} q={q} nav={nav} />)}</div>
      </>}
      <h2 className="mb-3 mt-8 text-xl font-bold">Posts</h2>
      {results.loading && results.items.length === 0 && <PostSkeletonList />}
      {!results.loading && results.items.length === 0 && !results.error && (
        <EmptyState icon={Search} title="No matching posts"
          hint="Try fewer keywords, check the author spelling, or clear the category filter. Older posts appear as the backfill progresses." />)}
      <div className="space-y-3">{results.items.map((p) => <PostCard key={p.id} post={p} q={q} nav={nav} />)}</div>
      {results.items.length > 0 && <LoadMore onClick={results.more} loading={results.loading} done={results.done} />}
    </div>
  )
}

function CategoriesPage({ nav }) {
  const { data, error, loading, reload } = useFetch('/api/categories')
  const groups = useMemo(() => {
    const g = {}
    for (const c of data?.categories || []) (g[c.group_name || 'Forums'] ||= []).push(c)
    return g
  }, [data])
  return (
    <div className="mx-auto max-w-6xl py-8">
      <h1 className="text-3xl font-extrabold">Categories</h1>
      <p className="mt-1 text-slate-400">Every Scratch forum category in the index.</p>
      {error && <div className="mt-6"><ErrorState error={error} onRetry={reload} /></div>}
      {loading && <div className="mt-6 grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
        {Array.from({ length: 9 }).map((_, i) => <Skeleton key={i} className="h-32" />)}</div>}
      {Object.entries(groups).map(([group, cats]) => (
        <section key={group} className="mt-8">
          <h2 className="mb-3 text-lg font-bold text-slate-300">{group}</h2>
          <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
            {cats.map((c) => (
              <button key={c.id} onClick={() => nav(`/category/${c.id}`)} className="text-left">
                <Card className="fade-up h-full p-5 transition hover:border-primary/50 hover:shadow-glow">
                  <div className="flex items-start justify-between gap-2">
                    <p className="font-bold">{c.name}</p><Badge>#{c.id}</Badge>
                  </div>
                  <p className="mt-1 line-clamp-2 min-h-[40px] text-sm text-slate-400">{c.description || ' '}</p>
                  <p className="mt-3 text-xs text-slate-500">{fmt(c.topic_count)} topics · {fmt(c.post_count)} posts on Scratch
                    {c.last_post_at ? <> · last post {timeAgo(c.last_post_at)}</> : null}</p>
                </Card>
              </button>
            ))}
          </div>
        </section>
      ))}
      {!loading && !error && (data?.categories || []).length === 0 && (
        <div className="mt-6"><EmptyState icon={LayoutGrid} title="No categories indexed yet" hint="Run the scraper first." /></div>)}
    </div>
  )
}

function CategoryPage({ nav, id }) {
  const head = useFetch(`/api/category/${id}?limit=1`)
  const topics = usePaged(`/api/category/${id}`, 'topics')
  const cat = head.data?.category
  if (head.error) return <div className="mx-auto max-w-4xl py-10"><ErrorState error={head.error} onRetry={head.reload} /></div>
  return (
    <div className="mx-auto max-w-5xl py-8">
      <button className="text-sm text-primary hover:underline" onClick={() => nav('/categories')}>← Categories</button>
      {head.loading ? <Skeleton className="mt-4 h-24" /> : cat && <>
        <h1 className="mt-2 text-3xl font-extrabold">{cat.name} <span className="text-lg text-slate-500">#{cat.id}</span></h1>
        <p className="mt-1 text-slate-400">{cat.description}</p>
        <p className="mt-2 text-sm text-slate-500">{fmt(topics.extra?.total_topics)} topics indexed here · {fmt(cat.topic_count)} on Scratch ·{' '}
          <a className="text-primary hover:underline" href={scratchCategory(id)} target="_blank" rel="noreferrer">open on Scratch ↗</a></p>
      </>}
      <div className="mt-6 space-y-3">
        {topics.loading && topics.items.length === 0 && <PostSkeletonList n={4} />}
        {topics.items.map((t) => <TopicRow key={t.id} topic={{ ...t, category_name: cat?.name }} nav={nav} />)}
      </div>
      {!topics.loading && topics.items.length === 0 && (
        <EmptyState icon={MessageSquare} title="No topics indexed in this category yet" hint="The latest scrape or backfill will fill this in." />)}
      {topics.items.length > 0 && <LoadMore onClick={topics.more} loading={topics.loading} done={topics.done} />}
    </div>
  )
}

function TopicPage({ nav, id }) {
  const head = useFetch(`/api/topic/${id}?limit=1`)
  const posts = usePaged(`/api/topic/${id}`, 'posts')
  const topic = head.data?.topic
  if (head.error) return <div className="mx-auto max-w-4xl py-10"><ErrorState error={head.error} onRetry={head.reload} /></div>
  return (
    <div className="mx-auto max-w-4xl py-8">
      <button className="text-sm text-primary hover:underline" onClick={() => nav(-1 === 0 ? '/' : '/categories')}>← Browse</button>
      {head.loading ? <Skeleton className="mt-4 h-24" /> : <>
        <div className="mt-2 flex flex-wrap items-center gap-2">
          {topic?.category_name && <Badge>{topic.category_name}</Badge>}
          {topic?.sticky ? <Chip size="sm" color="warning" variant="flat">Sticky</Chip> : null}
          {topic?.closed ? <Chip size="sm" variant="flat">Closed</Chip> : null}
        </div>
        <h1 className="mt-2 text-3xl font-extrabold leading-tight">{topic?.title || `Topic ${id}`}</h1>
        <p className="mt-2 text-sm text-slate-400">
          {topic?.author && <>by <AuthorChip author={topic.author} nav={nav} /> · </>}
          #{id} · {fmt(posts.extra?.total_posts)} posts indexed · {fmt(topic?.replies)} replies on Scratch ·{' '}
          <a className="text-primary hover:underline" href={scratchTopic(id)} target="_blank" rel="noreferrer">open on Scratch ↗</a>
        </p>
      </>}
      <Divider className="my-6" />
      <div className="space-y-3">
        {posts.loading && posts.items.length === 0 && <PostSkeletonList n={4} />}
        {posts.items.map((p) => <PostCard key={p.id} post={p} nav={nav} full />)}
      </div>
      {!posts.loading && posts.items.length === 0 && (
        <EmptyState icon={MessageSquare} title="No posts from this topic indexed yet" hint="It exists in the index, but its posts have not been scraped yet." />)}
      {posts.items.length > 0 && <LoadMore onClick={posts.more} loading={posts.loading} done={posts.done} />}
    </div>
  )
}

function PostPage({ nav, id }) {
  const { data, error, loading, reload } = useFetch(`/api/post/${id}`)
  return (
    <div className="mx-auto max-w-4xl py-8">
      <h1 className="mb-4 text-3xl font-extrabold">Post <span className="text-slate-500">#{id}</span></h1>
      {loading && <PostSkeletonList n={1} />}
      {error && <ErrorState error={error} onRetry={reload} />}
      {data?.post && <>
        <PostCard post={data.post} nav={nav} full />
        <div className="mt-4 flex flex-wrap gap-3">
          <Button color="primary" variant="flat" onPress={() => nav(`/topic/${data.post.topic_id}`)}>View full topic</Button>
          <Button as="a" href={scratchPost(id)} target="_blank" rel="noreferrer" variant="flat" endContent={<ExternalLink size={15} />}>Original on Scratch</Button>
          {data.post.author && <Button as="a" href={scratchUser(data.post.author)} target="_blank" rel="noreferrer" variant="flat">Author profile</Button>}
        </div>
      </>}
    </div>
  )
}

function StatsPage({ nav }) {
  const { data, error, loading, reload } = useFetch('/api/stats')
  const s = data || {}
  const cachePct = s.cache_budget_mb ? Math.min(100, ((s.cache_mb || 0) / s.cache_budget_mb) * 100) : 0
  return (
    <div className="mx-auto max-w-6xl py-8">
      <h1 className="text-3xl font-extrabold">Index stats</h1>
      <p className="mt-1 text-slate-400">Public statistics for the Scratch Forum Index.</p>
      {error && <div className="mt-6"><ErrorState error={error} onRetry={reload} /></div>}
      {loading ? <div className="mt-6 grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
        {Array.from({ length: 8 }).map((_, i) => <Skeleton key={i} className="h-[118px]" />)}</div>
        : <>
          <div className="mt-6 grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
            <StatCard icon={FileText} label="Posts indexed" value={fmt(s.posts)} />
            <StatCard icon={MessageSquare} label="Topics indexed" value={fmt(s.topics)} accent="bg-secondary/10 text-secondary" />
            <StatCard icon={LayoutGrid} label="Categories" value={fmt(s.categories)} accent="bg-success/10 text-success" />
            <StatCard icon={User} label="Authors seen" value={fmt(s.authors)} accent="bg-warning/10 text-warning" />
          </div>
          <div className="mt-3 grid gap-3 lg:grid-cols-2">
            <Card className="p-5">
              <p className="mb-3 font-bold">Latest-posts cache</p>
              <Progress aria-label="Cache fill" value={cachePct} color="primary" className="mb-2" />
              <p className="text-sm text-slate-400">{fmt(s.cached_posts)} posts · ~{(s.cache_mb ?? 0).toFixed(1)} / {fmt(s.cache_budget_mb)} MB in memory (byte budget only, no post-count cap)</p>
            </Card>
            <Card className="space-y-2 p-5 text-sm">
              <p className="font-bold">Coverage</p>
              <p className="text-slate-400">Newest post: <b className="text-slate-100">{s.newest_post_at || '—'}</b> ({timeAgo(s.newest_post_at)})</p>
              <p className="text-slate-400">Oldest post: <b className="text-slate-100">{s.oldest_post_at || '—'}</b></p>
              <p className="text-slate-400">Database backend: <b className="text-slate-100">{String(s.backend || '').split(':')[0]}</b></p>
              {s.last_run && <p className="text-slate-400">Last scrape: {s.last_run.mode} · {s.last_run.finished_at} · {fmt(s.last_run.posts)} posts · {fmt(s.last_run.errors)} errors</p>}
              {s.lifecycle && <p className="text-slate-400">Indexer: <b className="text-slate-100">{s.lifecycle.running ? s.lifecycle.phase : 'idle'}</b>
                {s.lifecycle.next_run_at ? <> · next reindex {s.lifecycle.next_run_at} UTC</> : null}</p>}
              <p className="text-slate-500 text-xs">Everything on this site is served from the in-memory cache or the database — never fetched live from Scratch.</p>
            </Card>
          </div>
        </>}
    </div>
  )
}

/* ---------- admin ---------- */
async function adminApi(path, token, body) {
  const r = await fetch(path, {
    method: body ? 'POST' : 'GET',
    headers: { 'Content-Type': 'application/json', ...(token ? { Authorization: `Bearer ${token}` } : {}) },
    body: body ? JSON.stringify(body) : undefined,
  })
  const data = await r.json().catch(() => ({}))
  if (!r.ok) throw new Error(data.error || `Request failed (${r.status})`)
  return data
}
function AdminPage() {
  const [token, setToken] = useState(() => sessionStorage.getItem('sfi_admin_token') || '')
  const [password, setPassword] = useState('')
  const [stats, setStats] = useState(null)
  const [error, setError] = useState('')
  const [busy, setBusy] = useState('')
  const [notice, setNotice] = useState('')
  const [rpsDraft, setRpsDraft] = useState(null)  // slider value while dragging
  const [rpsInput, setRpsInput] = useState('')    // typed value (reliable on mobile)
  const loadSeq = useRef(0)
  const load = useCallback(async (tok = token) => {
    if (!tok) return
    const seq = ++loadSeq.current
    try {
      const data = await adminApi('/api/admin/stats', tok)
      // Ignore stale polls: a slow 5s refresh started before an edit
      // must not overwrite the newer stats (that made edits look
      // like they snapped back / never applied).
      if (seq !== loadSeq.current) return
      setStats(data); setError('')
    }
    catch (e) { if (seq === loadSeq.current) { setError(e.message); if (/unauthorised/i.test(e.message)) { setToken(''); sessionStorage.removeItem('sfi_admin_token') } } }
  }, [token])
  useEffect(() => { load() }, [load])
  useEffect(() => {
    if (!token) return
    const t = setInterval(() => load(), 5000)
    return () => clearInterval(t)
  }, [token, load])
  const login = async (e) => {
    e.preventDefault(); setBusy('login'); setError('')
    try {
      const d = await adminApi('/api/admin/login', '', { password })
      sessionStorage.setItem('sfi_admin_token', d.token); setToken(d.token); setPassword('')
    } catch (err) { setError(err.message) } finally { setBusy('') }
  }
  const act = async (label, fn) => {
    setBusy(label); setNotice(''); setError('')
    try { const d = await fn(); setNotice(JSON.stringify(d)); await load() }
    catch (err) { setError(err.message) } finally { setBusy('') }
  }
  // Req/s edit: slider release, typed value + Apply, or preset button
  // all land here. Optimistically show the new effective rate at
  // once, then confirm with the server's response (which carries
  // the effective + persisted state).
  const applyRps = async (value) => {
    const v = Math.max(0.2, Math.min(100, Number(value)))
    if (!Number.isFinite(v)) { setError('Enter a number between 0.2 and 100'); return }
    setRpsDraft(null); setRpsInput('')
    setStats((s) => (s ? { ...s, rps: v, rps_configured: v } : s))
    await act('rps', async () => {
      const d = await adminApi('/api/admin/config', token, { rps: v })
      setStats((s) => (s ? { ...s, ...d } : s))
      return d
    })
  }
  if (!token) return (
    <div className="mx-auto max-w-md py-16">
      <Card className="glass p-8 shadow-glow">
        <div className="mb-4 inline-flex rounded-2xl bg-primary/10 p-3 text-primary"><ShieldCheck size={26} /></div>
        <h1 className="text-2xl font-extrabold">Admin panel</h1>
        <p className="mt-1 text-sm text-slate-400">Password-protected. Set <code>ADMIN_PASSWORD</code> in the server environment.</p>
        <form onSubmit={login} className="mt-6 space-y-4">
          <Input type="password" label="Admin password" value={password} onValueChange={setPassword} autoFocus required />
          {error && <p className="text-sm text-danger">{error}</p>}
          <Button color="primary" type="submit" fullWidth isLoading={busy === 'login'} className="font-semibold">Log in</Button>
        </form>
      </Card>
    </div>
  )
  const s = stats || {}
  return (
    <div className="mx-auto max-w-6xl py-8">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <h1 className="flex items-center gap-2 text-3xl font-extrabold"><ShieldCheck className="text-primary" /> Admin</h1>
        <div className="flex gap-2">
          <Button variant="flat" startContent={<RefreshCw size={15} />} onPress={() => load()}>Refresh</Button>
          <Button variant="flat" color="danger" startContent={<LogOut size={15} />}
            onPress={() => { setToken(''); sessionStorage.removeItem('sfi_admin_token') }}>Log out</Button>
        </div>
      </div>
      {error && <p className="mt-4 text-sm text-danger">{error}</p>}
      {notice && <p className="mt-4 break-all text-sm text-success">{notice}</p>}
      {!stats ? <div className="mt-6 flex justify-center py-16"><Spinner size="lg" /></div> : <>
        <div className="mt-6 grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
          <StatCard icon={FileText} label="Posts indexed" value={fmt(s.posts)} sub={`newest ${timeAgo(s.newest_post_at)}`} />
          <StatCard icon={MessageSquare} label="Topics / categories" value={`${fmt(s.topics)} / ${fmt(s.categories)}`} accent="bg-secondary/10 text-secondary" />
          <StatCard icon={Zap} label="Cache" value={`${fmt(s.cached_posts)} posts`}
            sub={`~${(s.cache_mb ?? 0).toFixed(1)} / ${fmt(s.cache_budget_mb)} MB · refreshed ${s.cache_refreshed_at || '—'}`} accent="bg-warning/10 text-warning" />
          <StatCard icon={Database} label="DB backend" value={String(s.backend || '').split(':')[0]}
            sub={`${fmt(s.authors)} authors · oldest ${s.oldest_post_at || '—'}`} accent="bg-success/10 text-success" />
        </div>
        <div className="mt-3 grid gap-3 lg:grid-cols-2">
          <Card className="p-6">
            <h2 className="flex items-center gap-2 font-bold"><Gauge size={18} className="text-primary" /> Scraper rate</h2>
            <p className="mt-1 text-sm text-slate-400">Requests per second (default 50, cap 100). Applies immediately to the running scraper and is saved across restarts.</p>
            <div className="mt-5 flex items-center gap-4">
              <Slider aria-label="Requests per second" minValue={0.2} maxValue={100} step={0.2}
                value={rpsDraft ?? s.rps ?? 50} className="flex-1"
                onChange={(v) => setRpsDraft(Array.isArray(v) ? v[0] : v)}
                onChangeEnd={(v) => applyRps(Array.isArray(v) ? v[0] : v)} />
              <Chip color="primary" variant="flat" size="lg">{Number(rpsDraft ?? s.rps ?? 50).toFixed(1)} req/s</Chip>
            </div>
            <form className="mt-4 flex flex-wrap items-center gap-2"
              onSubmit={(e) => { e.preventDefault(); applyRps(rpsInput === '' ? s.rps : rpsInput) }}>
              <Input aria-label="Requests per second value" type="number" inputMode="decimal"
                min={0.2} max={100} step={0.2} className="w-36"
                placeholder={Number(s.rps ?? 50).toFixed(1)}
                value={rpsInput} onValueChange={setRpsInput} />
              <Button color="primary" type="submit" isLoading={busy === 'rps'} className="font-semibold">Apply req/s</Button>
              {[5, 10, 25, 50, 100].map((v) => (
                <Button key={v} variant="flat" isDisabled={busy === 'rps'}
                  onPress={() => applyRps(v)}>{v} req/s</Button>
              ))}
            </form>
            <div className="mt-3 flex flex-wrap gap-2 text-xs text-slate-400">
              <p className="w-full text-xs text-warning-500">Above 50 req/s Scratch may rate-limit (429) — backoff still protects, but measured rate may drop.</p>
              <Chip size="sm" variant="flat">effective {Number(s.rps ?? 50).toFixed(1)} req/s{s.rps_source ? ` (${s.rps_source === 'admin' ? 'admin setting' : 'default'})` : ''}</Chip>
              <Chip size="sm" color={s.scraping ? 'success' : 'default'} variant="flat">
                measured {Number(s.rps_measured ?? 0).toFixed(1)} req/s (10s)</Chip>
              <Chip size="sm" variant="flat">measured {Number(s.rps_measured_60s ?? 0).toFixed(1)} req/s (60s)</Chip>
              <Chip size="sm" variant="flat">{fmt(s.rps_total_requests)} requests this run</Chip>
              <Chip size="sm" color="primary" variant="flat">
                CPU {Math.round((s.cpu_fraction ?? 1) * 100)}% ({s.cpu_mode || s.scraper_mode || 'backfill'}) of {s.cpu_cores ?? '?'} cores
                {s.scrape_multiprocess ? ` · ${s.scrape_processes} processes × ${s.scrape_threads_per_process} threads` : ' · single-process'}
                {` · backfill ${Math.round((s.cpu_fraction_backfill ?? 1) * 100)}% → after ${Math.round((s.cpu_fraction_after_backfill ?? 0.7) * 100)}%`}
                {s.lifecycle?.retry_attempt ? ` · retry ${s.lifecycle.retry_attempt}` : ''}
              </Chip>
            </div>
            <Divider className="my-5" />
            <h2 className="flex items-center gap-2 font-bold"><Layers size={18} className="text-primary" /> Scraper controls</h2>
            <p className="mt-1 text-sm text-slate-400">
              Status: {s.scraping ? <Chip size="sm" color="success" variant="flat">running {s.scraper_mode} since {s.scraper_started_at}</Chip>
                : <Chip size="sm" variant="flat">idle</Chip>}
              {s.scrape_interval_minutes ? ` · auto every ${s.scrape_interval_minutes} min` : ''}
            </p>
            <p className="mt-2 text-sm text-slate-400">
              Lifecycle: <Chip size="sm" color={s.lifecycle?.running ? 'success' : 'default'} variant="flat">
                {s.lifecycle?.running ? s.lifecycle.phase : 'off'}</Chip>
              {s.lifecycle?.progress ? ` · backfill ${s.lifecycle.progress.categories_done}/${s.lifecycle.progress.categories_total} categories (${s.lifecycle.progress.percent}%) · ${fmt(s.lifecycle.progress.posts_indexed)} posts` : ''}
              {s.lifecycle?.next_run_at ? ` · next reindex ${s.lifecycle.next_run_at} UTC` : ''}
              {s.lifecycle?.cycles ? ` · ${s.lifecycle.cycles} reindex cycle(s)` : ''}
              {s.lifecycle?.last_error ? <span className="text-danger"> · {s.lifecycle.last_error}</span> : null}
              <span className="block text-xs text-slate-500 mt-1">Backfill everything → wait {s.reindex_interval_minutes || 30} min → reindex from the newest end for new topics/posts → loop.</span>
            </p>
            <div className="mt-4 flex flex-wrap gap-2">
              <Button color="primary" startContent={<Play size={15} />} isLoading={busy === 'latest'} isDisabled={s.scraping}
                onPress={() => act('latest', () => adminApi('/api/admin/scraper', token, { action: 'start_latest' }))}>Start latest</Button>
              <Button color="secondary" startContent={<Play size={15} />} isLoading={busy === 'backfill'} isDisabled={s.scraping}
                onPress={() => act('backfill', () => adminApi('/api/admin/scraper', token, { action: 'start_backfill' }))}>Start backfill</Button>
              <Button color="warning" variant="flat" startContent={<Pause size={15} />} isLoading={busy === 'pause'} isDisabled={!s.scraping}
                onPress={() => act('pause', () => adminApi('/api/admin/scraper', token, { action: 'pause' }))}>Pause</Button>
              <Button color="success" variant="flat" startContent={<RefreshCcw size={15} />} isLoading={busy === 'lifecycle'}
                isDisabled={s.lifecycle?.running}
                onPress={() => act('lifecycle', () => adminApi('/api/admin/scraper', token, { action: 'start_lifecycle' }))}>Start lifecycle</Button>
              <Button color="danger" variant="flat" startContent={<X size={15} />} isLoading={busy === 'stop-lifecycle'}
                isDisabled={!s.lifecycle?.running}
                onPress={() => act('stop-lifecycle', () => adminApi('/api/admin/scraper', token, { action: 'stop_lifecycle' }))}>Stop lifecycle</Button>
              <Button variant="flat" startContent={<RefreshCcw size={15} />} isLoading={busy === 'reindex'} isDisabled={s.scraping}
                onPress={() => act('reindex', () => adminApi('/api/admin/scraper', token, { action: 'start_reindex' }))}>Reindex now</Button>
              <Button variant="flat" startContent={<RefreshCw size={15} />} isLoading={busy === 'cache'}
                onPress={() => act('cache', () => adminApi('/api/admin/cache/refresh', token, {}))}>Refresh cache</Button>
            </div>
            <Divider className="my-5" />
            <h2 className="flex items-center gap-2 font-bold"><Database size={18} className="text-primary" /> Database write buffer</h2>
            <p className="mt-1 text-sm text-slate-400">
              Scraped posts/topics/categories buffer in memory and flush async to Turso every
              {fmt(Math.round((s.db_buffer?.flush_seconds ?? 600) / 60))} minutes in
              {fmt(s.db_buffer?.flush_slice_rows ?? 2000)}-row slices (early at the 100 MB buffer cap, no row cap,
              {fmt(s.db_buffer?.write_concurrency)} write pipelines, {fmt(s.db_buffer?.write_pipeline_timeout_seconds)}s chunk timeout).
              Fetchers never wait on flushing. The cache/UI updates immediately.
            </p>
            <div className="mt-3 flex flex-wrap gap-2 text-xs text-slate-400">
              <Chip size="sm" color={s.db_buffer?.buffered_total ? 'warning' : 'success'} variant="flat">
                {fmt(s.db_buffer?.buffered_total)} buffered
                ({fmt(s.db_buffer?.buffered_posts)} posts · {fmt(s.db_buffer?.buffered_topics)} topics · {fmt(s.db_buffer?.buffered_categories)} categories · {fmt(s.db_buffer?.buffered_states)} checkpoints)
              </Chip>
              <Chip size="sm" variant="flat">~{((s.db_buffer?.buffer_approx_bytes || 0) / 1e6).toFixed(1)} MB / {fmt((s.db_buffer?.buffer_max_bytes || 0) / 1e6)} MB cap</Chip>
              <Chip size="sm" variant="flat">last flush {s.db_buffer?.last_flush_at || '—'}{s.db_buffer?.last_flush_reason ? ` (${s.db_buffer.last_flush_reason}, ${fmt(s.db_buffer.last_flush_rows)} rows)` : ''}</Chip>
              <Chip size="sm" variant="flat">next flush {s.db_buffer?.next_flush_at || '—'} UTC{s.db_buffer?.seconds_until_flush != null ? ` (in ${Math.ceil(s.db_buffer.seconds_until_flush)}s)` : ''}</Chip>
              <Chip size="sm" variant="flat">{fmt(s.db_buffer?.flush_count)} flushes · {fmt(s.db_buffer?.flushed_rows_total)} rows written</Chip>
              {s.db_buffer?.flushing && <Chip size="sm" color="primary" variant="flat">
                flushing {fmt(s.db_buffer?.flush_progress?.committed_rows)}/{fmt(s.db_buffer?.flush_progress?.attempted_rows)} rows
                ({s.db_buffer?.flush_progress?.percent ?? 0}%, {s.db_buffer?.flush_progress?.elapsed_seconds ?? 0}s
                {s.db_buffer?.flush_progress?.reason ? `, ${s.db_buffer.flush_progress.reason}` : ''})</Chip>}
              {!!s.db_buffer?.flush_queued_requests && <Chip size="sm" variant="flat">{fmt(s.db_buffer.flush_queued_requests)} flush queued</Chip>}
              {s.db_buffer?.last_flush_error && <Chip size="sm" color="danger" variant="flat">last error: {s.db_buffer.last_flush_error}</Chip>}
              {!!s.turso_rollover?.total_accounts && <Chip size="sm" color={s.turso_rollover.enabled ? 'primary' : 'default'} variant="flat">
                Turso account {fmt(s.turso_rollover.active_account)}/{fmt(s.turso_rollover.total_accounts)}
                {s.turso_rollover.enabled ? ' · rollover on' : ' · rollover off'}</Chip>}
              {s.turso_rollover?.switch_reason && <Chip size="sm" color="warning" variant="flat">
                switched{s.turso_rollover.switched_at ? ` ${s.turso_rollover.switched_at} UTC` : ''}: {s.turso_rollover.switch_reason}</Chip>}
              {s.turso_rollover?.last_switch_error && <Chip size="sm" color="danger" variant="flat">
                rollover failed: {s.turso_rollover.last_switch_error}</Chip>}
              {(s.posts_count?.per_account || s.posts_per_account || []).map((a) => (
                <Chip key={a.account} size="sm" color={a.stale ? 'warning' : 'default'} variant="flat">
                  account {fmt(a.account)}: {fmt(a.posts)} posts{a.active ? ' · active' : ''}{a.stale ? ' · stale' : ''}
                </Chip>))}
              {s.posts_count?.updated_at && <Chip size="sm" variant="flat">
                posts count {fmt(s.posts_count.total)} across {fmt(s.posts_count.accounts)} account(s) · updated {s.posts_count.updated_at} UTC · every {fmt(s.posts_count.refresh_seconds)}s{s.posts_count.stale ? ' · stale' : ''}
              </Chip>}
              {s.posts_count?.error && <Chip size="sm" color="danger" variant="flat">
                posts count error: {s.posts_count.error}</Chip>}
              {Object.entries(s.posts_count?.by_category || {}).sort((a,b)=>b[1]-a[1]).map(([cat,n]) => (
                <Chip key={cat} size="sm" variant="flat">
                  category {cat}: {fmt(n)} posts{cat === 'uncategorised' && s.posts_count?.seeded ? ' (seeded)' : ''}
                </Chip>))}
              {s.posts_count?.seeded && <Chip size="sm" color="warning" variant="flat">
                counter seeded from last known total</Chip>}
            </div>
            {s.db_buffer?.flushing && (
              <div className="mt-3 h-2 w-full overflow-hidden rounded bg-slate-800" role="progressbar"
                aria-valuenow={s.db_buffer?.flush_progress?.percent ?? 0} aria-valuemin={0} aria-valuemax={100}>
                <div className="h-full bg-primary transition-all" style={{ width: `${Math.min(100, s.db_buffer?.flush_progress?.percent ?? 0)}%` }} />
              </div>)}
            <div className="mt-4">
              <Button color="primary" variant="flat" startContent={<Database size={15} />} isLoading={busy === 'flush'}
                isDisabled={!s.db_buffer?.buffered_total}
                onPress={() => act('flush', () => adminApi('/api/admin/flush', token, {}))}>Flush now</Button>
              <Button color="default" variant="flat" className="ml-2"
                onPress={() => act('recount', () => adminApi('/api/admin/recount', token, {}))}>Recount (COUNT)</Button>
            </div>
          </Card>
          <Card className="p-6">
            <h2 className="font-bold">Recent scrape runs</h2>
            <div className="scrollbar-thin mt-3 max-h-72 space-y-2 overflow-auto pr-1">
              {(s.recent_runs || []).map((r) => (
                <div key={r.id} className="flex flex-wrap justify-between gap-2 rounded-xl bg-white/[0.04] px-3 py-2 text-sm">
                  <span><b>{r.mode}</b> · {r.finished_at || 'running…'}</span>
                  <span className="text-slate-400">{fmt(r.pages)} pages · {fmt(r.topics)} topics · {fmt(r.posts)} posts · {fmt(r.errors)} errors</span>
                </div>
              ))}
              {(s.recent_runs || []).length === 0 && <p className="text-sm text-slate-500">No runs recorded yet.</p>}
            </div>
            {s.state && Object.keys(s.state).length > 0 && <>
              <Divider className="my-4" />
              <h3 className="text-sm font-bold text-slate-300">Scrape state</h3>
              <div className="mt-2 space-y-1 text-xs text-slate-400">
                {Object.entries(s.state).slice(0, 12).map(([k, v]) => <p key={k} className="break-all"><code>{k}</code> = {String(v)}</p>)}
              </div>
            </>}
          </Card>
        </div>
      </>}
    </div>
  )
}

/* ---------- shell with opening sidebar ---------- */
function Sidebar({ path, nav, collapsed, onToggle, mobileOpen, onCloseMobile }) {
  const links = [
    ['/', 'Home', Home], ['/search', 'Search', Search],
    ['/categories', 'Categories', LayoutGrid], ['/topics', 'Topics', ListTree],
    ['/stats', 'Stats', BarChart3],
  ]
  const active = (to) => to === '/' ? path === '/'
    : path === to || path.startsWith(to + '/')
      || (to === '/categories' && path.startsWith('/category/'))
      || (to === '/topics' && path.startsWith('/topic/'))
  const body = (
    <div className="flex h-full flex-col">
      <div className={cn('flex items-center gap-2 px-3 py-4', collapsed && 'lg:justify-center lg:px-0')}>
        <button onClick={() => { nav('/'); onCloseMobile() }} className="flex items-center gap-2.5 min-w-0">
          <span className="flex h-9 w-9 shrink-0 items-center justify-center rounded-xl bg-primary text-[#06101f]"><Search size={19} strokeWidth={2.6} /></span>
          <span className={cn('text-left leading-tight', collapsed && 'lg:hidden')}>
            <span className="block font-extrabold tracking-tight">Scratch Forum Index</span>
            <span className="block text-[11px] text-slate-400">cache + database only · no login</span>
          </span>
        </button>
        <button aria-label="Close menu" onClick={onCloseMobile}
          className="ml-auto rounded-lg p-1.5 text-slate-400 hover:bg-white/10 lg:hidden"><X size={18} /></button>
      </div>
      <nav className="flex-1 space-y-1 overflow-y-auto px-2 pb-3">
        {links.map(([to, label, Icon]) => (
          <button key={to} title={label}
            onClick={() => { nav(to); onCloseMobile() }}
            className={cn('flex w-full items-center gap-3 rounded-xl px-3 py-2.5 text-sm font-medium transition',
              collapsed && 'lg:justify-center lg:px-0',
              active(to) ? 'bg-primary/15 text-primary' : 'text-slate-300 hover:bg-white/[0.06] hover:text-white')}>
            <Icon size={18} className="shrink-0" />
            <span className={cn(collapsed && 'lg:hidden')}>{label}</span>
            {active(to) && <ChevronRight size={15} className={cn('ml-auto', collapsed && 'lg:hidden')} />}
          </button>
        ))}
      </nav>
      <div className="border-t border-white/10 p-3">
        <p className={cn('mb-2 px-1 text-[11px] leading-relaxed text-slate-500', collapsed && 'lg:hidden')}>
          Indexed from the public Scratch forums. Pages serve cache/database only — never live Scratch data.</p>
        <button onClick={onToggle} title={collapsed ? 'Expand sidebar' : 'Collapse sidebar'}
          className={cn('hidden w-full items-center gap-3 rounded-xl px-3 py-2 text-sm text-slate-400 hover:bg-white/[0.06] hover:text-white lg:flex',
            collapsed && 'justify-center px-0')}>
          {collapsed ? <PanelLeftOpen size={18} /> : <><PanelLeftClose size={18} /><span>Collapse</span></>}
        </button>
      </div>
    </div>
  )
  return (<>
    {/* desktop: collapsible rail */}
    <aside className={cn('glass sticky top-0 hidden h-screen shrink-0 border-r border-white/10 transition-[width] duration-200 lg:block',
      collapsed ? 'w-[68px]' : 'w-64')}>{body}</aside>
    {/* mobile: slide-over drawer */}
    <div className={cn('fixed inset-0 z-50 lg:hidden', mobileOpen ? '' : 'pointer-events-none')}>
      <div onClick={onCloseMobile}
        className={cn('absolute inset-0 bg-black/60 transition-opacity', mobileOpen ? 'opacity-100' : 'opacity-0')} />
      <aside className={cn('glass absolute left-0 top-0 h-full w-72 border-r border-white/10 transition-transform duration-200',
        mobileOpen ? 'translate-x-0' : '-translate-x-full')}>{body}</aside>
    </div>
  </>)
}

export default function App() {
  const { path, params, nav } = useRoute()
  const [collapsed, setCollapsed] = useState(() => localStorage.getItem('sfi_sidebar') === 'collapsed')
  const [mobileOpen, setMobileOpen] = useState(false)
  useEffect(() => { localStorage.setItem('sfi_sidebar', collapsed ? 'collapsed' : 'open') }, [collapsed])
  useEffect(() => { setMobileOpen(false) }, [path])
  let page
  const mTopic = path.match(/^\/topic\/(\d+)$/), mPost = path.match(/^\/post\/(\d+)$/), mCat = path.match(/^\/category\/(\d+)$/)
  if (path === '/') page = <HomePage nav={nav} />
  else if (path === '/search' || path === '/topics') page = <SearchPage nav={nav} params={params} />
  else if (path === '/categories') page = <CategoriesPage nav={nav} />
  else if (mCat) page = <CategoryPage nav={nav} id={mCat[1]} />
  else if (mTopic) page = <TopicPage nav={nav} id={mTopic[1]} />
  else if (mPost) page = <PostPage nav={nav} id={mPost[1]} />
  else if (path === '/stats') page = <StatsPage nav={nav} />
  else if (path === '/admin') page = <AdminPage />
  else page = <div className="mx-auto max-w-3xl py-16"><EmptyState icon={Search} title="Page not found"
    hint="That route does not exist in the index."
    action={<Button color="primary" onPress={() => nav('/')}>Go home</Button>} /></div>
  return (
    <div className="flex min-h-screen">
      <Sidebar path={path} nav={nav} collapsed={collapsed}
        onToggle={() => setCollapsed(!collapsed)}
        mobileOpen={mobileOpen} onCloseMobile={() => setMobileOpen(false)} />
      <div className="min-w-0 flex-1">
        <Navbar isBordered maxWidth="full" className="glass lg:hidden">
          <NavbarContent justify="start">
            <Button isIconOnly variant="light" aria-label="Open menu" onPress={() => setMobileOpen(true)}>
              <Menu size={20} /></Button>
            <NavbarBrand className="min-w-0 flex-1">
              <button onClick={() => nav('/')} className="flex items-center gap-2">
                <span className="flex h-8 w-8 items-center justify-center rounded-lg bg-primary text-[#06101f]"><Search size={17} strokeWidth={2.6} /></span>
                <span className="whitespace-nowrap text-[15px] font-extrabold tracking-tight">Scratch Forum Index</span>
              </button>
            </NavbarBrand>
          </NavbarContent>
        </Navbar>
        <main className="mx-auto max-w-7xl px-4 sm:px-6">{page}</main>
        <footer className="border-t border-white/10 py-8 text-center text-sm text-slate-500">
          Unofficial index of public Scratch forum posts · served from cache/database only ·{' '}
          <a className="text-primary hover:underline" href="https://scratch.mit.edu/discuss/" target="_blank" rel="noreferrer">scratch.mit.edu/discuss</a>
        </footer>
      </div>
    </div>
  )
}
