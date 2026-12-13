import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import {
  Navbar, NavbarBrand, NavbarContent, NavbarItem, Button, Input, Select, SelectItem,
  Chip, Avatar, Spinner, Progress, Slider, Tabs, Tab, Divider, Tooltip,
} from '@heroui/react'
import {
  Search, Hash, LayoutGrid, BarChart3, Home, ExternalLink, MessageSquare, Eye,
  Pin, Lock, Clock, User, Database, Zap, RefreshCw, Play, Pause, Gauge,
  ShieldCheck, LogOut, ChevronRight, Sparkles, FolderOpen, FileText, Layers,
} from 'lucide-react'
import { api, fmt, timeAgo, scratchPost, scratchTopic, scratchCategory, scratchUser, cn } from './lib'
import { Card, Badge, Skeleton, EmptyState, ErrorState, Highlight, PostSkeletonList } from './components/ui/primitives'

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
function PostCard({ post, q, nav }) {
  const [open, setOpen] = useState(false)
  const body = post.body_text || ''
  const long = body.length > 520
  return (
    <Card className="fade-up p-5 transition hover:border-primary/40">
      <div className="flex flex-wrap items-center gap-2 text-xs text-slate-400">
        {post.category_name && <Badge>{post.category_name}</Badge>}
        <button className="font-semibold text-slate-100 hover:text-primary text-left"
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
      </div>
      <p className="post-body mt-3 text-[15px] leading-relaxed text-slate-200">
        <Highlight text={open || !long ? body : body.slice(0, 520) + '…'} q={q} />
      </p>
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
      <Tabs aria-label="Search mode" color="primary" variant="underlined" classNames={{ tabList: 'gap-6' }}>
        <Tab key="keyword" title={<span className="flex items-center gap-2"><Search size={16} />Keyword search</span>}>
          <form className="mt-3 flex flex-col gap-3" onSubmit={(e) => { e.preventDefault(); submit() }}>
            <Input size={big ? 'lg' : 'md'} value={q} onValueChange={setQ} autoFocus={big}
              placeholder="Search posts and topic titles… e.g. cloud variables"
              startContent={<Search size={18} className="text-slate-400" />} isClearable onClear={() => setQ('')} />
            <div className="flex flex-col sm:flex-row gap-3">
              <Input value={author} onValueChange={setAuthor} placeholder="Author (exact username)"
                startContent={<User size={16} className="text-slate-400" />} className="sm:max-w-[240px]" />
              <Select aria-label="Category" selectedKeys={[category]} onChange={(e) => setCategory(e.target.value)}
                className="sm:max-w-[280px]" startContent={<FolderOpen size={16} className="text-slate-400" />}>
                {[{ id: 0, name: 'All categories' }, ...categories].map((c) => (
                  <SelectItem key={String(c.id)}>{c.name}</SelectItem>))}
              </Select>
              <Button color="primary" size={big ? 'lg' : 'md'} type="submit" className="font-semibold sm:ml-auto" startContent={<Search size={17} />}>Search</Button>
            </div>
          </form>
        </Tab>
        <Tab key="id" title={<span className="flex items-center gap-2"><Hash size={16} />Forum ID lookup</span>}>
          <form className="mt-3 flex flex-col sm:flex-row gap-3" onSubmit={(e) => { e.preventDefault(); submitId() }}>
            <Select aria-label="ID type" selectedKeys={[idType]} onChange={(e) => setIdType(e.target.value)} className="sm:max-w-[180px]">
              <SelectItem key="topic">Topic ID</SelectItem>
              <SelectItem key="post">Post ID</SelectItem>
              <SelectItem key="category">Category ID</SelectItem>
            </Select>
            <Input value={idValue} onValueChange={setIdValue} inputMode="numeric" placeholder="e.g. 916244"
              startContent={<Hash size={16} className="text-slate-400" />} />
            <Button color="secondary" type="submit" className="font-semibold" startContent={<Zap size={17} />}>Look up</Button>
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
  const s = stats.data || {}
  return (
    <div>
      <section className="hero-bg -mx-4 px-4 pb-10 pt-12 sm:-mx-6 sm:px-6 sm:pt-16 rounded-b-[2rem]">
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
          <SearchBar nav={nav} big categories={cats.data?.categories || []} />
        </div>
        <div className="mx-auto mt-8 grid max-w-5xl grid-cols-2 gap-3 lg:grid-cols-4">
          {stats.loading
            ? Array.from({ length: 4 }).map((_, i) => <Skeleton key={i} className="h-[118px]" />)
            : <>
              <StatCard icon={FileText} label="Posts indexed" value={fmt(s.posts)} sub={s.newest_post_at ? `latest ${timeAgo(s.newest_post_at)}` : ''} />
              <StatCard icon={MessageSquare} label="Topics indexed" value={fmt(s.topics)} accent="bg-secondary/10 text-secondary" />
              <StatCard icon={LayoutGrid} label="Categories" value={fmt(s.categories)} accent="bg-success/10 text-success" />
              <StatCard icon={Zap} label="Posts in fast cache" value={fmt(s.cached_posts)} sub={`of ${fmt(s.cache_capacity)} max`} accent="bg-warning/10 text-warning" />
            </>}
        </div>
      </section>
      <section className="mx-auto max-w-5xl py-10">
        <div className="mb-4 flex items-end justify-between">
          <h2 className="text-2xl font-bold">Latest posts</h2>
          <button className="text-sm text-primary hover:underline" onClick={() => nav('/categories')}>Browse categories →</button>
        </div>
        {latest.error && <ErrorState error={latest.error} onRetry={latest.reload} />}
        {latest.loading && latest.items.length === 0 && <PostSkeletonList />}
        {!latest.loading && latest.items.length === 0 && !latest.error && (
          <EmptyState icon={Database} title="No posts indexed yet"
            hint="Run the scraper (python3 scraper.py latest) or start it from the admin panel." />)}
        <div className="space-y-3">{latest.items.map((p) => <PostCard key={p.id} post={p} nav={nav} />)}</div>
        {latest.items.length > 0 && <LoadMore onClick={latest.more} loading={latest.loading} done={latest.done} />}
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
        {posts.items.map((p) => <PostCard key={p.id} post={p} nav={nav} />)}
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
        <PostCard post={data.post} nav={nav} />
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
  const cachePct = s.cache_capacity ? Math.min(100, (s.cached_posts / s.cache_capacity) * 100) : 0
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
              <p className="text-sm text-slate-400">{fmt(s.cached_posts)} / {fmt(s.cache_capacity)} posts · ~{((s.cache_approx_bytes || 0) / 1e6).toFixed(1)} MB in memory</p>
            </Card>
            <Card className="space-y-2 p-5 text-sm">
              <p className="font-bold">Coverage</p>
              <p className="text-slate-400">Newest post: <b className="text-slate-100">{s.newest_post_at || '—'}</b> ({timeAgo(s.newest_post_at)})</p>
              <p className="text-slate-400">Oldest post: <b className="text-slate-100">{s.oldest_post_at || '—'}</b></p>
              <p className="text-slate-400">Database backend: <b className="text-slate-100">{String(s.backend || '').split(':')[0]}</b></p>
              {s.last_run && <p className="text-slate-400">Last scrape: {s.last_run.mode} · {s.last_run.finished_at} · {fmt(s.last_run.posts)} posts · {fmt(s.last_run.errors)} errors</p>}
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
  const load = useCallback(async (tok = token) => {
    if (!tok) return
    try { setStats(await adminApi('/api/admin/stats', tok)); setError('') }
    catch (e) { setError(e.message); if (/unauthorised/i.test(e.message)) { setToken(''); sessionStorage.removeItem('sfi_admin_token') } }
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
          <StatCard icon={Zap} label="Cache" value={`${fmt(s.cached_posts)} / ${fmt(s.cache_capacity)}`}
            sub={`~${((s.cache_approx_bytes || 0) / 1e6).toFixed(1)} MB · refreshed ${s.cache_refreshed_at || '—'}`} accent="bg-warning/10 text-warning" />
          <StatCard icon={Database} label="DB backend" value={String(s.backend || '').split(':')[0]}
            sub={`${fmt(s.authors)} authors · oldest ${s.oldest_post_at || '—'}`} accent="bg-success/10 text-success" />
        </div>
        <div className="mt-3 grid gap-3 lg:grid-cols-2">
          <Card className="p-6">
            <h2 className="flex items-center gap-2 font-bold"><Gauge size={18} className="text-primary" /> Scraper rate</h2>
            <p className="mt-1 text-sm text-slate-400">Requests per second (polite cap 10). Applies immediately, including a running scrape.</p>
            <div className="mt-5 flex items-center gap-4">
              <Slider aria-label="Requests per second" minValue={0.2} maxValue={10} step={0.2}
                value={s.rps || 5} className="flex-1"
                onChangeEnd={(v) => act('rps', () => adminApi('/api/admin/config', token, { rps: v }))} />
              <Chip color="primary" variant="flat" size="lg">{Number(s.rps || 5).toFixed(1)} req/s</Chip>
            </div>
            <Divider className="my-5" />
            <h2 className="flex items-center gap-2 font-bold"><Layers size={18} className="text-primary" /> Scraper controls</h2>
            <p className="mt-1 text-sm text-slate-400">
              Status: {s.scraping ? <Chip size="sm" color="success" variant="flat">running {s.scraper_mode} since {s.scraper_started_at}</Chip>
                : <Chip size="sm" variant="flat">idle</Chip>}
              {s.scrape_interval_minutes ? ` · auto every ${s.scrape_interval_minutes} min` : ''}
            </p>
            <div className="mt-4 flex flex-wrap gap-2">
              <Button color="primary" startContent={<Play size={15} />} isLoading={busy === 'latest'} isDisabled={s.scraping}
                onPress={() => act('latest', () => adminApi('/api/admin/scraper', token, { action: 'start_latest' }))}>Start latest</Button>
              <Button color="secondary" startContent={<Play size={15} />} isLoading={busy === 'backfill'} isDisabled={s.scraping}
                onPress={() => act('backfill', () => adminApi('/api/admin/scraper', token, { action: 'start_backfill' }))}>Start backfill</Button>
              <Button color="warning" variant="flat" startContent={<Pause size={15} />} isLoading={busy === 'pause'} isDisabled={!s.scraping}
                onPress={() => act('pause', () => adminApi('/api/admin/scraper', token, { action: 'pause' }))}>Pause</Button>
              <Button variant="flat" startContent={<RefreshCw size={15} />} isLoading={busy === 'cache'}
                onPress={() => act('cache', () => adminApi('/api/admin/cache/refresh', token, {}))}>Refresh cache</Button>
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

/* ---------- shell ---------- */
export default function App() {
  const { path, params, nav } = useRoute()
  const links = [
    ['/', 'Home', Home], ['/search', 'Search', Search], ['/categories', 'Categories', LayoutGrid],
    ['/stats', 'Stats', BarChart3], ['/admin', 'Admin', ShieldCheck],
  ]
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
    <div className="min-h-screen">
      <Navbar isBordered maxWidth="xl" className="glass">
        <NavbarBrand>
          <button onClick={() => nav('/')} className="flex items-center gap-2.5">
            <span className="flex h-9 w-9 items-center justify-center rounded-xl bg-primary text-[#06101f]"><Search size={19} strokeWidth={2.6} /></span>
            <span className="text-left leading-tight">
              <span className="block font-extrabold tracking-tight">Scratch Forum Index</span>
              <span className="hidden text-[11px] text-slate-400 sm:block">search topics & posts · no login</span>
            </span>
          </button>
        </NavbarBrand>
        <NavbarContent justify="end" className="gap-1 sm:gap-2">
          {links.map(([to, label, Icon]) => (
            <NavbarItem key={to}>
              <Button size="sm" variant={path === to ? 'flat' : 'light'} color={path === to ? 'primary' : 'default'}
                startContent={<Icon size={15} />} onPress={() => nav(to)} className="px-2 sm:px-3">
                <span className="hidden sm:inline">{label}</span>
              </Button>
            </NavbarItem>
          ))}
        </NavbarContent>
      </Navbar>
      <main className="mx-auto max-w-7xl px-4 sm:px-6">{page}</main>
      <footer className="border-t border-white/10 py-8 text-center text-sm text-slate-500">
        Unofficial index of public Scratch forum posts ·{' '}
        <a className="text-primary hover:underline" href="https://scratch.mit.edu/discuss/" target="_blank" rel="noreferrer">scratch.mit.edu/discuss</a>
        {' '}· polite scraper, links back to originals
      </footer>
    </div>
  )
}
