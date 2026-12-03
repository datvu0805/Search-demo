import { useEffect, useState } from 'react'

/**
 * Web demo 2 trang:
 * - "Tìm kiếm": ô search + gợi ý + filter danh mục (từ catalog-service)/giá/còn hàng + sort + phân trang,
 *   đọc từ Elasticsearch qua product-service (CQRS read-side).
 * - "Quản trị": CRUD sản phẩm + nhập kho, ghi vào Postgres (write-side).
 * Sau mỗi lần lưu hiện nhắc đợi CDC đồng bộ vài giây rồi tìm lại.
 */

const FALLBACK_CATEGORIES = [
  { value: '', label: 'Tất cả danh mục' },
  { value: 'dien-tu', label: 'Điện tử' },
  { value: 'thoi-trang', label: 'Thời trang' },
  { value: 'sach', label: 'Sách' },
  { value: 'gia-dung', label: 'Gia dụng' },
]
const PAGE_SIZE = 10
const FALLBACK_BRANDS = ['apple', 'samsung', 'xiaomi', 'nike', 'adidas', 'viet-brand']

/**
 * Nạp master data từ catalog-service (có fallback cứng khi catalog chưa lên).
 * Trả về { categories: [{value,label}], categoryNames: {slug: name}, brands: [slug] }.
 */
let catalogCache = null
async function loadCatalog() {
  if (catalogCache) return catalogCache
  try {
    const [cats, brands] = await Promise.all([
      api('/api/catalog/categories'),
      api('/api/catalog/brands'),
    ])
    const categories = [
      { value: '', label: 'Tất cả danh mục' },
      ...(cats || []).map((c) => ({
        value: c.slug,
        label: (c.parentSlug ? '— ' : '') + c.name,
      })),
    ]
    catalogCache = {
      categories,
      categoryNames: Object.fromEntries((cats || []).map((c) => [c.slug, c.name])),
      brands: (brands || []).map((b) => b.slug),
    }
  } catch {
    catalogCache = {
      categories: FALLBACK_CATEGORIES,
      categoryNames: Object.fromEntries(FALLBACK_CATEGORIES.filter((c) => c.value).map((c) => [c.value, c.label])),
      brands: FALLBACK_BRANDS,
    }
  }
  return catalogCache
}

const vnd = (n) => `${Number(n || 0).toLocaleString('vi-VN')}đ`

async function api(path, opts) {
  const res = await fetch(path, { headers: { 'Content-Type': 'application/json' }, ...opts })
  if (!res.ok) throw new Error(`${opts?.method || 'GET'} ${path} -> ${res.status}`)
  const text = await res.text()
  return text ? JSON.parse(text) : null
}

function StockBadge({ stock }) {
  if (stock == null) return <span className="stock out">chưa đồng bộ</span>
  return stock > 0
    ? <span className="stock ok">còn {stock}</span>
    : <span className="stock out">hết hàng</span>
}

function SearchPage({ notice }) {
  const [q, setQ] = useState('')
  const [category, setCategory] = useState('')
  const [minPrice, setMinPrice] = useState('')
  const [maxPrice, setMaxPrice] = useState('')
  const [inStock, setInStock] = useState(false)
  const [brand, setBrand] = useState('')
  const [warehouseId, setWarehouseId] = useState('')
  const [sort, setSort] = useState('score')
  const [suggests, setSuggests] = useState([])
  const [page, setPage] = useState(0)
  const [data, setData] = useState({ content: [], total: 0 })
  const [loading, setLoading] = useState(false)
  const [sync, setSync] = useState(null)
  const [catalog, setCatalog] = useState({ categories: FALLBACK_CATEGORIES, categoryNames: {}, brands: FALLBACK_BRANDS })

  async function doSearch(p = 0) {
    setLoading(true)
    try {
      const params = new URLSearchParams({ q, sort, page: p, size: PAGE_SIZE })
      if (category) params.set('category', category)
      if (brand) params.set('brand', brand)
      if (minPrice) params.set('minPrice', minPrice)
      if (maxPrice) params.set('maxPrice', maxPrice)
      if (inStock) params.set('inStock', 'true')
      if (warehouseId.trim()) params.set('warehouseId', warehouseId.trim())
      const [result, status] = await Promise.all([
        api(`/api/products/search?${params}`),
        api('/api/health/sync-status').catch(() => null),
      ])
      setData(result)
      setPage(p)
      setSync(status)
    } finally {
      setLoading(false)
    }
  }

  useEffect(() => { doSearch(0); loadCatalog().then(setCatalog).catch(() => {}) }, [])

  // Gợi ý gõ trước: gõ ≥2 ký tự thì hỏi /suggest (debounce nhẹ 250ms).
  useEffect(() => {
    if (q.trim().length < 2) { setSuggests([]); return }
    const t = setTimeout(async () => {
      try {
        const r = await api(`/api/products/suggest?q=${encodeURIComponent(q.trim())}&size=8`)
        setSuggests(r.suggestions || [])
      } catch { /* bỏ qua, search chính vẫn chạy */ }
    }, 250)
    return () => clearTimeout(t)
  }, [q])

  const totalPages = Math.max(1, Math.ceil((data.total || 0) / PAGE_SIZE))
  const catLabel = (v) => catalog.categoryNames[v] || catalog.categories.find((c) => c.value === v)?.label || v

  return (
    <div>
      {notice && <div className="notice amber">{notice} — đợi vài giây rồi bấm <b>Tìm</b> lại (CDC đang đồng bộ).</div>}
      <div className="card">
        <div className="searchbar">
          <input
            value={q} onChange={(e) => setQ(e.target.value)}
            placeholder="Nhập tên sản phẩm… (gõ sai chính tả vẫn ra, trống = liệt kê tất cả)"
            onKeyDown={(e) => e.key === 'Enter' && doSearch(0)}
            list="suggest-list"
          />
          <datalist id="suggest-list">
            {suggests.map((s) => <option key={s} value={s} />)}
          </datalist>
          <button className="primary" onClick={() => doSearch(0)} disabled={loading}>
            {loading ? 'Đang tìm…' : 'Tìm kiếm'}
          </button>
        </div>
        <div className="filters">
          <select value={category} onChange={(e) => setCategory(e.target.value)}>
            {catalog.categories.map((c) => <option key={c.value} value={c.value}>{c.label}</option>)}
          </select>
          <select value={brand} onChange={(e) => setBrand(e.target.value)}>
            <option value="">Mọi thương hiệu</option>
            {catalog.brands.map((b) => <option key={b} value={b}>{b}</option>)}
          </select>
          <input value={minPrice} onChange={(e) => setMinPrice(e.target.value)} placeholder="Giá từ" type="number" style={{ width: 120 }} />
          <input value={maxPrice} onChange={(e) => setMaxPrice(e.target.value)} placeholder="Giá đến" type="number" style={{ width: 120 }} />
          <label className="check"><input type="checkbox" checked={inStock} onChange={(e) => setInStock(e.target.checked)} /> Còn hàng</label>
          <input value={warehouseId} onChange={(e) => setWarehouseId(e.target.value)} placeholder="Mã kho (vd: kho-chinh)" style={{ width: 160 }} />
          <select value={sort} onChange={(e) => setSort(e.target.value)}>
            <option value="score">Liên quan nhất</option>
            <option value="newest">Mới nhất</option>
            <option value="price_asc">Giá tăng dần</option>
            <option value="price_desc">Giá giảm dần</option>
            <option value="bestseller">Bán chạy (tồn nhiều)</option>
          </select>
        </div>
      </div>

      <div className="card">
        {sync && sync.lag > 0 && (
          <div className="notice amber">Đang đồng bộ {sync.lag} bản ghi (PG: {sync.pgCount}, ES: {sync.esCount}) — tìm lại sau vài giây.</div>
        )}
        {(data.content || []).length === 0 && !loading
          ? <div className="empty">Không có kết quả. Thử từ khóa khác hoặc xóa filter.</div>
          : (
            <ul className="result-list">
              {(data.content || []).map((it) => (
                <li key={it.id}>
                  <div className="result-main">
                    <div className="result-name">{it.name}</div>
                    {it.description && <div className="result-desc">{it.description}</div>}
                  </div>
                  <span className="chip">{catLabel(it.category)}</span>
                  <StockBadge stock={it.stock} />
                  <span className="result-price">{vnd(it.price)}</span>
                </li>
              ))}
            </ul>
          )}
        <div className="pager">
          <button className="ghost" onClick={() => doSearch(page - 1)} disabled={page <= 0 || loading}>← Trước</button>
          <span>Trang {page + 1}/{totalPages} — tổng {data.total}</span>
          <button className="ghost" onClick={() => doSearch(page + 1)} disabled={page + 1 >= totalPages || loading}>Sau →</button>
        </div>
      </div>
    </div>
  )
}

const emptyForm = { id: '', name: '', description: '', price: '', category: 'dien-tu', brand: '' }

function AdminPage({ onSaved }) {
  const [items, setItems] = useState([])
  const [form, setForm] = useState(emptyForm)
  const [stockForm, setStockForm] = useState({ productId: '', quantity: '', warehouseId: '' })
  const [dlq, setDlq] = useState(null)
  const [reconcile, setReconcile] = useState(null)
  const [catalog, setCatalog] = useState({ categories: FALLBACK_CATEGORIES, categoryNames: {}, brands: FALLBACK_BRANDS })

  async function reload() {
    const result = await api(`/api/products/search?q=&page=0&size=${PAGE_SIZE}&sort=newest`)
    setItems(result.content || [])
    await loadDlq().catch(() => {})
  }

  async function loadDlq() {
    setDlq(await api('/api/dlq/stats'))
  }

  async function replayDlq() {
    if (!confirm('Replay tối đa 100 event DLQ mới về topic gốc?')) return
    const r = await api('/api/dlq/replay?max=100', { method: 'POST' })
    alert(r.note)
    await loadDlq()
  }

  useEffect(() => { reload().catch((e) => alert(e.message)); loadCatalog().then(setCatalog).catch(() => {}) }, [])

  function set(k, v) { setForm((f) => ({ ...f, [k]: v })) }

  async function save(e) {
    e.preventDefault()
    const body = { name: form.name, description: form.description, price: Number(form.price), category: form.category, brand: form.brand || null }
    if (form.id) {
      await api(`/api/products/${form.id}`, { method: 'PUT', body: JSON.stringify(body) })
    } else {
      await api('/api/products', { method: 'POST', body: JSON.stringify(body) })
    }
    setForm(emptyForm)
    await reload()
    onSaved('Đã lưu vào Postgres')
  }

  async function remove(id) {
    if (!confirm(`Xóa sản phẩm #${id}?`)) return
    await api(`/api/products/${id}`, { method: 'DELETE' })
    await reload()
    onSaved(`Đã xóa #${id} khỏi Postgres`)
  }

  async function saveStock(e) {
    e.preventDefault()
    await api('/api/inventory', {
      method: 'POST',
      body: JSON.stringify({ productId: Number(stockForm.productId), quantity: Number(stockForm.quantity), warehouseId: stockForm.warehouseId.trim() || null })
    })
    setStockForm({ productId: '', quantity: '', warehouseId: '' })
    onSaved('Đã nhập kho')
  }

  async function runReconcile() {
    setReconcile(await api('/api/health/reconcile?sampleSize=100'))
  }

  return (
    <div>
      <div className="grid2">
        <div className="card">
          <h3>{form.id ? `Sửa sản phẩm #${form.id}` : 'Thêm sản phẩm'}</h3>
          <form onSubmit={save} className="form">
            <input value={form.name} onChange={(e) => set('name', e.target.value)} placeholder="Tên sản phẩm" required />
            <div className="row2">
              <input value={form.price} onChange={(e) => set('price', e.target.value)} placeholder="Giá (đ)" type="number" min="1" required />
              <select value={form.category} onChange={(e) => set('category', e.target.value)}>
                {catalog.categories.filter((c) => c.value).map((c) => <option key={c.value} value={c.value}>{c.label}</option>)}
              </select>
            </div>
            <div className="row2">
              <select value={form.brand} onChange={(e) => set('brand', e.target.value)}>
                <option value="">Không rõ thương hiệu</option>
                {catalog.brands.map((b) => <option key={b} value={b}>{b}</option>)}
              </select>
            </div>
            <input value={form.description} onChange={(e) => set('description', e.target.value)} placeholder="Mô tả (không bắt buộc)" />
            <div style={{ display: 'flex', gap: 8 }}>
              <button type="submit" className="primary">Lưu</button>
              {form.id && <button type="button" className="ghost" onClick={() => setForm(emptyForm)}>Hủy sửa</button>}
            </div>
          </form>
        </div>
        <div className="card">
          <h3>Nhập kho</h3>
          <form onSubmit={saveStock} className="form">
            <input value={stockForm.productId} onChange={(e) => setStockForm((s) => ({ ...s, productId: e.target.value }))} placeholder="ID sản phẩm" type="number" required />
            <input value={stockForm.quantity} onChange={(e) => setStockForm((s) => ({ ...s, quantity: e.target.value }))} placeholder="Số lượng" type="number" min="0" required />
            <input value={stockForm.warehouseId} onChange={(e) => setStockForm((s) => ({ ...s, warehouseId: e.target.value }))} placeholder="Mã kho (trống = kho-chinh)" />
            <div><button type="submit" className="primary">Nhập kho</button></div>
          </form>
          <p className="muted">Tồn kho nằm ở inventory-service. Đổi số lượng → CDC đẩy sang ES sau vài giây.</p>
        </div>
      </div>
      <div className="card">
        <h3>DLQ &amp; Replay</h3>
        {dlq ? (
          <div>
            <p className="muted">
              Retry: <b>{dlq.retryAttempts}</b> · Vào DLQ: <b>{dlq.dlqReceived}</b> ·{' '}
              Tồn đọng: <b style={{ color: dlq.dlqPending > 100 ? '#b91c1c' : 'inherit' }}>{dlq.dlqPending}</b> ·{' '}
              Đã replay: <b>{dlq.replayed}</b>
            </p>
            {dlq.dlqPending > 100 && <div className="notice amber">DLQ tồn đọng vượt ngưỡng 100 — nên replay.</div>}
            <button className="primary" onClick={replayDlq}>Replay tối đa 100</button>
          </div>
        ) : (
          <p className="muted">Không đọc được DLQ stats (indexer chưa lên hoặc chưa có web starter).</p>
        )}
      </div>
      <div className="card">
        <h3>Đối soát PG vs ES</h3>
        {reconcile ? (
          <div>
            <p className="muted">
              PG: <b>{reconcile.pgTotal}</b> · ES: <b>{reconcile.esTotal}</b> · Lệch: <b>{reconcile.gap}</b> ·{' '}
              Đã so mẫu: <b>{reconcile.checked}</b> · Sai lệch chi tiết: <b style={{ color: reconcile.mismatchedProductIds?.length ? '#b91c1c' : 'inherit' }}>{reconcile.mismatchedProductIds?.length || 0}</b>
            </p>
            {(reconcile.mismatchedProductIds?.length > 0) && (
              <p className="muted">IDs lệch: {reconcile.mismatchedProductIds.slice(0, 20).join(', ')}{reconcile.mismatchedProductIds.length > 20 ? '…' : ''}</p>
            )}
          </div>
        ) : (
          <p className="muted">So tổng 2 bên + so mẫu price/category/brand từng bản ghi.</p>
        )}
        <button className="primary" onClick={runReconcile}>Đối soát 100 mẫu mới nhất</button>
      </div>
      <div className="card">
        <h3>Mới nhất</h3>
        {items.map((it) => (
          <div className="admin-item" key={it.id}>
            <div className="grow">
              <b>#{it.id} {it.name}</b> <span className="muted">— {vnd(it.price)}</span>
            </div>
            <button className="ghost" onClick={() => setForm({ id: it.id, name: it.name, description: it.description || '', price: it.price, category: it.category, brand: it.brand || '' })}>Sửa</button>
            <button className="danger" onClick={() => remove(it.id)}>Xóa</button>
          </div>
        ))}
      </div>
    </div>
  )
}

export default function App() {
  const [tab, setTab] = useState('search')
  const [notice, setNotice] = useState('')

  return (
    <div className="app">
      <div className="header">
        <h1>Demo Search sản phẩm</h1>
        <p>CQRS: ghi vào Postgres, CDC qua Debezium + Kafka, đọc từ Elasticsearch.</p>
      </div>
      <div className="tabs">
        <button className={tab === 'search' ? 'active' : ''} onClick={() => setTab('search')}>Tìm kiếm</button>
        <button className={tab === 'admin' ? 'active' : ''} onClick={() => setTab('admin')}>Quản trị</button>
      </div>
      {tab === 'search'
        ? <SearchPage notice={notice} />
        : <AdminPage onSaved={(msg) => { setNotice(msg); setTab('search') }} />}
    </div>
  )
}
