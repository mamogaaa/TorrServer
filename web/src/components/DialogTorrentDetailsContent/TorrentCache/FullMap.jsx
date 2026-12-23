import { useLayoutEffect, useRef, useState } from 'react'

const mib = v => ((v || 0) / 1048576).toFixed(1)
const sec = v => ((v || 0) / 1000).toFixed(2)
const hue = r => (r.Mode === 'stale' || r.Mode === 'idle' ? '#8895a4' : r.Mode === 'technical' ? '#9253c7' : '#db2554')
const heat = ['#dfe5ec', '#9dabbc', '#74b1ff', '#5fcda4', '#fab24c', '#ed6370']

export default function FullMap({ cache, ru, colors, kind, describe, focus, jump }) {
  const box = useRef()
  const canvas = useRef()
  const last = useRef([])
  const [width, resize] = useState(720)
  const [zoom, scale] = useState(0)
  const [view, layer] = useState(0)
  const [follow, track] = useState(null)
  const [manual, hold] = useState(false)
  const [scroll, move] = useState(0)
  const [hover, inspect] = useState(null)
  const { Pieces: pieces, PiecesCount: count, Readers: readers, Pending = {}, Plan = {}, Arriving = {} } = cache
  const labels = ru
    ? ['Диски', 'Приоритет', 'Запас времени', 'Чтения', 'Готовность']
    : ['Storage', 'Priority', 'Slack', 'Readers', 'Progress']
  const step = zoom || Math.max(2, Math.min(24, Math.floor(Math.sqrt((width * 540) / count))))
  const cols = Math.max(1, Math.floor(width / step))
  const height = Math.ceil(count / cols) * step
  const visible = Math.min(height, 580)
  const origin = Math.floor(scroll / step) * cols
  const target = readers.find(r => follow && r.ID === follow)?.Reader ?? focus
  const index = Math.min(count - 1, hover ?? (manual ? focus : target))
  const d = Plan[index]
  const at = readers.filter(r => r.Reader === index || (r.Start <= index && r.End > index))
  const current = new Map(readers.map(r => [r.Reader, r]))
  const bounds = new Set(readers.filter(r => r.End > r.Start).map(r => r.End - 1))
  const countArriving = Object.keys(Arriving).length
  useLayoutEffect(() => {
    const el = box.current
    const observer = new ResizeObserver(() => resize(el.clientWidth || 320))
    observer.observe(el)
    return () => observer.disconnect()
  }, [])
  useLayoutEffect(() => {
    if (manual) return
    const y = Math.floor(target / cols) * step
    const el = box.current
    if (y < el.scrollTop + step || y + 2 * step > el.scrollTop + visible) el.scrollTop = Math.max(0, y - visible / 2)
  }, [target, cols, step, visible, manual])
  useLayoutEffect(() => {
    const el = canvas.current
    const ctx = el.getContext('2d')
    const ratio = window.devicePixelRatio || 1
    const w = Math.ceil(width * ratio)
    const h = Math.ceil(visible * ratio)
    if (el.width !== w || el.height !== h) {
      el.width = w
      el.height = h
      last.current = []
    }
    ctx.setTransform(ratio, 0, 0, ratio, 0, 0)
    ctx.textAlign = 'center'
    ctx.textBaseline = 'middle'
    ctx.font = 'bold 12px monospace'
    const gap = step >= 14 ? 3 : step >= 4 ? 1 : 0
    const size = step - gap
    const next = []
    const offset = scroll % step
    for (let n = 0; n < cols * Math.ceil((visible + offset) / step); n++) {
      const i = origin + n
      const x = (n % cols) * step
      const y = Math.floor(n / cols) * step - offset
      const p = pieces[i]
      const k = kind(p)
      const demand = Plan[i]
      const r = current.get(i)
      const pct = p?.Size ? p.Size / p.Length : 0
      const digit = p?.Priority || (p?.Parked ? 'S' : '')
      let bg = colors[k]
      if (view === 1) bg = heat[p?.Priority || 0]
      if (view === 2) bg = !demand ? heat[0] : demand.SlackMS < 0 ? heat[5] : demand.SlackMS < 2000 ? heat[4] : heat[3]
      if (view === 3) bg = demand ? `hsl(${(demand.Owner * 97) % 360} 65% 72%)` : heat[0]
      if (view === 4) [bg] = heat
      const border = r ? hue(r) : i === index ? '#1a2636' : Pending[i] ? '#a56b05' : bounds.has(i) ? '#6a8398' : null
      const sig = [x, y, size, i < count, bg, border, digit, pct, Arriving[i], view].join(',')
      next.push(sig)
      if (last.current[n] !== sig) {
        ctx.clearRect(x, y, step, step)
        if (i < count) {
          ctx.fillStyle = bg === colors.B ? colors.H : bg
          ctx.fillRect(x, y, size, size)
          if (bg === colors.B) {
            ctx.fillStyle = colors.C
            ctx.beginPath()
            ctx.moveTo(x, y + size)
            ctx.lineTo(x + size, y)
            ctx.lineTo(x + size, y + size)
            ctx.fill()
          }
          if (pct && (view === 4 || (view === 0 && k === 'Q'))) {
            ctx.fillStyle = view === 4 ? colors.H : '#f59640'
            ctx.fillRect(x, y + size * (1 - pct), size, size * pct)
          }
          if (border) {
            ctx.strokeStyle = border
            ctx.lineWidth = r && size > 5 ? 2 : 1
            ctx.strokeRect(x + 0.5, y + 0.5, size - 1, size - 1)
          }
          if (Arriving[i]) {
            ctx.fillStyle = '#153343'
            ctx.fillRect(x, y + size - Math.min(2, size), size, Math.min(2, size))
          }
          if (size >= 14 && digit) {
            ctx.fillStyle = '#152339'
            ctx.fillText(digit, x + size / 2, y + size / 2)
          }
        }
      }
    }
    last.current = next
  })
  const hit = e => {
    const { left, top } = canvas.current.getBoundingClientRect()
    const col = Math.floor((e.clientX - left) / step)
    const i = Math.floor((e.clientY - top + scroll) / step) * cols + col
    return col < cols && i >= 0 && i < count ? i : null
  }
  return (
    <>
      <div className='line nav'>
        {labels.map((v, i) => (
          <button type='button' key={v} aria-pressed={i === view} onClick={() => layer(i)}>
            {v}
          </button>
        ))}
        <b>
          {count.toLocaleString()} {ru ? 'кусков' : 'pieces'}
        </b>
        {[0, 18, 26].map(z => (
          <button
            type='button'
            key={z}
            aria-pressed={z === zoom}
            onClick={() => {
              scale(z)
              hold(false)
            }}
          >
            {z ? `${z} px` : ru ? 'Вся раздача' : 'Fit all'}
          </button>
        ))}
        <button
          type='button'
          onClick={() => {
            track(null)
            hold(false)
            jump(null)
          }}
        >
          {ru ? 'Авто' : 'Auto'}
        </button>
      </div>
      <div className='line'>
        <b>{cache.Strategy}</b>
        {cache.Torrent && (
          <span>
            {ru ? 'Пиры' : 'Peers'} {cache.Torrent.active_peers || 0} · {ru ? 'ждут подключения' : 'waiting to dial'}{' '}
            {cache.DialQueue || 0} · {ru ? 'попыток' : 'attempts'} {cache.DialAttempts || 0}
          </span>
        )}
        <span>
          {ru ? 'В полёте' : 'In flight'} {Object.keys(Pending).length} ▢ /{' '}
          {Object.values(Pending).reduce((a, b) => a + b, 0)} {ru ? 'запросов' : 'requests'}
        </span>
        <span style={{ borderBottom: '2px solid #153343' }}>
          {ru ? 'Получено за интервал' : 'Received this tick'} {countArriving} ▢
        </span>
        <span>
          {ru ? 'Частично' : 'Partial'} · RAM {mib(cache.PartialRAM)} MiB · SSD {mib(cache.PartialSSD)} MiB
        </span>
        {view === 2 && (
          <span>{ru ? 'Красный < 0 с · жёлтый < 2 с · зелёный ≥ 2 с' : 'Red < 0 s · amber < 2 s · green ≥ 2 s'}</span>
        )}
      </div>
      <div className='line nav'>
        {readers.map(r => (
          <button
            type='button'
            key={r.ID || r.Reader}
            style={{ borderLeft: `4px solid ${hue(r)}` }}
            aria-pressed={!manual && follow === r.ID}
            onClick={() => {
              track(r.ID)
              hold(false)
              jump(r.Reader)
            }}
          >
            <b>
              R{r.ID} {r.Intent} · {r.Mode}
            </b>{' '}
            #{r.Reader + 1}–{Math.max(r.Reader + 1, r.End)} · {mib(r.Rate)} MiB/s · {ru ? 'запас' : 'buffer'}{' '}
            {sec(r.BufferMS)} s · {ru ? 'окно' : 'window'} {mib(r.Window)} MiB · ↓ {mib(r.Useful)} MiB/s{' '}
            {r.WaitMS > 0 ? ` · ${r.WaitMS} ms` : ''} {r.Deficit ? ' ⚠' : ''}
          </button>
        ))}
      </div>
      <div
        ref={box}
        style={{ height: visible, overflowY: 'auto', overflowX: 'hidden' }}
        onWheel={() => hold(true)}
        onTouchMove={() => hold(true)}
        onPointerDown={() => hold(true)}
        onScroll={e => move(e.currentTarget.scrollTop)}
      >
        <div style={{ height }}>
          <canvas
            data-pieces={count}
            ref={canvas}
            style={{ width, height: visible, position: 'sticky', top: 0, display: 'block', cursor: 'crosshair' }}
            onPointerMove={e => inspect(hit(e))}
            onPointerLeave={() => inspect(null)}
            onClick={e => {
              const i = hit(e)
              if (i !== null) {
                hold(true)
                jump(i)
              }
            }}
          />
        </div>
      </div>
      <div className='detail' aria-live='off'>
        <strong>{describe(index)}</strong> · {pieces[index]?.Size || 0} / {pieces[index]?.Length || cache.PiecesLength}{' '}
        B{pieces[index]?.Parked ? ' · SSD (partial)' : ''} · {ru ? 'в полёте' : 'in flight'} {Pending[index] || 0}
        {at.map(r => ` · R${r.ID} ${r.Intent}`)}
        {d && (
          <div>
            R{d.Owner} · P{d.Priority} · {ru ? 'потребуется через' : 'need in'} {sec(d.NeedMS)} s ·{' '}
            {ru ? 'подготовка' : 'ETA'} {sec(d.ReadyMS)} s · {ru ? 'запас' : 'slack'} {sec(d.SlackMS)} s
          </div>
        )}
      </div>
      <div>
        {ru
          ? '1 фон · 2 дальний · 3 предзагрузка · 4 ближайший · 5 срочный'
          : '1 background · 2 spare · 3 read ahead · 4 next · 5 now'}
      </div>
      <details>
        <summary>{ru ? 'События чтения' : 'Read events'}</summary>
        <div style={{ maxHeight: 165, overflow: 'auto' }}>
          {[...(cache.Events || [])].reverse().map(e => (
            <div key={`${e.ID}-${e.At}-${e.Offset}-${e.Reason}`}>
              {new Date(e.At).toLocaleTimeString()} · R{e.ID} · #{e.Piece + 1} · {e.Reason} · {mib(e.Sent)} MiB
            </div>
          ))}
        </div>
      </details>
    </>
  )
}
