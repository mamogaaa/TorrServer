import { useState } from 'react'
import { useTranslation } from 'react-i18next'
import styled from 'styled-components'

import FullMap from './FullMap'

const colors = {
  H: '#21c6a0',
  C: '#5397ed',
  B: 'linear-gradient(135deg,#21c6a0 49%,#5397ed 51%)',
  R: '#b793fa',
  Q: '#ffcb68',
  P: '#a7b2c4',
  V: '#fb9363',
  E: 'rgba(126,144,158,.24)',
}
const reader = '#e43665'
const Panel = styled.div`
  padding: 14px;
  border-radius: 10px;
  background: rgba(255, 255, 255, 0.92);
  color: #233449;
  font-size: 13px;
  line-height: 1.5;
  font-variant-numeric: tabular-nums;
  min-width: 0;
  .line {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 5px 13px;
    margin-bottom: 10px;
  }
  button {
    color: inherit;
    font: inherit;
    background: none;
    border: 0;
    cursor: pointer;
    padding: 0;
  }
  button:disabled {
    opacity: 0.4;
    cursor: default;
  }
  button:focus-visible {
    outline: 2px solid currentColor;
    outline-offset: 1px;
  }
  .key {
    display: inline-flex;
    align-items: center;
    gap: 5px;
  }
  i {
    width: 13px;
    height: 13px;
    border-radius: 3px;
  }
  .nav button {
    padding: 2px 9px;
    border: 1px solid #8794a680;
    border-radius: 6px;
  }
  .nav button:hover:not(:disabled) {
    background: #8794a625;
  }
  button[aria-pressed='true'] {
    background: #d3f3e8;
    border-color: #26977b;
  }
  .piece {
    aspect-ratio: 1;
    border-radius: 3px;
    position: relative;
    font: bold 12px monospace;
    color: #152339;
  }
  .piece:hover {
    filter: brightness(0.88);
  }
  .grid {
    display: grid;
    gap: 4px;
    margin: 12px 3px;
  }
  .detail {
    border-top: 1px solid #8794a650;
    padding-top: 9px;
    min-height: 42px;
  }
`

const kind = p => p?.Location || (p?.Checking ? 'V' : p?.Priority ? 'Q' : p?.Size ? 'P' : 'E')

export default function PieceMap({ cache, isMini, isSnakeDebugMode }) {
  const { i18n } = useTranslation()
  const ru = i18n.language.startsWith('ru')
  const labels = {
    H: 'SSD',
    C: 'HDD',
    B: 'SSD + HDD',
    R: 'RAM',
    Q: ru ? 'Очередь' : 'Queue',
    P: ru ? 'Частично' : 'Partial',
    V: ru ? 'Проверка' : 'Checking',
    E: ru ? 'Пусто' : 'Empty',
  }
  const priorities = ru
    ? ['Без приоритета', 'Фон', 'Высокий', 'Предзагрузка', 'Следующий', 'Сейчас']
    : ['No priority', 'Background', 'High', 'Read ahead', 'Next', 'Now']
  const reading = ru ? 'Чтение' : 'Reading'
  const { Pieces: pieces, PiecesCount: count, Readers } = cache
  const readers = new Set(Readers.map(r => r.Reader).filter(i => i >= 0 && i < count))
  const [selected, select] = useState(null)
  const [hover, preview] = useState(null)
  const size = 144
  const totals = { H: 0, C: 0, B: 0, R: 0, Q: 0, P: 0, V: 0, E: count }
  const queue = []
  const first = { E: 0 }
  for (const id of Object.keys(pieces)) {
    const k = kind(pieces[id])
    totals.E--
    totals[k]++
    if (first[k] === undefined) first[k] = +id
    if (k === 'Q') queue.push(+id)
  }
  while (first.E < count && pieces[first.E]) first.E++
  queue.sort((a, b) => pieces[b].Priority - pieces[a].Priority || a - b)
  const focus = selected ?? [...readers][0] ?? queue[0] ?? 0
  const start = Math.floor(focus / size) * size
  const end = Math.min(start + size, count)
  const jump = i => {
    preview(null)
    select(i)
  }
  const describe = i => {
    const p = pieces[i]
    const parts = [`#${i + 1}`, labels[kind(p)]]
    if (p?.Size && !p.Completed) parts.push(`${((100 * p.Size) / p.Length).toFixed(1)}%`)
    if (kind(p) === 'P') parts.push(priorities[0])
    if (p?.Priority) parts.push(`${priorities[p.Priority]} (${p.Priority}/5)`)
    if (readers.has(i)) parts.push(reading)
    if (isSnakeDebugMode) parts.push(`id ${i} · ${p?.Size || 0} B`)
    return parts.join(' · ')
  }
  return (
    <Panel data-testid='piece-map'>
      <div className='line nav'>
        <b>
          {ru ? 'Готово' : 'Complete'} ·{' '}
          {Object.values(pieces)
            .filter(p => p.Completed)
            .length.toLocaleString()}{' '}
          / {count.toLocaleString()}
        </b>
        {!!cache.BackgroundPieces?.length && (
          <>
            <span>{ru ? 'Фон' : 'Background'}</span>
            {cache.BackgroundPieces.filter(i => i >= 0 && i < count && !pieces[i]?.Completed).map(i => (
              <button type='button' key={i} onClick={() => jump(i)}>
                {`#${i + 1}`}
              </button>
            ))}
          </>
        )}
      </div>
      <div className='line'>
        {Object.keys(labels)
          .filter(k => totals[k] || ['H', 'C', 'B', 'Q'].includes(k))
          .map(k => (
            <button
              type='button'
              key={k}
              className='key'
              disabled={!totals[k]}
              onClick={() => jump(k === 'Q' ? queue[0] : first[k])}
            >
              <i style={{ background: colors[k] }} />
              {labels[k]} <b>{totals[k]}</b>
            </button>
          ))}
        <button type='button' className='key' disabled={!readers.size} onClick={() => jump([...readers][0])}>
          <i style={{ border: `2px solid ${reader}` }} />
          {reading}
        </button>
      </div>
      {!isMini ? (
        <FullMap cache={cache} ru={ru} colors={colors} kind={kind} describe={describe} focus={focus} jump={jump} />
      ) : (
        <>
          <div className='line nav'>
            <button
              type='button'
              disabled={!start}
              aria-label={ru ? 'Назад' : 'Previous'}
              onClick={() => jump(start - size)}
            >
              ‹
            </button>
            <b>
              {start + 1}–{end} / {count}
            </b>
            <button type='button' disabled={end === count} aria-label={ru ? 'Далее' : 'Next'} onClick={() => jump(end)}>
              ›
            </button>
            <button type='button' disabled={selected === null} onClick={() => jump(null)}>
              {ru ? 'Авто' : 'Auto'}
            </button>
            {count > size && (
              <input
                style={{
                  flex: '1 1 78px',
                  minWidth: 60,
                  accentColor: '#229b85',
                }}
                type='range'
                min={0}
                max={Math.ceil(count / size) - 1}
                value={start / size}
                aria-label={ru ? 'Страница' : 'Page'}
                onChange={e => jump(+e.target.value * size)}
              />
            )}
          </div>
          <div
            className='grid'
            style={{
              gridTemplateColumns: `repeat(auto-fill,minmax(${isMini ? 20 : 16}px,1fr))`,
            }}
            onMouseLeave={() => preview(null)}
          >
            {Array.from({ length: end - start }, (_, j) => {
              const i = start + j
              const p = pieces[i]
              const k = kind(p)
              const pct = p?.Size ? Math.min(100, (100 * p.Size) / p.Length) : 0
              return (
                <button
                  type='button'
                  key={i}
                  className='piece'
                  aria-label={describe(i)}
                  title={describe(i)}
                  onClick={() => jump(i)}
                  onMouseEnter={() => preview(i)}
                  onFocus={() => preview(i)}
                  onBlur={() => preview(null)}
                  style={{
                    background:
                      k === 'Q' && pct ? `linear-gradient(to top,#f59640 ${pct}%,#ffcb68 ${pct}%)` : colors[k],
                    boxShadow: readers.has(i)
                      ? `0 0 0 2px ${reader}`
                      : selected === i
                      ? 'inset 0 0 0 2px #334155'
                      : undefined,
                  }}
                >
                  {p?.Priority || (k === 'V' ? '…' : k === 'P' ? 'Ⅱ' : '')}
                </button>
              )
            })}
          </div>
          <div className='detail'>
            <strong>{describe(hover >= start && hover !== null && hover < end ? hover : focus)}</strong>
            <div style={{ opacity: 0.8, fontSize: 12 }}>
              {priorities
                .slice(1)
                .map((name, i) => `${i + 1} ${name}`)
                .join(' · ')}
            </div>
          </div>
        </>
      )}
    </Panel>
  )
}
