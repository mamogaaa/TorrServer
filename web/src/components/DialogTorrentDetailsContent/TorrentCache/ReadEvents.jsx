const bytes = (n) => {
  const size = n || 0
  if (size < 1024) return `${size} B`
  if (size < 1048576) return `${(size / 1024).toFixed(1)} KiB`
  return `${(size / 1048576).toFixed(2)} MiB`
}

const reasons = {
  complete: 'Готово',
  cancelled: 'Отменено',
  timeout: 'Тайм-аут',
  'write error': 'Ошибка записи',
  'read error': 'Ошибка чтения',
  superseded: 'Смена позиции',
}

export default function ReadEvents({ cache, ru, onJump }) {
  const p = cache.PeerCancels
  const http = cache.HTTPCancelled !== undefined
  return (
    <details data-testid='read-events' style={{ marginTop: 10, overflowWrap: 'anywhere' }}>
      <summary style={{ cursor: 'pointer' }}>
        {ru ? 'События чтения' : 'Read events'}
        {http && (
          <span>
            {' '}
            · {ru ? 'Отмены HTTP' : 'HTTP cancellations'} {cache.HTTPCancelled}
          </span>
        )}
        {p && (
          <span>
            {' '}
            · {ru ? 'Поздние блоки' : 'Late blocks'} {p.LateBlocks}
          </span>
        )}
      </summary>
      {http && (
        <div style={{ margin: '8px 0', lineHeight: 1.65 }}>
          <div>
            <b>HTTP</b> · {ru ? 'Готово' : 'Complete'} {cache.HTTPCompleted} · {ru ? 'Тайм-ауты' : 'Timeouts'}{' '}
            {cache.HTTPTimeouts} · {ru ? 'Ошибки чтения / записи' : 'Read / write errors'} {cache.HTTPReadErrors} /{' '}
            {cache.HTTPWriteErrors}
          </div>
          <div>
            {ru ? 'Записано в ответ' : 'Written to responses'} {bytes(cache.HTTPSentBytes)} ·{' '}
            {ru ? 'Прочитано без отправки' : 'Read but not sent'} {bytes(cache.HTTPDiscardedBytes)}
          </div>
        </div>
      )}
      {p && (
        <div style={{ margin: '8px 0', lineHeight: 1.65 }}>
          <div>
            <b>BitTorrent</b> · CANCEL {p.Requests} ({bytes(p.Bytes)}) · {ru ? 'Из них дубли' : 'Of which duplicates'}{' '}
            {p.DuplicateRequests}
          </div>
          <div>
            {ru ? 'После отмены' : 'After cancel'} {p.LateBlocks} ({bytes(p.LateBytes)}) ·{' '}
            {ru ? 'Из них полезны' : 'Of which useful'} {p.UsefulLateBlocks} ({bytes(p.UsefulLateBytes)})
          </div>
          <small>
            {ru
              ? 'С начала работы раздачи. Один HTTP-запрос может включать много блоков. Общие блоки остаются в очереди.'
              : 'Since torrent start. One HTTP request can span many blocks. Shared blocks stay queued.'}
          </small>
        </div>
      )}
      <div style={{ maxHeight: 195, overflow: 'auto' }}>
        {[...(cache.Events || [])].reverse().map(e => (
          <button
            key={`${e.ID}-${e.At}-${e.Offset}-${e.Reason}-${e.Sent}`}
            type='button'
            style={{ display: 'block', textAlign: 'left', padding: '4px 0', maxWidth: '100%' }}
            onClick={() => onJump(e.Piece)}
          >
            {new Date(e.At).toLocaleTimeString()} · R{e.ID} · #{e.Piece + 1} ·{' '}
            <b>{(ru && reasons[e.Reason]) || e.Reason}</b> · {bytes(e.Sent)}
            {!!e.DiscardedBytes && (
              <span>
                {' '}
                · {ru ? 'Не отправлено' : 'Unsent'} {bytes(e.DiscardedBytes)}
              </span>
            )}
          </button>
        ))}
      </div>
    </details>
  )
}
