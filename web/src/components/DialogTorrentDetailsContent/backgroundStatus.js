export default function statusText(stats, item, ru) {
  const { Total, Cached, Started, Background, BackgroundPriority: rank } = item
  if (Total > 0 && Cached === Total) return ru ? 'Загрузка завершена' : 'Complete'
  if (!Background) return ru ? 'Только просмотр' : 'Streaming only'
  if (!Started) return ru ? 'Ожидает просмотра' : 'Waiting for playback'
  if (stats.BackgroundSettings?.Enabled === false)
    return ru ? 'Докачка отключена на сервере' : 'Background disabled on server'
  if (!stats.Online) return ru ? 'Пауза · HDD недоступен' : 'Paused · HDD offline'
  if (stats.HostPaused && !stats.HDDPermit) return ru ? 'Пауза · защита хранилища' : 'Paused · storage protection'
  if (stats.ColdMax && stats.Cold >= Math.floor((stats.ColdMax * 9) / 10)) {
    return ru ? 'Пауза · лимит HDD' : 'Paused · HDD limit'
  }
  if (stats.Critical || stats.Foreground) return ru ? 'Пауза · чтение плеера' : 'Paused · player reading'
  if (stats.BackgroundWait)
    return ru ? `До докачки · ${stats.BackgroundWait} с` : `Resuming in ${stats.BackgroundWait} s`
  const state = item.BackgroundActive
    ? ru
      ? 'Докачка · HDD'
      : 'Downloading · HDD'
    : ru
    ? 'В очереди на HDD'
    : 'Queued for HDD'
  return rank < 0 ? state + (ru ? ' · приоритет ' : ' · priority ') + rank : state
}
