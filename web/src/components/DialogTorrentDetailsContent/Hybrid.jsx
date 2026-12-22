import React, { useEffect, useState } from 'react'
import axios from 'axios'
import { getTorrServerHost } from 'utils/Hosts'
import { humanizeSize } from 'utils/Utils'
import { Button, Switch, FormControlLabel, LinearProgress } from '@material-ui/core'
import { useTranslation } from 'react-i18next'

const presets = { Stream: [false, false, false], Prefetch: [true, false, false], Auto: [true, true, false], Pin: [true, true, true] }

export default function Hybrid({ hash }) {
  const { i18n } = useTranslation()
  const ru = i18n.language?.startsWith('ru')
  const url = `${getTorrServerHost()}/hybrid`
  const [stats, setStats] = useState()
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  useEffect(() => {
    let live = true
    let timer
    async function refresh() {
      try {
        const { data } = await axios.get(url)
        if (live && data?.Enabled) {
          setStats(data)
          timer = setTimeout(refresh, 3000)
        }
      } catch {
        if (live) timer = setTimeout(refresh, 10000)
      }
    }
    if (!busy) refresh()
    return () => { live = false; clearTimeout(timer) }
  }, [url, hash, busy])
  if (!stats?.Enabled) return null
  const item = stats.Items[hash] || stats.DefaultPolicy || {}
  const { Prefetch = false, Background = false, Pin = false, Hot = 0, Cold = 0, Cached = 0, Total = 0 } = item
  const save = async (Prefetch, Background, Pin) => {
    setBusy(true)
    setError('')
    try {
      const { data } = await axios.post(url, { Action: 'set', Hash: hash, Prefetch, Background, Pin })
      setStats(data)
    } catch (e) {
      setError(e.response?.data?.error || e.message)
    } finally { setBusy(false) }
  }
  const percent = Total ? Math.min(100, 100 * Cached / Total) : 0
  return <section style={{ margin: '14px 0', lineHeight: 1.6 }}>
    <strong>{ru ? 'Хранение' : 'Storage'}</strong>
    <div style={{ display: 'flex', flexWrap: 'wrap', gap: 5, marginTop: 6 }}>
      {Object.entries(presets).map(([label, values]) => (
        <Button size='small' key={label} disabled={busy} color='primary'
          variant={values.every((v, i) => v === [Prefetch, Background, Pin][i]) ? 'contained' : 'outlined'}
          onClick={() => save(...values)}>{label}</Button>
      ))}
    </div>
    <FormControlLabel label={ru ? 'Предзагрузка' : 'Prefetch'} control={<Switch size='small' checked={Prefetch} disabled={busy} onChange={() => save(!Prefetch, Background, Pin)} />} />
    <FormControlLabel label={ru ? 'Докачка' : 'Background'} control={<Switch size='small' checked={Background} disabled={busy || Pin} onChange={() => save(Prefetch, !Background, false)} />} />
    <FormControlLabel label={ru ? 'Закрепить' : 'Pin'} control={<Switch size='small' checked={Pin} disabled={busy} onChange={() => save(Prefetch, !Pin || Background, !Pin)} />} />
    {Background && !Pin && <div style={{ fontSize: 12, opacity: 0.8 }}>{ru ? 'Вся раздача после первого просмотра' : 'Complete torrent after first playback'}</div>}
    <LinearProgress variant='determinate' value={percent} />
    <small>{percent.toFixed(1)}% · SSD {humanizeSize(Hot) || '0 B'} · HDD {humanizeSize(Cold) || '0 B'}<br />
      {!stats.Online ? (ru ? 'HDD недоступен' : 'HDD offline') :
        item.Started ? (Cached === Total ? (ru ? 'Загрузка завершена' : 'Complete') :
          stats.Limited ? (ru ? 'Фон ограничен' : 'Background limited') : (ru ? 'Докачка' : 'Downloading')) :
          Background ? (ru ? 'Ожидает просмотра' : 'Waiting for playback') : (ru ? 'Только просмотр' : 'Streaming only')}
    </small>
    {error && <div role='alert'>{error}</div>}
  </section>
}
