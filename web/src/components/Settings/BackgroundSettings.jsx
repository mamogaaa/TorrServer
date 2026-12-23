import { useState, useEffect } from 'react'
import {
  Button,
  Dialog,
  DialogTitle,
  DialogContent,
  DialogActions,
  TextField,
  FormControlLabel,
  Switch,
  Typography,
} from '@material-ui/core'
import axios from 'axios'
import { useTranslation } from 'react-i18next'
import { getTorrServerHost } from 'utils/Hosts'

const fields = [
  ['Torrents', 1, 3, 'Раздач одновременно', 'Concurrent torrents'],
  ['Pieces', 1, 16, 'Кусков на раздачу', 'Pieces per torrent'],
  ['MiBPerSecond', 0, 1024, 'Общий лимит, МиБ/с', 'Total limit, MiB/s'],
  ['DelaySeconds', 0, 600, 'Пауза после чтения, с', 'Delay after read, s'],
  ['StallSeconds', 10, 600, 'Ожидание без прогресса, с', 'Stall timeout, s'],
]
const defaults = {
  Enabled: true,
  Torrents: 3,
  Pieces: 4,
  MiBPerSecond: 0,
  DelaySeconds: 0,
  StallSeconds: 60,
}
export default function BackgroundSettings({ stats, onSaved }) {
  const { i18n } = useTranslation()
  const ru = i18n.language?.startsWith('ru')
  const url = `${getTorrServerHost()}/hybrid`
  const [available, setAvailable] = useState(false)
  const [draft, setDraft] = useState(null)
  const [error, setError] = useState(false)
  const [busy, setBusy] = useState(false)
  useEffect(() => {
    if (stats) return
    let live = true
    axios
      .get(url)
      .then(({ data }) => live && setAvailable(!!data.BackgroundSettings))
      .catch(() => {})
    return () => {
      live = false
    }
  }, [stats, url])
  if (!stats?.BackgroundSettings && !available) return null
  const open = async () => {
    setError(false)
    setBusy(true)
    try {
      const { data } = await axios.get(url)
      if (!data.BackgroundSettings) throw new Error()
      setDraft(data.BackgroundSettings)
    } catch {
      setError(true)
    } finally {
      setBusy(false)
    }
  }
  const save = async () => {
    setBusy(true)
    try {
      const { data } = await axios.post(url, {
        Action: 'background',
        BackgroundSettings: draft,
      })
      if (!data.BackgroundSettings) throw new Error()
      onSaved?.(data)
      setDraft(null)
      setError(false)
    } catch {
      setError(true)
    } finally {
      setBusy(false)
    }
  }
  const close = () => {
    if (!busy) {
      setError(false)
      setDraft(null)
    }
  }
  const title = ru ? 'Фоновая докачка' : 'Background downloads'
  const invalid = (k, min, max) => !Number.isInteger(draft[k]) || draft[k] < min || draft[k] > max
  const warning = (
    <div role='alert'>{ru ? 'Не удалось обновить настройки фона' : 'Cannot update background settings'}</div>
  )
  return (
    <>
      <Button size='small' variant='outlined' disabled={busy} onClick={open}>
        {title}
      </Button>
      {error && !draft && warning}
      {draft && (
        <Dialog open onClose={close} fullWidth maxWidth='sm' aria-labelledby='background-settings'>
          <DialogTitle id='background-settings'>{title}</DialogTitle>
          <DialogContent dividers>
            <FormControlLabel
              label={ru ? 'Включить для всего сервера' : 'Enable server-wide'}
              control={
                <Switch
                  disabled={busy}
                  checked={draft.Enabled}
                  onChange={(_, Enabled) => setDraft({ ...draft, Enabled })}
                />
              }
            />
            <Typography variant='body2'>
              {ru
                ? 'Сначала недавние раздачи. При любом чтении весь фон останавливается.'
                : 'Recent torrents first. Any reader pauses all background downloads.'}
            </Typography>
            <div
              style={{
                display: 'grid',
                gridTemplateColumns: 'repeat(auto-fit, minmax(min(204px, 100%), 1fr))',
                gap: 16,
                margin: '22px 0 12px',
              }}
            >
              {fields.map(([k, min, max, label, en]) => (
                <TextField
                  key={k}
                  id={`bg-${k}`}
                  type='number'
                  variant='outlined'
                  size='small'
                  disabled={busy}
                  label={ru ? label : en}
                  value={draft[k]}
                  inputProps={{ min, max, step: 1 }}
                  InputLabelProps={{ shrink: true }}
                  helperText={`${min}–${max}${k === 'MiBPerSecond' ? (ru ? ' · 0 без лимита' : ' · 0 unlimited') : ''}`}
                  error={invalid(k, min, max)}
                  onChange={({ target: { value } }) =>
                    setDraft({
                      ...draft,
                      [k]: value === '' ? '' : Number(value),
                    })
                  }
                />
              ))}
            </div>
            {!fields.some(f => invalid(...f)) && (
              <Typography variant='body2'>
                {ru
                  ? `Одновременно до ${draft.Torrents * draft.Pieces} шт. · не более 128 МиБ`
                  : `Up to ${draft.Torrents * draft.Pieces} pieces · 128 MiB maximum`}
              </Typography>
            )}
            {error && warning}
          </DialogContent>
          <DialogActions style={{ flexWrap: 'wrap' }}>
            <Button disabled={busy} onClick={() => setDraft(defaults)}>
              {ru ? 'По умолчанию' : 'Defaults'}
            </Button>
            <Button disabled={busy} onClick={close}>
              {ru ? 'Отмена' : 'Cancel'}
            </Button>
            <Button
              color='primary'
              variant='contained'
              disabled={busy || fields.some(f => invalid(...f))}
              onClick={save}
            >
              {ru ? 'Сохранить' : 'Save'}
            </Button>
          </DialogActions>
        </Dialog>
      )}
    </>
  )
}
