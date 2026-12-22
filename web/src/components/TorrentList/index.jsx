import { useEffect, useMemo, useRef, useState } from 'react'
import { useTranslation } from 'react-i18next'
import TorrentCard from 'components/TorrentCard'
import CircularProgress from '@material-ui/core/CircularProgress'
import TextField from '@material-ui/core/TextField'
import SearchIcon from '@material-ui/icons/Search'
import { TorrentListWrapper, CenteredGrid } from 'components/App/style'

import NoServerConnection from './NoServerConnection'
import AddFirstTorrent from './AddFirstTorrent'
import { SearchFieldWrapper } from './style'

export default function TorrentList({ isOffline, isLoading, sortABC, torrents, sortCategory }) {
  const { t, i18n } = useTranslation()
  const [fragment, setFragment] = useState(() => window.location.hash)
  const target = useRef(null)
  useEffect(() => {
    const sync = () => setFragment(window.location.hash)
    window.addEventListener('hashchange', sync)
    sync()
    return () => window.removeEventListener('hashchange', sync)
  }, [])
  const hash = /^#\/torrent\/([a-f0-9]{40})$/i.exec(fragment)?.[1].toLowerCase()
  const linked = hash && torrents?.find(item => item.hash.toLowerCase() === hash)
  const missing = fragment.startsWith('#/torrent/') && !linked
  const ready = !isOffline && !isLoading
  const found = Boolean(linked)
  useEffect(() => {
    if (!ready || (!found && !missing)) return undefined
    const frame = requestAnimationFrame(() => target.current?.scrollIntoView({ block: 'center' }))
    return () => cancelAnimationFrame(frame)
  }, [ready, fragment, found, missing])
  const notice = missing && ready && (
    <div role='status' ref={target} style={{ gridColumn: '1 / -1', padding: 12 }}>
      {i18n.language.startsWith('ru') ? 'Раздача по этой ссылке не найдена' : 'Linked torrent not found'}
    </div>
  )
  const [search, setSearch] = useState('')
  const sortedTorrents = useMemo(() => {
    if (!torrents) return []
    const query = search.trim().toLowerCase()
    const filtered = torrents.filter(
      torrent =>
        torrent === linked ||
        ((sortCategory === 'all' || torrent.category === sortCategory) &&
          (!query || [torrent.title, torrent.name].some(name => (name || '').toLowerCase().includes(query)))),
    )

    if (sortABC) {
      return [...filtered].sort((a, b) => (a.title || '').localeCompare(b.title || '') || a.hash.localeCompare(b.hash))
    }

    // Default: keep API order but stabilize by hash to prevent jumping
    return [...filtered].sort((a, b) => {
      const tsA = a.timestamp || 0
      const tsB = b.timestamp || 0
      if (tsA !== tsB) return tsB - tsA
      return a.hash.localeCompare(b.hash)
    })
  }, [torrents, sortCategory, sortABC, search, linked])

  if (isLoading || isOffline || !torrents?.length) {
    return (
      <CenteredGrid>
        {isOffline ? (
          <NoServerConnection />
        ) : isLoading ? (
          <CircularProgress color='secondary' />
        ) : (
          notice || <AddFirstTorrent />
        )}
      </CenteredGrid>
    )
  }

  return (
    <TorrentListWrapper>
      <SearchFieldWrapper>
        <SearchIcon color='action' />
        <TextField
          id='torrent-search'
          type='search'
          label={t('Search')}
          value={search}
          onChange={event => setSearch(event.target.value)}
          variant='outlined'
          size='small'
          fullWidth
        />
      </SearchFieldWrapper>
      {notice}
      {sortedTorrents.map(torrent => (
        <TorrentCard key={torrent.hash} torrent={torrent} linkRef={torrent === linked ? target : undefined} />
      ))}
    </TorrentListWrapper>
  )
}
