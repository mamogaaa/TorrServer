import { useEffect, useState } from 'react'
import { cacheHost, settingsHost } from 'utils/Hosts'
import axios from 'axios'

export const useUpdateCache = (hash, passive) => {
  const [cache, setCache] = useState({})
  useEffect(() => {
    let live = true
    let timer
    let last
    async function poll() {
      let delay = 1000
      try {
        const { data } = await axios.post(cacheHost(), {
          action: passive ? 'peek' : 'get',
          hash,
          delta: true,
          since: last?.Revision,
        })
        if (data.Base) {
          if (last?.Revision !== data.Base || data.Hash !== last.Hash) throw new Error('Map expired')
          data.Pieces = { ...last.Pieces, ...data.Pieces }
          for (const id of data.Removed || []) delete data.Pieces[id]
        }
        if (data.Hybrid) {
          data.Arriving = {}
          if (last?.Hybrid && last.Hash === data.Hash)
            for (const i in data.Pieces) if (data.Pieces[i].Size > (last.Pieces[i]?.Size || 0)) data.Arriving[i] = true
        }
        last = data
        if (live) setCache(data)
        delay = passive && !data.Torrent ? 3000 : data.Hybrid ? 600 : 100
      } catch {
        last = undefined
      }
      if (live) timer = setTimeout(poll, delay)
    }
    if (hash) poll()
    return () => {
      live = false
      clearTimeout(timer)
    }
  }, [hash, passive])

  return cache
}

export const useCreateCacheMap = cache => {
  const [cacheMap, setCacheMap] = useState([])

  useEffect(() => {
    const { PiecesCount, Pieces, Readers } = cache

    const map = []

    for (let i = 0; i < PiecesCount; i++) {
      const { Size, Length, Priority } = Pieces[i] || {}

      const newPiece = { id: i, percentage: (Size / Length) * 100 || 0, priority: Priority || 0 }

      Readers.forEach(r => {
        if (i === r.Reader) newPiece.isReader = true
        if (i >= r.Start && i < r.End) newPiece.isReaderRange = true
      })

      map.push(newPiece)
    }
    setCacheMap(map)
  }, [cache])

  return cacheMap
}

export const useGetSettings = () => {
  const [settings, setSettings] = useState()
  useEffect(() => {
    axios.post(settingsHost(), { action: 'get' }).then(({ data }) => setSettings(data))
  }, [])

  return settings
}
