/**
 * @module
 * Contains functions for optimized fetching of replaceable lists associated with a pubkey.
 */

import DataLoader, { BLANK_TTL } from './dataloader'
import type { NostrEvent } from '@nostr/tools/core'
import type { Filter } from '@nostr/tools/filter'
import type { SubCloser } from '@nostr/tools/abstract-pool'
import { AddressPointer, EventPointer } from '@nostr/tools/nip19'
import { normalizeURL } from '@nostr/tools/utils'

import { pool, label, filterPurgatory, relayPicker, replaceableStore } from './global'

import { METADATA_QUERY_RELAYS, RELAYLIST_RELAYS } from './defaults'
import { identity, isHex32 } from './utils'
import { ResolvedSet } from './sets'

let serial = 0

export const isFresh = Symbol('event was just downloaded or force-updated, not loaded from cache')

/**
 * Representation of a relay entry as found in a kind:10002 list.
 */
export type RelayItem = {
  url: string
  read: boolean
  write: boolean
}

/**
 * Representation of a thing that can be muted in a kind:10000 list.
 */
export type MutedEntity = {
  label: 'pubkey' | 'hashtag' | 'word' | 'thread'
  value: string
}

/**
 * A ListFetcher is a function that can be called to return a list of items, these items are parsed out from
 * the Nostr event according to a function given at the time of creation through makeListFetcher().
 *
 * Relays will be chosen smartly based on the pubkey and context: they will be a combination of relays given
 * at makeListFetcher() (generally "global indexer" relays like purplepag.es) and the target user's kind 10002
 * relays list.
 *
 * Results will be cached in memory, so it's safe to call it infinite times in a row with the same pubkey.
 *
 * It is also safe to call it with multiple different pubkeys, requests to the same relay will be batched together.
 *
 * @param refreshStyle controls cache behavior:
 *   - `true`: force re-fetch from relays, use cached value as placeholder
 *   - `false`: use cached only, never fetch
 *   - `NostrEvent`: use this event directly (bypass fetch), save it to cache
 *   - `null`: clear cache for this pubkey, return empty
 *   - `undefined`: default — use cached if fresh (<2 days), fetch if stale
 */
export type ListFetcher<I> = (
  pubkey: string,
  hints?: string[],
  refreshStyle?: boolean | NostrEvent | null,
  defaultItems?: I[],
) => Promise<ListResult<I>>

export type ListResult<I> = { event: NostrEvent | null; items: I[]; [isFresh]: boolean }

/**
 * A ListFetcher for kind:3 follow lists.
 */
export const loadFollowsList: ListFetcher<string> = makeListFetcher<string>(
  3,
  METADATA_QUERY_RELAYS,
  itemsFromTags<string>((tag: string[]): string | undefined => {
    if (tag.length >= 2 && tag[0] === 'p' && isHex32(tag[1])) {
      return tag[1]
    }
  }),
)

/**
 * Representation of a NIP-02 follow entry: ["p", <pubkey>, <relay>, <petname>].
 */
export type FollowItem = {
  pubkey: string
  relay?: string
  petname?: string
}

/**
 * Loads the kind:3 follow list (through loadFollowsList, so it shares its cache) and returns the full
 * NIP-02 entries, including the relay hint and petname when present.
 */
export async function fetchContacts(
  pubkey: string,
  hints?: string[],
  refreshStyle?: boolean | NostrEvent | null,
): Promise<FollowItem[]> {
  const { event } = await loadFollowsList(pubkey, hints, refreshStyle)
  if (!event) return []

  return itemsFromTags<FollowItem>((tag: string[]): FollowItem | undefined => {
    if (tag.length >= 2 && tag[0] === 'p' && isHex32(tag[1])) {
      let relay: string | undefined
      try {
        if (tag[2]) relay = normalizeURL(tag[2])
      } catch (_) {}
      return { pubkey: tag[1], relay, petname: tag[3] || undefined }
    }
  })(event)
}

/**
 * A ListFetcher for kind:10101 "good wiki authors" list
 */
export const loadWikiAuthors: ListFetcher<string> = makeListFetcher<string>(
  10101,
  [],
  itemsFromTags<string>((tag: string[]): string | undefined => {
    if (tag.length >= 2 && tag[0] === 'p' && isHex32(tag[1])) {
      return tag[1]
    }
  }),
)

/**
 * A ListFetcher for kind:10102 "good wiki relays" list
 */
export const loadWikiRelays: ListFetcher<string> = makeListFetcher<string>(
  10102,
  [],
  itemsFromTags<string>((tag: string[]): string | undefined => {
    if (tag.length >= 2 && tag[0] === 'relay') {
      return normalizeURL(tag[1])
    }
  }),
)

/**
 * A ListFetcher for kind:10021 "favorite follow sets" list
 */
export const loadFavoriteFollowSets: ListFetcher<AddressPointer> = makeListFetcher<AddressPointer>(
  10021,
  [],
  itemsFromTags<AddressPointer>((tag: string[]): AddressPointer | undefined => {
    if (tag.length >= 2 && tag[0] === 'a') {
      const spl = tag[1].split(':')
      if (!isHex32(spl[1]) || spl[0] !== '30000') return undefined
      return {
        identifier: spl.slice(2).join(':'),
        pubkey: spl[1],
        kind: parseInt(spl[0]),
        relays: tag[2] ? [tag[2]] : [],
      }
    }
  }),
)

/**
 * A ListFetcher for kind:10012 "favorite relays" list
 */
export const loadFavoriteRelays: ListFetcher<string | AddressPointer> = makeListFetcher<string | AddressPointer>(
  10012,
  [],
  itemsFromTags<string | AddressPointer>((tag: string[]): string | AddressPointer | undefined => {
    if (tag.length >= 2) {
      switch (tag[0]) {
        case 'relay':
          return normalizeURL(tag[1])
        case 'a':
          const spl = tag[1].split(':')
          if (!isHex32(spl[1]) || spl[0] !== '30002') return undefined
          return {
            identifier: spl.slice(2).join(':'),
            pubkey: spl[1],
            kind: parseInt(spl[0]),
            relays: tag[2] ? [tag[2]] : [],
          }
      }
    }
  }),
)

/**
 * A ListFetcher for kind:10002 relay lists.
 */
export const loadRelayList: ListFetcher<RelayItem> = makeListFetcher<RelayItem>(
  10002,
  RELAYLIST_RELAYS,
  itemsFromTags<RelayItem>((tag: string[]): RelayItem | undefined => {
    if (tag[0] !== 'r') return undefined

    if (tag.length === 2) {
      return { url: normalizeURL(tag[1]), read: true, write: true }
    } else if (tag[2] === 'read') {
      return { url: normalizeURL(tag[1]), read: true, write: false }
    } else if (tag[2] === 'write') {
      return { url: normalizeURL(tag[1]), read: false, write: true }
    }
  }),
)

/**
 * A ListFetcher for kind:10027 favorite scroll lists.
 */
export const loadFavoriteScrolls: ListFetcher<EventPointer> = makeListFetcher<EventPointer>(
  10027,
  [],
  itemsFromTags<EventPointer>((tag: string[]): EventPointer | undefined => {
    if (tag.length >= 2 && tag[0] === 'e' && isHex32(tag[1])) {
      return {
        id: tag[1],
        kind: 1227,
        relays: tag[2] ? [normalizeURL(tag[2])] : undefined,
        author: isHex32(tag[3]) ? tag[3] : undefined,
      }
    }
  }),
)

/**
 * A ListFetcher for kind:10000 mute lists.
 */
export const loadMuteList: ListFetcher<MutedEntity> = makeListFetcher<MutedEntity>(
  10000,
  [],
  itemsFromTags<MutedEntity>((tag: string[]): MutedEntity | undefined => {
    if (tag.length >= 2) {
      switch (tag[0]) {
        case 'p':
          if (isHex32(tag[1])) {
            return { label: 'pubkey', value: tag[1] }
          }
          break
        case 'e':
          if (isHex32(tag[1])) {
            return { label: 'thread', value: tag[1] }
          }
          break
        case 't':
          return { label: 'hashtag', value: tag[1] }
        case 'word':
          return { label: 'word', value: tag[1] }
      }
      return undefined
    }
  }),
)

export const loadBookmarks: ListFetcher<string> = makeListFetcher<string>(
  10003,
  [],
  itemsFromTags<string>((tag: string[]): string | undefined => {
    if (tag.length >= 2 && (tag[0] === 'e' || tag[0] === 'a') && tag[1]) {
      return tag[1]
    }
  }),
)

export const loadBlossomServers: ListFetcher<string> = makeListFetcher<string>(
  10063,
  [],
  itemsFromTags<string>((tag: string[]): string | undefined => {
    if (tag[0] === 'server' && tag[1]) {
      return 'http' + normalizeURL(tag[1]).substring(2 /* 'ws' */)
    }
  }),
)

export type Emoji = {
  shortcode: string
  url: string
}

export const loadEmojis: ListFetcher<Emoji | AddressPointer> = makeListFetcher<Emoji | AddressPointer>(
  10030,
  [],
  itemsFromTags<Emoji | AddressPointer>((tag: string[]): Emoji | AddressPointer | undefined => {
    if (tag.length < 2) return
    if (tag[0] === 'a') {
      const spl = tag[1].split(':')
      if (!isHex32(spl[1]) || spl[0] !== '30030') return undefined
      return {
        identifier: spl.slice(2).join(':'),
        pubkey: spl[1],
        kind: parseInt(spl[0]),
        relays: tag[2] ? [tag[2]] : [],
      }
    }
    if (tag.length < 3 || tag[0] !== 'emoji') return undefined
    return { shortcode: tag[1], url: tag[2] }
  }),
)

export const loadPins: ListFetcher<string> = makeListFetcher<string>(
  10001,
  [],
  itemsFromTags<string>((tag: string[]): string | undefined => {
    if (tag.length >= 2 && tag[0] === 'e' && tag[1]) {
      return tag[1]
    }
  }),
)

/**
 * A ListFetcher for kind:10006 blocked relays list
 */
export const loadBlockedRelays: ListFetcher<string> = makeListFetcher<string>(
  10006,
  [],
  itemsFromTags<string>((tag: string[]): string | undefined => {
    if (tag.length >= 2 && tag[0] === 'relay') {
      return normalizeURL(tag[1])
    }
  }),
)

/**
 * A ListFetcher for kind:10007 search relays list
 */
export const loadSearchRelays: ListFetcher<string> = makeListFetcher<string>(
  10007,
  [],
  itemsFromTags<string>((tag: string[]): string | undefined => {
    if (tag.length >= 2 && tag[0] === 'relay') {
      return normalizeURL(tag[1])
    }
  }),
)

/**
 * A ListFetcher for kind:10008 profile badges list
 */
export const loadProfileBadges: ListFetcher<string | AddressPointer> = makeListFetcher<string | AddressPointer>(
  10008,
  [],
  itemsFromTags<string | AddressPointer>((tag: string[]): string | AddressPointer | undefined => {
    if (tag.length >= 2) {
      if (tag[0] === 'a') {
        const spl = tag[1].split(':')
        if (!isHex32(spl[1])) return undefined
        return {
          identifier: spl.slice(2).join(':'),
          pubkey: spl[1],
          kind: parseInt(spl[0]),
          relays: tag[2] ? [tag[2]] : [],
        }
      } else if (tag[0] === 'e' && isHex32(tag[1])) {
        return tag[1]
      }
    }
  }),
)

export type SimpleGroupItem = {
  groupId: string
  relay: string
  name?: string
}

/**
 * A ListFetcher for kind:10009 simple groups list
 */
export const loadSimpleGroups: ListFetcher<SimpleGroupItem> = makeListFetcher<SimpleGroupItem>(
  10009,
  [],
  itemsFromTags<SimpleGroupItem>((tag: string[]): SimpleGroupItem | undefined => {
    if (tag.length >= 3 && tag[0] === 'group') {
      return { groupId: tag[1], relay: normalizeURL(tag[2]), name: tag[3] || undefined }
    }
  }),
)

/**
 * A ListFetcher for kind:10017 git authors list
 */
export const loadGitAuthors: ListFetcher<string> = makeListFetcher<string>(
  10017,
  [],
  itemsFromTags<string>((tag: string[]): string | undefined => {
    if (tag.length >= 2 && tag[0] === 'p' && isHex32(tag[1])) {
      return tag[1]
    }
  }),
)

/**
 * A ListFetcher for kind:10018 git repositories list
 */
export const loadGitRepositories: ListFetcher<string> = makeListFetcher<string>(
  10018,
  [],
  itemsFromTags<string>((tag: string[]): string | undefined => {
    if (tag.length >= 2 && tag[0] === 'a' && tag[1]) {
      return tag[1]
    }
  }),
)

/**
 * A ListFetcher for kind:10020 media follows list
 */
export const loadMediaFollows: ListFetcher<string> = makeListFetcher<string>(
  10020,
  [],
  itemsFromTags<string>((tag: string[]): string | undefined => {
    if (tag.length >= 2 && tag[0] === 'p' && isHex32(tag[1])) {
      return tag[1]
    }
  }),
)

/**
 * A ListFetcher for kind:10050 DM relays list
 */
export const loadDMRelays: ListFetcher<string> = makeListFetcher<string>(
  10050,
  [],
  itemsFromTags<string>((tag: string[]): string | undefined => {
    if (tag.length >= 2 && tag[0] === 'relay') {
      return normalizeURL(tag[1])
    }
  }),
)

/**
 * A ListFetcher for kind:10054 favorite podcasts list
 */
export const loadFavoritePodcasts: ListFetcher<string> = makeListFetcher<string>(
  10054,
  [],
  itemsFromTags<string>((tag: string[]): string | undefined => {
    if (tag.length >= 2) {
      if (tag[0] === 'p' && isHex32(tag[1])) {
        return tag[1]
      } else if (tag[0] === 'url') {
        return tag[1]
      }
    }
  }),
)

/**
 * A ListFetcher for kind:10064 authored podcasts list
 */
export const loadAuthoredPodcasts: ListFetcher<string> = makeListFetcher<string>(
  10064,
  [],
  itemsFromTags<string>((tag: string[]): string | undefined => {
    if (tag.length >= 2 && tag[0] === 'p' && isHex32(tag[1])) {
      return tag[1]
    }
  }),
)

/**
 * A ListFetcher for kind:10992 installed slash commands list (pointers to kind:31992 slash command definitions)
 */
export const loadInstalledSlashCommandsList: ListFetcher<AddressPointer> = makeListFetcher<AddressPointer>(
  10992,
  [],
  itemsFromTags<AddressPointer>((tag: string[]): AddressPointer | undefined => {
    if (tag.length >= 2 && tag[0] === 'a') {
      const spl = tag[1].split(':')
      if (!isHex32(spl[1]) || spl[0] !== '31992') return undefined
      return {
        identifier: spl.slice(2).join(':'),
        pubkey: spl[1],
        kind: 31992,
        relays: tag[2] ? [tag[2]] : [],
      }
    }
  }),
)

/**
 * itemsFromTags turns a function that parses a single tag into a function that parses all the tags of an event.
 * Tags for which the given function returns undefined or throws (e.g. because of an invalid URL) are skipped.
 */
export function itemsFromTags<I>(
  tagProcessor: (tag: string[]) => I | undefined,
): (event: NostrEvent | undefined) => I[] {
  const safeProcessor = (tag: string[]): I | undefined => {
    try {
      return tagProcessor(tag)
    } catch {
      return undefined
    }
  }

  return (event: NostrEvent | undefined) => {
    const items = event ? event.tags.map(safeProcessor).filter(identity) : []
    return items as I[]
  }
}

/**
 * makeListFetcher is the function used to create a ListFetcher which should then be used throughout the rest of
 * an application's lifetime.
 *
 * It is generally suited to abstract loading and fetching of NIP-51 lists.
 *
 * Take a look at the loadFollowsList and and loadRelayList implementations for more insight on how to use this.
 */
export function makeListFetcher<I>(
  kind: number,
  hardcodedRelays: string[],
  process: (event: NostrEvent | undefined) => I[],
): ListFetcher<I> {
  type Request = { target: string; relays: string[]; refreshStyle?: boolean | NostrEvent; defaultItems?: I[] }

  const dataloader = new DataLoader<Request, Promise<ListResult<I>> | ListResult<I>, string>(
    requests =>
      new Promise(async (resolve, reject) => {
        const toFetch: {
          [target: string]: {
            req: Request & { index: number }
            resolve: (result: ListResult<I> | Promise<ListResult<I>>) => void
            resolved: boolean
          }
        } = {}
        const pendingSaves: Promise<boolean>[] = []
        const now = Math.round(Date.now() / 1000)

        // try to get from store first -- also set up the results array with defaults
        // use 3-tuple with empty dtag to get single event return type
        let stored: [number, NostrEvent][]
        try {
          stored = (await replaceableStore.loadReplaceables(
            requests.map(r => [kind, r.target, ''] as [number, string, string]),
          )) as [number, NostrEvent][]
        } catch (err) {
          // this rejects all the requests in the batch and removes them from the memory cache
          reject(err as Error)
          return
        }

        const loadOne = (
          req: Request & { index: number },
          [lastAttempt, storedEvent]: [number, NostrEvent],
        ): ListResult<I> | Promise<ListResult<I>> => {
          if (typeof req.refreshStyle === 'object') {
            // we have the event right here, so just use it
            const final = { event: req.refreshStyle, items: process(req.refreshStyle), [isFresh]: true }
            pendingSaves.push(
              replaceableStore.saveEvent(req.refreshStyle, { lastAttempt: now }).catch(err => {
                console.error('Failed to save kind', kind, 'for', req.target, err)
                return false
              }),
            )
            return final
          } else if (!storedEvent) {
            // we don't have anything for this key, fill in with a placeholder
            if (req.refreshStyle !== false) {
              return new Promise(resolve => {
                toFetch[req.target] = { req, resolve, resolved: false }
              })
            } else {
              // nothing was fetched, so don't let this prevent future calls from fetching
              dataloader.clear(req)
              return { items: req.defaultItems || [], event: null, [isFresh]: false }
            }
          } else if (req.refreshStyle === true || !lastAttempt || lastAttempt < now - 60 * 60 * 24 * 2) {
            // we have something but it's old (2 days), so we will use it but still try to fetch a new version
            const good = { event: storedEvent, items: process(storedEvent), [isFresh]: false }
            if (req.refreshStyle !== false) {
              return new Promise(resolve => {
                resolve(good)
                toFetch[req.target] = { req, resolve, resolved: true }
              })
            } else {
              return good
            }
          } else {
            // this one is so good we won't try to fetch it again
            return { event: storedEvent, items: process(storedEvent), [isFresh]: false }
          }
        }

        // errors here must only affect the request that caused them, never the rest of the batch
        const results = stored.map((entry, i): ListResult<I> | Promise<ListResult<I>> | Error => {
          const req = requests[i] as Request & { index: number }
          req.index = i
          try {
            return loadOne(req, entry)
          } catch (err) {
            dataloader.clear(req)
            return err instanceof Error ? err : new Error(String(err))
          }
        })

        // wait for pendingSaves (from when an event is passed through refreshStyle)
        if (pendingSaves.length > 0) await Promise.all(pendingSaves)

        // resolve immediately (pending reqs will return a promise thus resolve later)
        resolve(results)

        if (Object.keys(toFetch).length === 0) {
          return
        }

        // resolve promises for targets that didn't receive any events with their placeholder data
        const resolveBlanks = () => {
          for (const entry of Object.values(toFetch)) {
            if (entry.resolved) continue
            entry.resolved = true
            dataloader.expire(entry.req, BLANK_TTL)
            entry.resolve({ items: entry.req.defaultItems || [], event: null, [isFresh]: false })
          }
        }

        const filterByRelay: { [url: string]: Filter } = {}
        for (const {
          req: { target, relays: reqRelays },
        } of Object.values(toFetch)) {
          const relays = (reqRelays || []).slice(0, 4).filter(Boolean)
          if (hardcodedRelays.length > 0) {
            do {
              const pick = randomPick(hardcodedRelays)
              if (!pick) break
              relays.push(pick)
            } while (relays.length < 3)
          }
          for (let j = 0; j < relays.length; j++) {
            const url = relays[j]
            if (!url) continue
            let filter = filterByRelay[url]
            if (!filter) {
              filter = { kinds: [kind], authors: [] }
              filterByRelay[url] = filter
            }
            filter.authors?.push(target)
          }
        }

        // with no relays to ask the subscription would never close, so resolve with placeholders now
        if (Object.keys(filterByRelay).length === 0) {
          resolveBlanks()
          return
        }

        try {
          let handle: SubCloser | undefined

          handle = pool.subscribeMap(
            Object.entries(filterByRelay).map(([url, filter]) => ({ url, filter })),
            {
              label: `${label ? label + ':' : ''}kind:${kind}:batch(${Object.keys(toFetch).length})`,
              onevent(evt) {
                const entry = toFetch[evt.pubkey]
                if (!entry) return

                if (!entry.resolved) {
                  entry.resolved = true
                  try {
                    entry.resolve({ event: evt, items: process(evt), [isFresh]: true })
                  } catch (err) {
                    // the parser can't handle this event, same as when that happens with a stored event
                    dataloader.clear(entry.req)
                    entry.resolve(Promise.reject(err))
                    return
                  }
                }
                // a stale stored list was already handed out (resolved from the start):
                // save what came anyway, the store keeps the newest
                replaceableStore.saveEvent(evt, { lastAttempt: now })
              },
              oneose() {
                handle?.close()
              },
              async onclose() {
                const blanks = Object.values(toFetch).filter(({ resolved }) => !resolved)
                resolveBlanks()

                for (const { req } of blanks) {
                  // save blank events for targets that didn't receive any events (they won't be really saved)
                  replaceableStore.saveEvent(
                    {
                      id: '0'.repeat(64),
                      pubkey: req.target,
                      kind: kind,
                      sig: '0'.repeat(128),
                      tags: [],
                      created_at: 0,
                      content: '',
                    },
                    { lastAttempt: now },
                  )
                }
              },
            },
          )
        } catch (err) {
          // results were already handed out at this point, so all we can do is settle the pending ones
          console.error('Failed to fetch kind', kind, err)
          resolveBlanks()
        }
      }),
    {
      cacheKeyFn: req => req.target,
      transformCacheHit(v) {
        v[isFresh] = false
        return v
      },
    },
  )

  return async function (
    pubkey: string,
    hints: string[] = [],
    refreshStyle?: boolean | NostrEvent | null,
    defaultItems?: I[],
  ): Promise<ListResult<I>> {
    if (refreshStyle === null) {
      // refreshStyle === null: reset cache and return empty
      await replaceableStore.deleteReplaceable(kind, pubkey)
      dataloader._cacheMap.delete(pubkey)
      return { items: defaultItems || [], event: null, [isFresh]: true }
    }
    let relays: string[] = [...hints]

    if (kind === 10002) {
      const req = { target: pubkey, relays, refreshStyle, defaultItems }
      if (refreshStyle) dataloader.clear(req)
      return await dataloader.load(req)
    } else {
      const rl = await loadRelayList(pubkey, hints)
      relays.push(...relayPicker(filterPurgatory(rl.items, kind), kind))

      const req = { target: pubkey, relays, refreshStyle, defaultItems }
      if (refreshStyle) dataloader.clear(req)

      return await dataloader.load(req)
    }
  }
}

function randomPick<L>(list: L[]): L {
  return list[serial++ % list.length]
}

async function loadAddressableSets<I>(
  addressItems: AddressPointer[],
  process: (event: NostrEvent | undefined) => I[],
  refreshStyle: boolean | NostrEvent | null | undefined,
): Promise<Map<string, ResolvedSet<I>>> {
  if (addressItems.length === 0) return new Map()

  const now = Math.round(Date.now() / 1000)
  const TWO_DAYS = 60 * 60 * 24 * 2

  const stored = (await replaceableStore.loadReplaceables(addressItems.map(i => [i.kind, i.pubkey, i.identifier]))) as [
    number | undefined,
    NostrEvent | undefined,
  ][]

  const buildResolved = (item: AddressPointer, event: NostrEvent | null): ResolvedSet<I> => ({
    pointer: item,
    event,
    items: event ? process(event) : [],
    title: event ? (event.tags.find(t => t[0] === 'title')?.[1] ?? event.tags.find(t => t[0] === 'd')?.[1] ?? '') : '',
    image: event?.tags.find(t => t[0] === 'image')?.[1],
    description: event?.tags.find(t => t[0] === 'description')?.[1],
  })

  const keyOf = (i: AddressPointer) => i.identifier + i.pubkey + i.kind
  const resolved = new Map<string, ResolvedSet<I>>()
  const toFetch: { item: AddressPointer; hasStored: boolean }[] = []

  for (let idx = 0; idx < addressItems.length; idx++) {
    const item = addressItems[idx]
    const [lastAttempt, storedEvent] = stored[idx]
    const key = keyOf(item)

    const fetchIt = refreshStyle === true || (refreshStyle !== false && (!lastAttempt || lastAttempt < now - TWO_DAYS))
    if (storedEvent) {
      resolved.set(key, buildResolved(item, storedEvent))
      if (fetchIt) toFetch.push({ item, hasStored: true })
    } else {
      if (fetchIt) toFetch.push({ item, hasStored: false })
      else resolved.set(key, buildResolved(item, null))
    }
  }

  if (toFetch.length === 0) return resolved

  // group by kind+author
  const groups = new Map<string, { kind: number; pubkey: string; items: typeof toFetch }>()
  for (const f of toFetch) {
    const k = f.item.kind + ':' + f.item.pubkey
    let g = groups.get(k)
    if (!g) {
      g = { kind: f.item.kind, pubkey: f.item.pubkey, items: [] }
      groups.set(k, g)
    }
    g.items.push(f)
  }

  // fetch each group from relays
  const waitPromises: Promise<void>[] = []
  for (const g of groups.values()) {
    const promise = (async () => {
      const sample = g.items[0].item
      const rl = await loadRelayList(g.pubkey, sample.relays || [])
      const relays = [...(sample.relays || []), ...relayPicker(filterPurgatory(rl.items, g.kind), g.kind)].slice(0, 4)

      const dTags = [...new Set(g.items.map(f => f.item.identifier))]
      const filter: Filter = { kinds: [g.kind], authors: [g.pubkey], '#d': dTags }

      // with no relays to ask the subscription would never close, so resolve these as empty now
      if (relays.length === 0) {
        for (const f of g.items) {
          const key = keyOf(f.item)
          if (!resolved.has(key)) resolved.set(key, buildResolved(f.item, null))
        }
        return
      }

      return new Promise<void>(resolveGroup => {
        try {
          const savesToAwait: Promise<boolean>[] = []
          pool.subscribeManyEose(relays, filter, {
            label: `${label ? label + ':' : ''}kind:${g.kind}:${g.pubkey.slice(0, 8)}(${g.items.length})`,
            onevent(evt) {
              if (evt.pubkey !== g.pubkey) return
              const dTag = evt.tags.find(t => t[0] === 'd')?.[1] || ''
              const item = g.items.find(f => f.item.identifier === dTag)?.item
              if (!item) return

              const key = keyOf(item)
              const existing = resolved.get(key)
              if (!existing || !existing.event || existing.event.created_at < evt.created_at) {
                resolved.set(key, buildResolved(item, evt))
                savesToAwait.push(replaceableStore.saveEvent(evt, { lastAttempt: now }))
              }
            },
            async onclose() {
              for (const f of g.items) {
                const key = keyOf(f.item)
                if (resolved.has(key)) continue

                // resolve this as empty
                resolved.set(key, buildResolved(f.item, null))

                // mark as attempted so we don't refetch for a while
                replaceableStore.saveEvent(
                  {
                    id: '0'.repeat(64),
                    pubkey: g.pubkey,
                    kind: g.kind,
                    sig: '0'.repeat(128),
                    tags: [],
                    created_at: 0,
                    content: '',
                  },
                  { lastAttempt: now },
                )
              }
              await Promise.all(savesToAwait)
              resolveGroup()
            },
          })
        } catch (err) {
          for (const f of g.items) {
            const key = keyOf(f.item)
            if (!resolved.has(key)) resolved.set(key, buildResolved(f.item, null))

            replaceableStore.saveEvent(
              {
                id: '0'.repeat(64),
                pubkey: g.pubkey,
                kind: g.kind,
                sig: '0'.repeat(128),
                tags: [],
                created_at: 0,
                content: '',
              },
              { lastAttempt: now },
            )
          }
          resolveGroup()
        }
      })
    })()

    // only wait if at least one item has no stored data — otherwise the resolved
    // map already has everything and the background fetch just refreshes the store
    if (g.items.some(i => !i.hasStored)) {
      waitPromises.push(promise)
    }
  }

  if (waitPromises.length > 0) {
    await Promise.all(waitPromises)
  }

  return resolved
}

export async function fetchFavoriteRelaysWithSets(
  pubkey: string,
  hints?: string[],
  refreshStyle?: boolean | NostrEvent | null,
): Promise<Array<string | ResolvedSet<string>>> {
  const { items } = await loadFavoriteRelays(pubkey, hints, refreshStyle)

  const process = itemsFromTags<string>((tag: string[]): string | undefined => {
    if (tag.length < 2 || tag[0] !== 'relay') return undefined
    return normalizeURL(tag[1])
  })

  const addressItems = items.filter((i): i is AddressPointer => typeof i !== 'string' && 'identifier' in i)
  const resolved = await loadAddressableSets(addressItems, process, refreshStyle)

  return items.map(i => {
    if (typeof i !== 'string' && 'identifier' in i) {
      return resolved.get(i.identifier + i.pubkey + i.kind)!
    }
    return i
  })
}

export async function fetchEmojisWithSets(
  pubkey: string,
  hints?: string[],
  refreshStyle?: boolean | NostrEvent | null,
): Promise<Array<Emoji | ResolvedSet<Emoji>>> {
  const { items } = await loadEmojis(pubkey, hints, refreshStyle)

  const process = itemsFromTags<Emoji>((tag: string[]): Emoji | undefined => {
    if (tag.length < 3 || tag[0] !== 'emoji') return undefined
    return { shortcode: tag[1], url: tag[2] }
  })

  const addressItems = items.filter((i): i is AddressPointer => 'identifier' in i)
  const resolved = await loadAddressableSets(addressItems, process, refreshStyle)

  return items.map(i => {
    if ('identifier' in i) {
      return resolved.get(i.identifier + i.pubkey + i.kind)!
    }
    return i
  })
}

export async function fetchFavoriteFollowSetsWithSets(
  pubkey: string,
  hints?: string[],
  refreshStyle?: boolean | NostrEvent | null,
): Promise<Array<ResolvedSet<string>>> {
  const { items } = await loadFavoriteFollowSets(pubkey, hints, refreshStyle)

  const process = itemsFromTags<string>((tag: string[]): string | undefined => {
    if (tag.length >= 2 && tag[0] === 'p' && isHex32(tag[1])) {
      return tag[1]
    }
  })

  const resolved = await loadAddressableSets(items, process, refreshStyle)

  return items.map(i => resolved.get(i.identifier + i.pubkey + i.kind)!)
}

/**
 * An argument declared by a kind:31992 slash command definition through an `arg` tag.
 */
export type SlashCommandArg = {
  name: string
  type: string
  required: boolean
  label?: string
  choices: string[]
}

/**
 * A parsed kind:31992 slash command definition.
 */
export type SlashCommand = {
  pointer: AddressPointer
  event: NostrEvent
  pubkey: string
  d: string
  command: string
  title?: string
  description?: string
  args: SlashCommandArg[]
  scopes: string[]
  ignores: string[]
}

/**
 * Loads the kind:10992 installed slash commands list and fetches each referenced kind:31992 definition,
 * returning them parsed. Definitions that couldn't be found or that have no `command` tag are skipped.
 */
export async function fetchInstalledSlashCommands(
  pubkey: string,
  hints?: string[],
  refreshStyle?: boolean | NostrEvent | null,
): Promise<SlashCommand[]> {
  const { items } = await loadInstalledSlashCommandsList(pubkey, hints, refreshStyle)

  const process = (event: NostrEvent | undefined): Omit<SlashCommand, 'pointer'>[] => {
    if (!event) return []

    const parsed: Omit<SlashCommand, 'pointer'> = {
      event,
      pubkey: event.pubkey,
      d: '',
      command: '',
      args: [],
      scopes: [],
      ignores: [],
    }

    for (const tag of event.tags) {
      switch (tag[0]) {
        case 'd':
          parsed.d = tag[1] ?? ''
          break
        case 'command':
          parsed.command = tag[1] ?? ''
          break
        case 'title':
          parsed.title = tag[1]
          break
        case 'description':
          parsed.description = tag[1]
          break
        case 'arg':
          parsed.args.push({
            name: tag[1] ?? '',
            type: tag[2] ?? 'text',
            required: tag[3] === 'required',
            label: tag[4],
            choices: tag.slice(5),
          })
          break
        case 's':
          if (tag[1]) parsed.scopes.push(tag[1])
          break
        case 'ignore':
          if (tag[1]) parsed.ignores.push(tag[1])
          break
      }
    }

    return parsed.command ? [parsed] : []
  }

  const resolved = await loadAddressableSets(items, process, refreshStyle)

  const commands: SlashCommand[] = []
  for (const i of items) {
    const parsed = resolved.get(i.identifier + i.pubkey + i.kind)?.items[0]
    if (parsed) commands.push({ pointer: i, ...parsed })
  }
  return commands
}
