/**
 * @module
 * Contains functions for optimized fetching of addressable lists associated with a pubkey.
 */

import type { NostrEvent } from '@nostr/tools/core'
import type { Filter } from '@nostr/tools/filter'
import type { SubCloser } from '@nostr/tools/abstract-pool'

import DataLoader, { BLANK_TTL } from './dataloader'

import { pool, label, filterPurgatory, relayPicker, replaceableStore } from './global'
import { normalizeURL } from '@nostr/tools/utils'
import { AddressPointer } from '@nostr/tools/nip19'

import { isHex32 } from './utils'
import { Emoji, itemsFromTags, loadRelayList } from './lists'

export type ResolvedSet<I> = {
  pointer: AddressPointer
  event: NostrEvent | null
  items: I[]
  title: string
  image?: string
  description?: string
}

/**
 * A SetFetcher is a function that can be called to return a map of items indexed by d-tag,
 * where each value contains the event and parsed items.
 */
export type SetFetcher<I> = (pubkey: string, hints?: string[], forceUpdate?: boolean) => Promise<SetResult<I>>

export type SetResult<I> = {
  [dTag: string]: ResolvedSet<I>
}

/**
 * A SetFetcher for kind:30000 follow sets.
 */
export const loadFollowSets: SetFetcher<string> = makeSetFetcher<string>(
  30000,
  itemsFromTags<string>((tag: string[]): string | undefined => {
    if (tag.length >= 2 && tag[0] === 'p' && isHex32(tag[1])) {
      return tag[1]
    }
  }),
)

/**
 * A SetFetcher for kind:39089 follow packs.
 */
export const loadFollowPacks: SetFetcher<string> = makeSetFetcher<string>(
  39089,
  itemsFromTags<string>((tag: string[]): string | undefined => {
    if (tag.length >= 2 && tag[0] === 'p' && isHex32(tag[1])) {
      return tag[1]
    }
  }),
)

/**
 * A SetFetcher for kind:30002 relay sets.
 */
export const loadRelaySets: SetFetcher<string> = makeSetFetcher<string>(
  30002,
  itemsFromTags<string>((tag: string[]): string | undefined => {
    if (tag.length >= 2 && tag[0] === 'relay') {
      return normalizeURL(tag[1])
    }
  }),
)

export const loadEmojiSets: SetFetcher<Emoji> = makeSetFetcher<Emoji>(
  30002,
  itemsFromTags<Emoji>((tag: string[]): Emoji | undefined => {
    if (tag.length < 3 || tag[0] !== 'emoji') return undefined
    return { shortcode: tag[1], url: tag[2] }
  }),
)

/**
 * makeSetFetcher is similar to makeListFetcher but handles multiple events per pubkey,
 * differentiated by their "d" tag values.
 */
export function makeSetFetcher<I>(kind: number, process: (event: NostrEvent) => I[]): SetFetcher<I> {
  type Request = { target: string; relays: string[]; forceUpdate?: boolean }

  // a set that can't be parsed is skipped, so it doesn't affect other sets or other pubkeys
  const buildSet = (dTag: string, evt: NostrEvent): ResolvedSet<I> | undefined => {
    try {
      return {
        pointer: { identifier: dTag, pubkey: evt.pubkey, kind },
        event: evt,
        items: process(evt),
        title: (evt.tags.find(t => t[0] === 'title')?.[1] ?? dTag) || '',
        image: evt.tags.find(t => t[0] === 'image')?.[1],
        description: evt.tags.find(t => t[0] === 'description')?.[1],
      }
    } catch (err) {
      console.error('Failed to parse set', evt, err)
      return undefined
    }
  }

  const dataloader = new DataLoader<Request, Promise<SetResult<I>> | SetResult<I>, string>(
    requests =>
      new Promise(async (resolve, reject) => {
        const toFetch: {
          [target: string]: {
            req: Request & { index: number }
            resolve: (result: SetResult<I>) => void
            resolved: boolean
            since: number // it will be 0 if we are force-updating
            result?: SetResult<I>
          }
        } = {}
        let now = Math.round(Date.now() / 1000)

        // try to get from store first -- 2-tuple returns all events for 3xxxx kinds as bundle
        let stored: [number, NostrEvent[]][]
        try {
          stored = (await replaceableStore.loadReplaceables(
            requests.map(r => [kind, r.target] as [number, string]),
          )) as [number, NostrEvent[]][]
        } catch (err) {
          // this rejects all the requests in the batch and removes them from the memory cache
          reject(err as Error)
          return
        }

        let results = stored.map(([lastAttempt, events], i): SetResult<I> | Promise<SetResult<I>> => {
          const req = requests[i] as Request & { index: number }
          req.index = i

          // build SetResult from stored events
          const result: SetResult<I> = {}
          for (const evt of events) {
            const dTag = evt.tags.find(t => t[0] === 'd')?.[1] || ''
            const existing = result[dTag]
            if (!existing || existing.event!.created_at < evt.created_at) {
              const set = buildSet(dTag, evt)
              if (set) result[dTag] = set
            }
          }

          if (Object.keys(result).length === 0) {
            // we don't have anything for this key, fill in with empty object
            if (req.forceUpdate === false) {
              // nothing was fetched, so don't let this prevent future calls from fetching
              dataloader.clear(req)
              return {}
            } else
              return new Promise(resolve => {
                toFetch[req.target] = {
                  req,
                  resolve,
                  resolved: false,
                  // the last attempt may have failed, so using it here could prevent us from ever finding old sets
                  since: 0,
                }
              })
          } else if (req.forceUpdate || !lastAttempt || lastAttempt < now - 60 * 60 * 24 * 2) {
            // we have something but it's old (2 days), so we will use it but still try to fetch new versions
            if (req.forceUpdate === false) return result
            else
              return new Promise(resolve => {
                resolve(result)
                toFetch[req.target] = {
                  req,
                  resolve,
                  resolved: true,
                  result,
                  since: req.forceUpdate === true ? 0 : lastAttempt,
                }
              })
          } else {
            // this one is so good we won't try to fetch it again
            return result
          }
        })

        // resolve immediately (pending reqs will return a promise thus resolve later)
        resolve(results)

        if (Object.keys(toFetch).length === 0) return

        // resolve pending fetches with the accumulated result (or empty)
        const resolvePending = () => {
          for (const entry of Object.values(toFetch)) {
            if (entry.resolved) continue
            entry.resolved = true
            if (!entry.result || Object.keys(entry.result).length === 0) dataloader.expire(entry.req, BLANK_TTL)
            entry.resolve(entry.result || {})
          }
        }

        const filterByRelay: { [url: string]: Filter } = {}
        for (const {
          req: { target, relays: reqRelays },
        } of Object.values(toFetch)) {
          const relays = reqRelays.slice(0, Math.min(4, reqRelays.length))
          for (let j = 0; j < relays.length; j++) {
            const url = relays[j]
            let filter = filterByRelay[url]
            if (!filter) {
              filter = { kinds: [kind], authors: [] }
              filterByRelay[url] = filter
            }
            filter.authors?.push(target)
          }
        }

        // set since on each relay filter: minimum lastAttempt across targets for each relay
        for (const filter of Object.values(filterByRelay)) {
          let minSince: number | undefined
          for (const author of filter.authors || []) {
            const since = toFetch[author].since || 0
            if (minSince === undefined || since < minSince) minSince = since
          }

          if (minSince) {
            filter.since = minSince
          }
        }

        // with no relays to ask the subscription would never close, so resolve with what we have now
        if (Object.keys(filterByRelay).length === 0) {
          resolvePending()
          return
        }

        try {
          let handle: SubCloser | undefined
          const savesToAwait: Promise<boolean>[] = []
          const pubkeysThatReceivedEvents: Set<string> = new Set()

          handle = pool.subscribeMap(
            Object.entries(filterByRelay).map(([url, filter]) => ({ url, filter })),
            {
              label: `${label ? label + ':' : ''}kind:${kind}:batch(${Object.keys(toFetch).length})`,
              onevent(evt) {
                const entry = toFetch[evt.pubkey]
                if (!entry) return

                // merge into existing result
                const dTag = evt.tags.find(t => t[0] === 'd')?.[1] || ''
                entry.result = entry.result || {}

                const existing = entry.result[dTag]
                if (!existing || existing.event!.created_at < evt.created_at) {
                  const set = buildSet(dTag, evt)
                  if (!set) return
                  entry.result[dTag] = set
                  savesToAwait.push(replaceableStore.saveEvent(evt, { lastAttempt: now }))
                  pubkeysThatReceivedEvents.add(evt.pubkey)
                }
              },
              oneose() {
                handle?.close()
              },
              async onclose() {
                const pending = Object.values(toFetch).filter(({ resolved }) => !resolved)
                resolvePending()

                for (const { req } of pending) {
                  // for pubkeys that didn't receive any events, update lastAttempt so we don't keep retrying
                  if (!pubkeysThatReceivedEvents.has(req.target)) {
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
                }

                await Promise.all(savesToAwait)
              },
            },
          )
        } catch (err) {
          // results were already handed out at this point, so all we can do is settle the pending ones
          console.error('Failed to fetch kind', kind, err)
          resolvePending()
        }
      }),
    {
      cacheKeyFn: req => req.target,
    },
  )

  return async function (pubkey: string, hints: string[] = [], forceUpdate?: boolean): Promise<SetResult<I>> {
    let relays: string[] = [...hints]

    const rl = await loadRelayList(pubkey, hints)
    relays.push(...relayPicker(filterPurgatory(rl.items, kind), kind))

    const req = { target: pubkey, relays, forceUpdate }

    if (forceUpdate) {
      dataloader.clear(req)
    }

    return await dataloader.load(req)
  }
}
