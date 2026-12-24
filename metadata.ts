/**
 * @module
 * Contains types and a function for optimized loading of profile metadata for any pubkey.
 */

import LRUCache from '@fiatjaf/lru-cache/lru-cache'

import DataLoader from './dataloader'
import type { NostrEvent } from '@nostr/tools/pure'
import { decode, npubEncode, ProfilePointer } from '@nostr/tools/nip19'

import { pool, label, filterPurgatory, relayPicker, replaceableStore } from './global'
import { METADATA_QUERY_RELAYS } from './defaults'
import { loadRelayList } from './lists'
import { SubCloser } from '@nostr/tools/abstract-pool'

let next = 0

// when we fail to find a profile (which may be just a temporary relay failure) the blank result is only kept
// in memory for this long (in milliseconds), after that the next call will try to fetch it again
const BLANK_TTL = 60 * 1000
const blankSince = new LRUCache<string, number | undefined>(2000)

/**
 * ProfileMetadata contains information directly parsed from a kind:0 content. nip05 is not verified.
 */
export type ProfileMetadata = {
  name?: string
  picture?: string
  about?: string
  display_name?: string
  website?: string
  banner?: string
  nip05?: string
  lud16?: string
  lud06?: string
}

/**
 * An object containing all necessary information available about a Nostr user.
 *
 * Users for whom no information is unknown will generally have just a pubkey and npub, and shortName
 * will be an ugly short string based on the npub.
 */
export type NostrUser = {
  pubkey: string
  npub: string
  shortName: string
  image?: string
  metadata: ProfileMetadata
  lastUpdated: number
}

/**
 * Generates a placeholder for when we (still) don't have any information about a user.
 */
export function bareNostrUser(input: string): NostrUser {
  let npub: string
  let pubkey: string
  if (input.startsWith('npub1')) {
    let { data } = decode(input)
    pubkey = data as string
    npub = input
  } else if (input.startsWith('nprofile')) {
    let { data } = decode(input)
    pubkey = (data as ProfilePointer).pubkey
    npub = npubEncode(pubkey)
  } else {
    pubkey = input
    npub = npubEncode(input)
  }
  return {
    pubkey,
    npub,
    shortName: npub.substring(0, 8) + '…' + npub.substring(59),
    metadata: {},
    lastUpdated: 0,
  }
}

export type NostrUserRequest = {
  pubkey: string
  relays?: string[]
  refreshStyle?: boolean | NostrEvent | null
}

/**
 * loadNostrUser uses the same approach as ListFetcher -- caching, baching requests etc -- but for profiles
 * based on kind:0.
 */
export async function loadNostrUser(request: NostrUserRequest | string): Promise<NostrUser> {
  if (typeof request !== 'string') {
    if (request.refreshStyle === null) {
      // refreshStyle === null: reset cache and return empty
      await replaceableStore.deleteReplaceable(0, request.pubkey)
      metadataLoader._cacheMap.delete(request.pubkey)
      return bareNostrUser(request.pubkey)
    } else if (request.refreshStyle) {
      metadataLoader.clear(
        // tell ts that refreshStyle can't be null here
        request as Parameters<typeof metadataLoader.clear>[0],
      )
    }
  }

  const pubkey = typeof request === 'string' ? request : request.pubkey
  const blankAt = blankSince.get(pubkey)
  if (blankAt && blankAt < Date.now() - BLANK_TTL) {
    blankSince.set(pubkey, undefined)
    metadataLoader.clear({ pubkey })
  }

  if (typeof request === 'string') return metadataLoader.load({ pubkey: request })

  return metadataLoader.load(
    // tell ts that refreshStyle can't be null here
    request as Parameters<typeof metadataLoader.load>[0],
  )
}

const metadataLoader = new DataLoader<
  NostrUserRequest & { refreshStyle?: NostrEvent | boolean },
  Promise<NostrUser> | NostrUser,
  string
>(
  async requests =>
    new Promise(async (resolve, reject) => {
      const toFetch: {
        [pubkey: string]: {
          req: NostrUserRequest
          resolve: (result: NostrUser) => void
          resolved: boolean
        }
      } = {}
      const pendingSaves: Promise<boolean>[] = []
      const now = Math.round(Date.now() / 1000)

      for (const { pubkey } of requests) blankSince.set(pubkey, undefined)

      // try to get from store first -- also set up the results array with defaults
      // use 3-tuple with empty dtag to get single event return type
      let stored: [number, NostrEvent][]
      try {
        stored = (await replaceableStore.loadReplaceables(
          requests.map(r => [0, r.pubkey, ''] as [number, string, string]),
        )) as [number, NostrEvent][]
      } catch (err) {
        // this rejects all the requests in the batch and removes them from the memory cache
        reject(err)
        return
      }

      const loadOne = (
        req: (typeof requests)[number],
        [lastAttempt, storedEvent]: [number, NostrEvent],
      ): NostrUser | Promise<NostrUser> => {
        // this throws on invalid pubkeys, so they never get to the fetching stage
        const bare = bareNostrUser(req.pubkey)

        if (typeof req.refreshStyle === 'object') {
          // we have the event right here, so just use it
          enhanceNostrUserWithEvent(bare, req.refreshStyle)
          pendingSaves.push(
            replaceableStore.saveEvent(req.refreshStyle, { lastAttempt: now }).catch(err => {
              console.error('Failed to save metadata for', req.pubkey, err)
              return false
            }),
          )
          return bare
        } else if (!storedEvent) {
          // we don't have anything for this key, fill in with a placeholder
          if (req.refreshStyle !== false) {
            return new Promise(resolve => {
              toFetch[req.pubkey] = { req, resolve, resolved: false }
            })
          } else {
            // nothing was fetched, so don't let this prevent future calls from fetching
            metadataLoader.clear(req)
            return bare
          }
        } else if (req.refreshStyle === true || !lastAttempt || lastAttempt < now - 60 * 60 * 24 * 2) {
          // we have something but it's old (2 days), so we will use it but still try to fetch a new version
          const good = nostrUserFromEvent(storedEvent)
          if (req.refreshStyle !== false) {
            return new Promise(resolve => {
              resolve(good)
              toFetch[req.pubkey] = { req, resolve, resolved: true }
            })
          } else {
            return good
          }
        } else {
          const nu = nostrUserFromEvent(storedEvent)
          if (lastAttempt < now - 60 * 60 && !nu.metadata.name && !nu.metadata.picture && !nu.metadata.about) {
            // we have something but and it's not so old (1 hour), but it's empty, so we will try again
            if (req.refreshStyle !== false) {
              return new Promise(resolve => {
                toFetch[req.pubkey] = { req, resolve, resolved: false }
              })
            }
            return nu
          } else {
            // this one is so good we won't try to fetch it again
            return nu
          }
        }
      }

      // errors here must only affect the request that caused them, never the rest of the batch
      const results = stored.map((entry, i): NostrUser | Promise<NostrUser> | Error => {
        try {
          return loadOne(requests[i], entry)
        } catch (err) {
          metadataLoader.clear(requests[i])
          return err instanceof Error ? err : new Error(String(err))
        }
      })

      // wait for pendingSaves (from when an event is passed through refreshStyle)
      if (pendingSaves.length > 0) await Promise.all(pendingSaves)

      // resolve immediately (pending reqs will return a promise thus resolve later)
      resolve(results)

      // gather relays for each pubkey that needs fetching
      const pubkeysByRelay: { [relay: string]: string[] } = {}

      await Promise.all(
        Object.values(toFetch).map(async ({ req: { pubkey, relays = [] } }) => {
          // start with provided relays (up to 3)
          const selectedRelays = new Set<string>(relays.slice(0, 3))

          try {
            // add relays from their relay list (up to 2 write-enabled relays)
            const { items } = await loadRelayList(pubkey)
            for (const url of relayPicker(filterPurgatory(items, 0), 0)) {
              selectedRelays.add(url)
            }
          } catch (err) {
            console.error('Failed to load relay list for', pubkey, err)
          }

          // ensure we have at least one hardcoded relay
          do {
            selectedRelays.add(METADATA_QUERY_RELAYS[next % METADATA_QUERY_RELAYS.length])
            next++
          } while (selectedRelays.size < 2)

          for (let relay of selectedRelays) {
            if (pubkeysByRelay[relay]) {
              pubkeysByRelay[relay].push(pubkey)
            } else {
              pubkeysByRelay[relay] = [pubkey]
            }
          }
        }),
      )

      // resolve promises for pubkeys that didn't receive any events with their placeholder data
      const resolveBlanks = () => {
        for (const entry of Object.values(toFetch)) {
          if (entry.resolved) continue
          entry.resolved = true
          blankSince.set(entry.req.pubkey, Date.now())
          entry.resolve(bareNostrUser(entry.req.pubkey))
        }
      }

      try {
        let handle: SubCloser | undefined
        const requestMap = Object.entries(pubkeysByRelay).map(([relay, pubkeys]) => ({
          url: relay,
          filter: { kinds: [0], authors: pubkeys },
        }))

        handle = pool.subscribeMap(requestMap, {
          label: `${label ? label + ':' : ''}metadata(${requests.length})`,
          onevent(evt) {
            const entry = toFetch[evt.pubkey]
            if (!entry) return

            entry.resolve(nostrUserFromEvent(evt))
            entry.resolved = true
            replaceableStore.saveEvent(evt, { lastAttempt: now })
          },
          oneose() {
            handle?.close?.()
          },
          onclose() {
            const blanks = Object.values(toFetch).filter(({ resolved }) => !resolved)
            resolveBlanks()

            for (const { req } of blanks) {
              // save blank events for pubkeys that didn't receive any events (they won't be really saved)
              replaceableStore.saveEvent(
                {
                  id: '0'.repeat(64),
                  pubkey: req.pubkey,
                  kind: 0,
                  sig: '0'.repeat(128),
                  tags: [],
                  created_at: 0,
                  content: '',
                },
                { lastAttempt: now },
              )
            }
          },
        })
      } catch (err) {
        // results were already handed out at this point, so all we can do is settle the pending ones
        console.error('Failed to fetch metadata', err)
        resolveBlanks()
      }
    }),
  {
    cacheKeyFn: r => r.pubkey,
  },
)

// people can put anything in their kind:0 content, so fields are not guaranteed to be strings
function str(value: unknown): string {
  return typeof value === 'string' ? value : ''
}

function enhanceNostrUserWithEvent(nu: NostrUser, evt: NostrEvent) {
  let md: any = {}
  try {
    const parsed = JSON.parse(evt.content)
    if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) md = parsed
  } catch {
    /**/
  }

  nu.metadata = md
  nu.shortName = str(md.name) || str(md.display_name) || str(md.nip05).split('@')[0] || nu.shortName
  nu.lastUpdated = evt.created_at

  if (str(md.picture)) nu.image = md.picture
}

export function nostrUserFromEvent(evt: NostrEvent): NostrUser {
  let nu = bareNostrUser(evt.pubkey)
  enhanceNostrUserWithEvent(nu, evt)
  return nu
}
