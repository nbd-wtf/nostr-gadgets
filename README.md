# @nostr/gadgets [![JSR](https://jsr.io/badges/@nostr/gadgets)](https://jsr.io/@nostr/gadgets)

High-level utils for developing Nostr clients based on [nostr-tools](https://github.com/nbd-wtf/nostr-tools).

## Install

```
npx jsr add @nostr/gadgets
```

## Documentation

https://jsr.io/@nostr/gadgets/doc

## Source code

https://github.com/nbd-wtf/nostr-gadgets

## Use an existing social graph

If your client already has a [nostr-social-graph](https://github.com/mmalmi/nostr-social-graph)
instance, pass it to `loadWoT` to avoid fetching the same follow lists again.

```ts
import { loadWoT } from '@nostr/gadgets/wot'
import { SocialGraph } from 'nostr-social-graph'

const graph = new SocialGraph(pubkey)
graph.handleEvent(verifiedEvents, true)
const members = await loadWoT(pubkey, graph)
```

This returns a fresh set of accounts within two hops, excluding the root and
applying the graph's moderation policy. It only sees data already in the graph.
The root must match the requested pubkey. Omit the graph to use the standard
relay and IndexedDB lookup.
