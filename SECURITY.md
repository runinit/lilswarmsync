# Security Assessment

`lilswarmsync` is designed for syncing folders between a small group of trusted nodes
on a network you control — a LAN, a Tailscale tailnet, or a VPN. This document
describes the threat model and known limitations.

## Threat Model

`lilswarmsync` is **not** designed to defend against a compromised group member, a
compromised machine, or a sophisticated adversary with physical access to any
node. It is designed to be safe against outsiders who have network access to
the TCP port the daemon listens on. Exposing that port on a private network
segment (LAN, tailnet, VPN) is the supported configuration; exposing it on
the public internet enlarges the denial-of-service surface described below
and is not recommended.

## Attack Surface

### File content — strong protection

An outsider cannot read your files passively.

Peers communicate over TCP encrypted with Noise. Each side proves its Ed25519
node identity inside the encrypted handshake transcript. File transfer RPCs
are gated by the membership ledger in `peers.json`; a non-member can connect,
but its requests are rejected before any file data is sent.

Peer addresses are pure routing information, never trust: whether an address
came from a ticket, gossip, or DNS, the connection is only used after the
responder proves it holds the expected node key. A wrong or maliciously
planted address can misdirect a TCP connection but cannot cause impersonation
or leak content.

The realistic paths to file content are:

- **Invite token interception**: tokens are single-use and time-limited, but
  if transmitted insecurely an attacker who can reach the issuer's port could
  use one before the intended recipient. Share invite tokens over an
  already-secure channel; note that tickets now also embed the issuer's
  addresses, so a leaked ticket also reveals where the issuer is reachable.
- **Group key disclosure** lets a holder join as a fresh identity and
  read, replace or delete replicated data. Use a separate secret per group.
- **Key file theft**: stealing `.lil/private.key` from a compromised machine
  allows impersonating that node. The key is created with mode 0600 inside a
  0700 `.lil/` directory (keys from older versions are tightened on the next
  start), so other local accounts cannot read it; theft requires access to
  the owning account or root.

### Protecting and rotating the group key

Generate the key with `lilswarmsync keygen`. Pipe it directly into a
[Swarm secret](https://docs.docker.com/engine/swarm/secrets/) mounted only
by the sync tasks. For a standalone daemon use a private file outside the
sync root with mode 0600. Pass the path via `--group-key-file` or
`LILSWARMSYNC_GROUP_KEY_FILE`. Keep the key out of images, repositories,
logs and application mounts. Give apps only their own subdirectories.

1. Pause writers and isolate any untrusted or retired node. Record the
   expected identities. Run `lilswarmsync remove /data <id>` for each
   unwanted member and verify `Removed` on **every** survivor. A key
   change alone leaves existing members authorized.
2. Create a new versioned secret, change the stack's external secret name
   and keep the in-container target path stable. Redeploy all trusted
   tasks. Each daemon loads the key at startup. Until the last old task
   stops, a new identity could still join with the old key. Keep the
   suspect node isolated throughout.
3. Recheck the entire membership for unexpected IDs, verify task DNS and
   run all-peer waits on each survivor. Retire the old secret after its
   last reference is gone. Check app data against independent backups
   before resuming writes if access may have been compromised.

### File metadata — member-visible announcements

Announcements are delivered by direct fanout to active peers. Announcement
payloads include node IDs, state roots, Lamport clocks, bounded tree hints
for filesystem changes, and each node's addresses and listen port. They are
encrypted in transit, but any current group member can see them.

Removed members stop receiving new announcements once remaining peers have
applied the removal. A node where `lilswarmsync remove` is run applies it within
a few seconds while its daemon runs and broadcasts it. Peers that have
recorded the removal reject file requests from that ID. They still allow
it to fetch the membership ledger so it can learn of its removal.

### Discovery metadata — none broadcast

The daemon does not broadcast or multicast discovery messages. It can
resolve configured seeds through DNS, which exposes the lookup to the
resolver. Addresses also travel inside tickets and authenticated,
encrypted connections between members.

### Denial of service — lightly mitigated

The TCP listener accepts inbound connections from anywhere it is reachable,
and its port is stable across restarts (persisted in `.lil/port`), which
makes it a predictable target. Mitigations:

- the whole handshake and identity exchange must finish within 10 s, and the
  identity payload read before authentication is capped at 1 KiB;
- requests from unknown IDs are capped at 4 KiB and admission requires
  a valid invite or group-key proof;
- idle connections are closed after 120 s;
- at most 256 inbound connections are served concurrently; further ones are
  dropped immediately.

There is no per-source rate limit, so a flood can still crowd out legitimate
peers (up to the connection cap) or burn CPU on handshakes; this is the main
reason to keep the port off the public internet.

## Summary

| Threat | Risk | Status |
|---|---|---|
| Passive network sniffing | Low | Noise encryption on all connections |
| Unauthorized file download | Very low | Membership allowlist on all file RPCs |
| Invite token interception | Low–medium | Single-use, time-limited; depends on how it is shared |
| Key file theft (`private.key`) | Low | Mode 0600 in a 0700 directory; requires the owner's account or root |
| Address misdirection (bad ticket/gossip/DNS) | Very low | Node identity pinned in handshake; fails closed |
| Removed-member metadata access | Limited | Membership ledger remains readable by known removed IDs |
| DoS via connection flood | Low–medium | Handshake deadline, size caps, idle timeout, 256-connection cap; no per-source rate limit; stable port — keep it off the public internet |

## Files to Protect

| File | Secret | Consequence if leaked |
|---|---|---|
| Group key file or Swarm secret | Shared admission key | Holder can join with a fresh identity until all old keys are retired |
| `.lil/private.key` | Node identity key | Attacker can impersonate this node |
| `.lil/peers.json` | Member node IDs and status ledger | Attacker learns group membership |
| `.lil/endpoints.json` | Peer addresses | Attacker learns where group members are reachable |
| Invite tokens | Printed to stdout at generation time | Attacker can join the group if used before the intended recipient; token also reveals the issuer's addresses |
