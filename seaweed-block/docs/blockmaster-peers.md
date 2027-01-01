# Several blockmasters

**Use this when:** volumes have replicas (`--launcher-replication-ack` `sync-quorum` or `sync-all`), and a volume
must get another primary when the host of blockmaster is gone.

One blockmaster decides which replica is the primary. While it is down the volumes serve on, but none of them can
move: if its host loses power and had a primary too, that volume is down until the host is back.

With `--peers`, three hosts (or five) keep blockmaster's state, in a [Raft](https://raft.github.io) log. One of
them runs blockmaster. When it is gone another one starts it, on the same state.

## Start

The same `--peers` on all hosts, in the same order, and the other flags as for a single blockmaster:

```
blockmaster --authority-store=/var/lib/sw-block/master/authority --lifecycle-store=/var/lib/sw-block/master/lifecycle \
  --listen=0.0.0.0:9333 --tls-cert=... --tls-key=... --tls-client-ca=... --role-file=... --audit-log=... \
  --peers=192.0.2.1:9335,192.0.2.2:9335,192.0.2.3:9335 --peer-dir=/var/lib/sw-block/master/peer
```

- **The first host in the list forms the group**, once, when all the others are up. The stores that it has become
  the state of the group: this is how a single blockmaster becomes three. A host that is not the first and has
  stores refuses to start.
- **Each host finds itself in the list** by its addresses; `--peer-self` names it when that is not clear.
- **Each host listens at `--listen`.** One that does not run blockmaster passes the connections on, so a client can
  use the address of any host, or one that leads to all of them, such as a Kubernetes Service.
- **Certificates.** The peers use `--tls-cert`. A volume host has a certificate of the same CA, so a peer is known
  by a name: the first DNS name in the certificate of each must be in the certificates of the others. The one
  certificate on all hosts will do.
- **Exit and restart.** A host that led and cannot reach most of the others exits. Run blockmaster under something
  that starts it again (systemd, Kubernetes).

## On Kubernetes

Name three of `blockNodes` in the values, or let `sw-block ops generate-helm-values --blockmasters 3` do it:

```yaml
blockmaster:
  peers: [node-a, node-b, node-c]
```

The chart then runs blockmaster on each of them, and its Service leads to all three. `helm upgrade` replaces them one
at a time.

**A release that runs already** keeps its state when the first name is the node that has blockmaster's stores
(`blockmaster.nodeSelector`); the chart refuses another order. Until all three run, for about half a minute, there is no
blockmaster. The volumes serve on.

Each node has its own `audit.log`, of the time when its blockmaster led.

## What happens when

| | |
|---|---|
| the host that runs blockmaster is gone | another one runs it after 2 to 6 s, and then knows the volume hosts again after their next heartbeats |
| blockmaster is stopped (`SIGTERM`) | it hands over, in about a second |
| one of the other hosts is gone | nothing |
| two of three are gone | no blockmaster, as with a single one that is down. The volumes serve on |
| a host comes back without its disk | it joins as a new one and gets the state |

**To replace a host**, put the new one in the place of the old one in `--peers` and restart all three, one at a time.

**To go back to one blockmaster**, stop all three, remove the file `state-is-kept-by-peers` from the authority store
of the host that led last, and start blockmaster there without `--peers`. Without that, blockmaster refuses to start
on those directories (exit 78): on a host that led long ago they hold old decisions.

`--peers` cannot be combined with `--workspace-rpc`.
