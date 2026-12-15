# ozzy-kafka

Kafka protocol gateway for [Ozzy](https://github.com/paddor/ozzy). Kafka
clients point `bootstrap.servers` at it; it translates their requests into
`ozzy` SDK calls. It owns no journal: Ozzy keeps record identity, retries,
persistence, and confirmation.

Status: reads its settings from the deployment. It serves no Kafka requests.

## Shape

- One gateway runs beside each broker and listens on plain TCP.
- It reaches its own broker over the broker's `local` endpoints (`ipc://`)
  and the other brokers over their main endpoints.
- It is a client of the `ozzy` SDK. It never reaches into broker internals,
  journals, or storage.

## Configuration

The gateway reads the deployment TOML and the shared identity file:

| Key in `[brokers.NAME.endpoints]` | Use |
| --- | --- |
| `kafka` | `tcp://` address the gateway beside this broker listens on. A wildcard address needs `kafka_advertised` |
| `kafka_advertised` | `tcp://` address Kafka clients reach that gateway at, when it differs |
| `[brokers.NAME.endpoints.local]` | The broker's endpoints for clients on its host |

Every broker sets `kafka`, or none does.

```sh
ozzy-kafka --config deployment.toml --identity shared.identity --broker broker-1
```
