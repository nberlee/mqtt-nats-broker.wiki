### Embedded NATS: what the mode does not offer

- **No SIGHUP reload.** The broker owns the process's signals, so the embedded server's
  configuration changes only on a restart.
- **Leaf nodes, gateways, and nats-server's own MQTT and WebSocket listeners are
  refused**, as are `log_file`, `syslog`, `remote_syslog`, `pid_file` and
  `ports_file_dir`.
- **Identities that need a client certificate, a source CIDR or a proxy cannot
  authenticate the broker's own connections**, which are in-process and present
  neither.
- **Neither the JetStream wait nor the MQTT initialization's retries has an overall
  timeout** ([issue #177](https://github.com/nberlee/mqtt-nats-broker/issues/177)). A
  cluster whose routes never connect, or whose assets never elect leaders, keeps the
  broker waiting with `/healthz` answering and `/readyz` 503, logging every 10 s, until a
  signal ends it; no probe bounds it. An error the broker misclassifies as "not answered
  yet" waits the same way instead of exiting.

