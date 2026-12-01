# krakend-amqp

Connects KrakenD to AMQP brokers such as RabbitMQ: consume and publish messages from endpoints, and run async agents that react to queues.

- **Powers:** [RabbitMQ consumer](https://www.krakend.io/docs/backends/amqp-consumer/), [RabbitMQ producer](https://www.krakend.io/docs/backends/amqp-producer/), [AMQP driver for async agents](https://www.krakend.io/docs/async/amqp/) in KrakenD Community Edition and Enterprise
- **Config namespaces:** `backend/amqp/consumer`, `backend/amqp/producer`, `async/amqp`
- **Go module:** `github.com/krakend/krakend-amqp/v3`

> [!NOTE]
> **Using KrakenD?** You don't need this repository. The component is already built into the KrakenD binary: configure it as the [documentation](https://www.krakend.io/docs/backends/amqp-consumer/) explains.

## For Go developers

This is a component for the [Lura Project](https://luraproject.org/), the open source framework KrakenD is built on. To use it in your own Lura-based gateway:

```bash
go get github.com/krakend/krakend-amqp/v3
```

## Contributing

Bug reports and pull requests are welcome in this repository. For questions about using KrakenD, see the [documentation](https://www.krakend.io/docs/) or open an issue in [KrakenD CE](https://github.com/krakend/krakend-ce/issues).

## License

Apache 2.0. See [LICENSE](LICENSE).
