# BookOverflow demo (Sinatra, Minitest, testcontainers, ruby-kafka)

A Sinatra application served by Puma. `GET /BookOverflow/suggestion?email=...` asks ClassicBooks over HTTP for a book,
publishes the suggestion for the reader to a Kafka topic as an Avro message, and responds with the book. The schema is
registered in the Confluent Schema Registry. The service tests stub ClassicBooks with WebMock, and start a Kafka broker
and a Schema Registry in Docker.

## The application

- `GET /BookOverflow/suggestion?email=…` returns the book as JSON. A missing email gets `400` with a message, and any other
  path or method gets `404`.
- It calls `GET /ClassicBooks/random` (the HTTP client), with `Accept: application/json`.
- It publishes `{ email, suggestion }` to `SuppliedSuggestionsTopic` with ruby-kafka. The schema is
  `schemas/com/deployagram/demo/quarkus/avro/DontForgetMessage.avsc`, the schema the other demos use.

## Run the application

```bash
bundle install
KAFKA_BROKERS=localhost:9092 SCHEMA_REGISTRY_URL=http://localhost:8081 CLASSIC_BOOKS_URL=http://localhost:8080 \
  bundle exec ruby server.rb
```

## Run the tests

Docker must be running.

```bash
bundle install
bundle exec rake test
```

Each run starts a new broker, so offsets begin at 0. Run each demo with a fresh Collector, so the Collector does not see an earlier run's records.

## License Files

You will need to obtain a license to be able to use Deployagram. This can be done through the deployagram.com site.
