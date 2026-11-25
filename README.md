# BookOverflow demo (Sinatra, Minitest, ruby-kafka)

A Sinatra application served by Puma. `GET /BookOverflow/suggestion?email=...` asks ClassicBooks over HTTP for a book,
publishes the suggestion for the reader to a Kafka topic as an Avro message, and responds with the book. The schema is
registered in the Confluent Schema Registry. The Kafka broker and the Schema Registry are started with testcontainers. The service tests stub ClassicBooks with WebMock, and start a Kafka broker
and a Schema Registry in Docker.

## Run the tests

Docker must be running.

```bash
bundle install
bundle exec rake test
```
