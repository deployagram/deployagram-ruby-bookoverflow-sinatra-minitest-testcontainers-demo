require "avro_turf/messaging"
require "kafka"
require "logger"

module BookOverflow
  # Publishes suggestions to Kafka as Avro messages. The schema is registered under the topic's value subject, and
  # each message is encoded with the schema's id.
  class SuggestionPublisher
    DEFAULT_TOPIC = "SuppliedSuggestionsTopic".freeze
    SCHEMAS_PATH = File.expand_path("../../schemas", __dir__).freeze

    # on_acknowledged: called with the topic once the broker has acknowledged a record. The application does not use
    # it. A test can set it to observe each record.
    def initialize(brokers:, registry_url:, topic: DEFAULT_TOPIC, on_acknowledged: nil)
      @brokers = brokers
      @registry_url = registry_url
      @topic = topic
      @on_acknowledged = on_acknowledged
    end

    def publish(email:, suggestion:)
      value = messaging.encode(
        { "email" => email, "suggestion" => suggestion },
        schema_name: "DontForgetMessage",
        namespace: "com.deployagram.demo.quarkus.avro",
        subject: "#{@topic}-value",
      )
      producer.produce(value, topic: @topic)
      producer.deliver_messages
      @on_acknowledged&.call(@topic)
    end

    def close
      @producer&.shutdown
      @producer = nil
    end

    private

    def messaging
      @messaging ||= AvroTurf::Messaging.new(registry_url: @registry_url, schemas_path: SCHEMAS_PATH,
                                             logger: Logger.new(nil))
    end

    def producer
      @producer ||= Kafka.new(seed_brokers: @brokers, client_id: "bookoverflow", logger: Logger.new(nil)).producer
    end
  end
end
