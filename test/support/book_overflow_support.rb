require "avro_turf/messaging"
require "kafka"
require "logger"
require "net/http"
require "securerandom"
require "uri"
require "webmock"
require_relative "../../lib/book_overflow/server"
require_relative "../../lib/book_overflow/suggestion_publisher"
require_relative "kafka_containers"

# Shared by the BookOverflow service tests: the Kafka stack, the application server, ClassicBooks as a WebMock stub,
# and a reader for the suggestions topic.
module BookOverflowSupport
  CLASSIC_BOOKS_URL = "http://classicbooks:8080".freeze
  SCHEMAS_PATH = File.expand_path("../../schemas", __dir__).freeze
  BOOK = {
    "name" => "Pride and Prejudice",
    "edition" => "Penguin Classics",
    "format" => "Paperback",
    "authors" => ["Jane Austen"],
  }.freeze

  class << self
    attr_reader :stack, :topic, :publisher

    # Runs once per suite. The Kafka stack and the application server.
    def ensure_started
      return if @stack

      # Localhost is allowed, so the registry's readiness check still reaches the network.
      WebMock.enable!
      # Localhost is allowed, and so is the Docker daemon's unix socket, which testcontainers uses to start the containers.
      WebMock.disable_net_connect!(allow_localhost: true, allow: %r{\Ahttp://unix/})

      @stack = KafkaContainers::Stack.new.start

      # A topic of its own for each run, so each run's records are its own.
      @topic = "#{BookOverflow::SuggestionPublisher::DEFAULT_TOPIC}-#{SecureRandom.hex(4)}"
      @kafka = Kafka.new(seed_brokers: [@stack.bootstrap_servers], client_id: "book-overflow-tests",
                         logger: Logger.new(nil))
      @kafka.create_topic(@topic, num_partitions: 1, replication_factor: 1)

      @publisher = BookOverflow::SuggestionPublisher.new(brokers: [@stack.bootstrap_servers],
                                                         registry_url: @stack.schema_registry_url, topic: @topic)
      @server = BookOverflow::Server.new(classic_books_url: CLASSIC_BOOKS_URL, publisher: @publisher).start
    end

    def stop
      @server&.stop
      @publisher&.close
      @kafka&.close
      @stack&.stop
      @stack = nil
    end

    # The next offset the topic will write, so a test reads only what its own request wrote.
    def next_offset
      last = @kafka.last_offset_for(@topic, 0)
      last.negative? ? 0 : last + 1
    end

    # Reads the decoded Avro messages from the given offset, until one for the email arrives, or the timeout passes.
    def read_suggestion_for(email, from_offset:, timeout: 30)
      messaging = AvroTurf::Messaging.new(registry_url: @stack.schema_registry_url, schemas_path: SCHEMAS_PATH,
                                          logger: Logger.new(nil))
      deadline = Time.now + timeout
      offset = from_offset
      while Time.now < deadline
        @kafka.fetch_messages(topic: @topic, partition: 0, offset: offset, max_wait_time: 1).each do |message|
          offset = message.offset + 1
          decoded = messaging.decode(message.value)
          return decoded if decoded["email"] == email
        end
      end
      nil
    end

    # The offsets written to the topic from the given offset.
    def offsets_written_since(from_offset)
      @kafka.fetch_messages(topic: @topic, partition: 0, offset: from_offset, max_wait_time: 2).map(&:offset)
    end
  end

  # Helpers for a test: the stub for ClassicBooks, and the call to BookOverflow.
  module Helpers
    def book_overflow_url
      "http://localhost:#{BookOverflow::Server::DEFAULT_PORT}"
    end

    def stub_classic_books
      stub_request(:get, "#{CLASSIC_BOOKS_URL}/ClassicBooks/random")
        .to_return(status: 200, body: BOOK.to_json, headers: { "Content-Type" => "application/json" })
    end

    # Calls BookOverflow over HTTP, as AppA does.
    def get_suggestion(email: nil)
      uri = URI("#{book_overflow_url}/BookOverflow/suggestion")
      uri.query = URI.encode_www_form(email: email) if email
      Net::HTTP.get_response(uri)
    end
  end
end
