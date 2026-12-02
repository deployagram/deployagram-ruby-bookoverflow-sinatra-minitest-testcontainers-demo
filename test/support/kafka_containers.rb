require "docker"
require "logger"
require "net/http"
require "socket"
require "testcontainers/docker_container"
require "uri"

# A Kafka broker (KRaft) and a Confluent Schema Registry, started with testcontainers. The test reaches them on
# localhost. The Collector reaches them through host.docker.internal, on a second listener that the broker advertises
# with that name.
module KafkaContainers
  KAFKA_IMAGE = "confluentinc/cp-kafka:7.6.1".freeze
  REGISTRY_IMAGE = "confluentinc/cp-schema-registry:7.6.1".freeze
  COLLECTOR_HOST = "host.docker.internal".freeze
  CLUSTER_ID = "4L6g3nShT-eMCtK--X86sw".freeze
  READY_TIMEOUT_SECONDS = 90

  class Stack
    attr_reader :bootstrap_servers, :schema_registry_url

    def initialize
      @kafka_port = free_port
      @collector_port = free_port
      @registry_port = free_port
    end

    def start
      @kafka = Testcontainers::DockerContainer.new(KAFKA_IMAGE, logger: Logger.new(nil))
                                              .with_env(kafka_env)
                                              .with_fixed_exposed_port(9092, @kafka_port)
                                              .with_fixed_exposed_port(9094, @collector_port)
                                              .with_wait_for { |container| wait_for_log(container, /Kafka Server started/) }
      @kafka.start

      @registry = Testcontainers::DockerContainer.new(REGISTRY_IMAGE, logger: Logger.new(nil))
                                                 .with_env(registry_env)
                                                 .with_fixed_exposed_port(8081, @registry_port)
                                                 .with_wait_for { |_container| wait_for_registry }
      @registry.start

      @bootstrap_servers = "localhost:#{@kafka_port}"
      @schema_registry_url = "http://localhost:#{@registry_port}"
      self
    rescue StandardError
      stop
      raise
    end

    # The Collector's addresses, through host.docker.internal.
    def configure_collector(logger)
      logger.configure_kafka_broker("PLAINTEXT://#{COLLECTOR_HOST}:#{@collector_port}")
      logger.configure_schema_registry("http://#{COLLECTOR_HOST}:#{@registry_port}")
    end

    def stop
      [@registry, @kafka].compact.each do |container|
        container.stop(force: true)
        container.remove(force: true)
      end
    rescue StandardError
      nil
    ensure
      @registry = nil
      @kafka = nil
    end

    private

    def kafka_env
      {
        "CLUSTER_ID" => CLUSTER_ID,
        "KAFKA_NODE_ID" => "1",
        "KAFKA_PROCESS_ROLES" => "broker,controller",
        "KAFKA_LISTENERS" => "INTERNAL://0.0.0.0:29092,EXTERNAL://0.0.0.0:9092,COLLECTOR://0.0.0.0:9094,CONTROLLER://0.0.0.0:9093",
        "KAFKA_ADVERTISED_LISTENERS" => "INTERNAL://localhost:29092,EXTERNAL://localhost:#{@kafka_port}," \
                                        "COLLECTOR://#{COLLECTOR_HOST}:#{@collector_port}",
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP" => "INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,COLLECTOR:PLAINTEXT,CONTROLLER:PLAINTEXT",
        "KAFKA_CONTROLLER_LISTENER_NAMES" => "CONTROLLER",
        "KAFKA_CONTROLLER_QUORUM_VOTERS" => "1@localhost:9093",
        "KAFKA_INTER_BROKER_LISTENER_NAME" => "INTERNAL",
        "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR" => "1",
        "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR" => "1",
        "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR" => "1",
        "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS" => "0",
        "KAFKA_AUTO_CREATE_TOPICS_ENABLE" => "true",
      }
    end

    def registry_env
      {
        "SCHEMA_REGISTRY_HOST_NAME" => "localhost",
        "SCHEMA_REGISTRY_LISTENERS" => "http://0.0.0.0:8081",
        "SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS" => "PLAINTEXT://#{COLLECTOR_HOST}:#{@collector_port}",
      }
    end

    def wait_for_log(container, pattern)
      deadline = Time.now + READY_TIMEOUT_SECONDS
      until Time.now > deadline
        return if Array(container.logs).join.match?(pattern)

        sleep 1
      end
      raise "The Kafka container was not ready within #{READY_TIMEOUT_SECONDS}s"
    end

    def wait_for_registry
      uri = URI("http://localhost:#{@registry_port}/subjects")
      deadline = Time.now + READY_TIMEOUT_SECONDS
      until Time.now > deadline
        begin
          return if Net::HTTP.get_response(uri).is_a?(Net::HTTPSuccess)
        rescue SystemCallError, SocketError, IOError, Timeout::Error
          nil
        end
        sleep 1
      end
      raise "The schema registry did not answer within #{READY_TIMEOUT_SECONDS}s"
    end

    def free_port
      server = TCPServer.new("127.0.0.1", 0)
      port = server.addr[1]
      server.close
      port
    end
  end
end
