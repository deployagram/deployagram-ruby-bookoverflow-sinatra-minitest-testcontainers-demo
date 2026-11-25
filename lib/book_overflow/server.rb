require "puma"
require "puma/events"
require_relative "app"

module BookOverflow
  # Runs BookOverflow in this process, on all interfaces, so a test can call it over HTTP.
  class Server
    DEFAULT_PORT = 8084

    def initialize(classic_books_url:, publisher:, port: DEFAULT_PORT)
      App.set :classic_books_url, classic_books_url
      App.set :publisher, publisher
      @port = port
      @server = nil
    end

    def start
      @server = Puma::Server.new(App, Puma::Events.new, { min_threads: 1, max_threads: 4 })
      @server.add_tcp_listener("0.0.0.0", @port)
      @server.run
      self
    end

    def join
      @server&.join
    end

    def stop
      @server&.stop(true)
      @server = nil
    end
  end
end
