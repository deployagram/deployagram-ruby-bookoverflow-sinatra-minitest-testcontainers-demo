require "dotenv"
require_relative "lib/book_overflow/server"
require_relative "lib/book_overflow/suggestion_publisher"

# Run with: bundle exec ruby server.rb. The variables in .env (or the environment) must include KAFKA_BROKERS,
# SCHEMA_REGISTRY_URL and CLASSIC_BOOKS_URL. PORT is optional.
Dotenv.load(File.expand_path(".env", __dir__))

publisher = BookOverflow::SuggestionPublisher.new(brokers: ENV.fetch("KAFKA_BROKERS"),
                                                  registry_url: ENV.fetch("SCHEMA_REGISTRY_URL"))
server = BookOverflow::Server.new(classic_books_url: ENV.fetch("CLASSIC_BOOKS_URL"), publisher: publisher,
                                  port: Integer(ENV.fetch("PORT", BookOverflow::Server::DEFAULT_PORT))).start
server.join
