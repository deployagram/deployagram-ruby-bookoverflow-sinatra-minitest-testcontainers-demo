require "json"
require "sinatra/base"
require_relative "classic_books_client"

module BookOverflow
  # The BookOverflow HTTP server. GET /BookOverflow/suggestion?email=... asks ClassicBooks for a book, publishes the
  # suggestion to Kafka for the reader, and responds with the book. This matches the Node and Java BookOverflow demos.
  class App < Sinatra::Base
    set :show_exceptions, false
    set :raise_errors, false
    # Set when the server starts: the ClassicBooks address, and the publisher that writes to Kafka.
    set :classic_books_url, nil
    set :publisher, nil

    get "/BookOverflow/suggestion" do
      email = params["email"]
      halt 400, json(message: "The email parameter is required") if email.nil? || email.empty?

      book = ClassicBooksClient.new(settings.classic_books_url).random_book
      settings.publisher.publish(email: email, suggestion: suggestion_from(book))
      json(book)
    rescue StandardError => e
      status 500
      json(message: e.message)
    end

    not_found do
      json(message: "Not found")
    end

    private

    def json(body)
      content_type "application/json"
      JSON.generate(body)
    end

    # The four fields of the Avro record, as the Node and Java BookOverflow demos send them.
    def suggestion_from(book)
      book.slice("name", "edition", "format", "authors")
    end
  end
end
