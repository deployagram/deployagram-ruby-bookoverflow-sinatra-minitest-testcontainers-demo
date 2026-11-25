require "json"
require "net/http"
require "uri"

module BookOverflow
  # GET /ClassicBooks/random: asks ClassicBooks for a book, as JSON.
  class ClassicBooksClient
    class Error < StandardError; end

    def initialize(base_url)
      @base_url = base_url.sub(%r{/+\z}, "")
    end

    def random_book
      uri = URI("#{@base_url}/ClassicBooks/random")
      request = Net::HTTP::Get.new(uri, "Accept" => "application/json")
      response = Net::HTTP.start(uri.host, uri.port) { |http| http.request(request) }
      raise Error, "ClassicBooks responded with HTTP #{response.code}" unless response.is_a?(Net::HTTPSuccess)

      JSON.parse(response.body)
    end
  end
end
