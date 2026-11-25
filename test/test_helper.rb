require "minitest/autorun"
require "webmock"
require_relative "support/book_overflow_support"

Minitest.after_run { BookOverflowSupport.stop }

# The base class for the service tests. The Kafka stack and the application start once, the first time a test needs
# them. The test calls BookOverflow over HTTP, as AppA does, and ClassicBooks is a WebMock stub.
class BookOverflowTestCase < Minitest::Test
  include WebMock::API
  include BookOverflowSupport::Helpers

  def setup
    super
    BookOverflowSupport.ensure_started
    WebMock.reset!
  end
end
