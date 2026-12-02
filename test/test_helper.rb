require "minitest/autorun"
require "dotenv"
require "deployagram/minitest"
require_relative "support/book_overflow_support"

Dotenv.load(File.expand_path("../.env", __dir__))

Deployagram::Minitest.install(proxy: false, logger_environment: Deployagram::Kafka::COLLECTOR_ENVIRONMENT)
Minitest.after_run { BookOverflowSupport.stop }

# The base class for the service tests. The Kafka stack and the application start once, the first time a test needs
# them. The test calls BookOverflow over HTTP, as AliceA does, and records that call itself.
class DeployagramTest < Minitest::Test
  include WebMock::API
  include BookOverflowSupport::Helpers

  def setup
    super
    BookOverflowSupport.ensure_started
    WebMock.reset!
  end
end
