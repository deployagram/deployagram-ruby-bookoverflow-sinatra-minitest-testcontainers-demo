require_relative "test_helper"

class BookOverflowTest < BookOverflowTestCase
  EMAIL = "test@deployagram.com".freeze

  def test_callCForBook
    given_classic_books_has_a_book
    offset = BookOverflowSupport.next_offset

    response = when_a_reader_asks_for_a_suggestion(EMAIL)

    then_the_response_is_the_book(response)
    then_the_suggestion_is_on_the_topic(EMAIL, from_offset: offset)
  end

  def test_rejectsARequestWithoutAnEmail
    given_classic_books_has_a_book
    offset = BookOverflowSupport.next_offset

    response = when_a_reader_asks_without_an_email

    then_the_response_is_bad_request(response)
    then_classic_books_is_not_called
    then_nothing_is_published_from(offset)
  end

  private

  def given_classic_books_has_a_book
    stub_classic_books
  end

  def when_a_reader_asks_for_a_suggestion(email)
    get_suggestion(email: email)
  end

  def when_a_reader_asks_without_an_email
    get_suggestion
  end

  def then_the_response_is_the_book(response)
    assert_equal "200", response.code
    assert_equal BookOverflowSupport::BOOK, JSON.parse(response.body)
    assert_requested :get, "#{BookOverflowSupport::CLASSIC_BOOKS_URL}/ClassicBooks/random", times: 1
  end

  def then_the_suggestion_is_on_the_topic(email, from_offset:)
    message = BookOverflowSupport.read_suggestion_for(email, from_offset: from_offset)
    refute_nil message, "No suggestion for #{email} arrived on the topic"
    assert_equal BookOverflowSupport::BOOK["name"], message["suggestion"]["name"]
    assert_equal BookOverflowSupport::BOOK["authors"], message["suggestion"]["authors"]
  end

  def then_the_response_is_bad_request(response)
    assert_equal "400", response.code
    assert_equal "The email parameter is required", JSON.parse(response.body)["message"]
  end

  def then_classic_books_is_not_called
    assert_not_requested :get, "#{BookOverflowSupport::CLASSIC_BOOKS_URL}/ClassicBooks/random"
  end

  def then_nothing_is_published_from(offset)
    assert_empty BookOverflowSupport.offsets_written_since(offset)
  end
end
