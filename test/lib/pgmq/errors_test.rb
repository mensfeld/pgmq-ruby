# frozen_string_literal: true

describe "PGMQ::Errors" do
  describe "error hierarchy" do
    it "has BaseError inheriting from StandardError" do
      assert_equal StandardError, PGMQ::Errors::BaseError.superclass
    end

    it "has ConnectionError inheriting from BaseError" do
      assert_equal PGMQ::Errors::BaseError, PGMQ::Errors::ConnectionError.superclass
    end

    it "has QueueNotFoundError inheriting from BaseError" do
      assert_equal PGMQ::Errors::BaseError, PGMQ::Errors::QueueNotFoundError.superclass
    end

    it "has MessageNotFoundError inheriting from BaseError" do
      assert_equal PGMQ::Errors::BaseError, PGMQ::Errors::MessageNotFoundError.superclass
    end

    it "has SerializationError inheriting from BaseError" do
      assert_equal PGMQ::Errors::BaseError, PGMQ::Errors::SerializationError.superclass
    end

    it "has ConfigurationError inheriting from BaseError" do
      assert_equal PGMQ::Errors::BaseError, PGMQ::Errors::ConfigurationError.superclass
    end

    it "has InvalidQueueNameError inheriting from BaseError" do
      assert_equal PGMQ::Errors::BaseError, PGMQ::Errors::InvalidQueueNameError.superclass
    end

    it "has MessageInvalidError inheriting from BaseError" do
      assert_equal PGMQ::Errors::BaseError, PGMQ::Errors::MessageInvalidError.superclass
    end

    it "has MultiQueueInvalidError inheriting from BaseError" do
      assert_equal PGMQ::Errors::BaseError, PGMQ::Errors::MultiQueueInvalidError.superclass
    end

    it "has AutovacuumSettingsInvalidError inheriting from BaseError" do
      assert_equal PGMQ::Errors::BaseError, PGMQ::Errors::AutovacuumSettingsInvalidError.superclass
    end
  end

  describe "error instantiation" do
    it "creates ConnectionError with message" do
      error = PGMQ::Errors::ConnectionError.new("test connection error")

      assert_equal "test connection error", error.message
    end

    it "creates InvalidQueueNameError with message" do
      error = PGMQ::Errors::InvalidQueueNameError.new("invalid name")

      assert_equal "invalid name", error.message
    end
  end

  describe PGMQ::Errors::ConnectionError do
    it "defaults to no first error and one attempt, also when raised with a message only" do
      error = assert_raises(PGMQ::Errors::ConnectionError) { raise PGMQ::Errors::ConnectionError, "lost" }

      assert_nil error.first_error
      assert_equal 1, error.attempts
      assert_equal "lost", error.message
    end

    it "does not raise from the detailed message when the first error's text is badly encoded" do
      invalid = PG::ConnectionBad.new((+"bad \xff byte").force_encoding(Encoding::UTF_8))
      binary = PG::ConnectionBad.new("x\xff".b)

      [invalid, binary].each do |first|
        error = PGMQ::Errors::ConnectionError.new("Database connection error: \u00e9", first_error: first, attempts: 2)

        assert_includes error.detailed_message, "first attempt:"
        assert_includes error.full_message(highlight: false), "Database connection error: \u00e9"
      end
    end

    it "names the first error on one line in the detailed message only" do
      first = PG::ConnectionBad.new("server closed the connection unexpectedly\n\tThis probably means ...\n")
      error = PGMQ::Errors::ConnectionError.new("Database connection error: x", first_error: first, attempts: 2)

      assert_equal "Database connection error: x", error.message
      assert_equal "Database connection error: x (PGMQ::Errors::ConnectionError) (first attempt: server closed " \
                   "the connection unexpectedly This probably means ...)", error.detailed_message
    end
  end
end
