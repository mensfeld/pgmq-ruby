# frozen_string_literal: true

module PGMQ
  # PGMQ errors namespace
  module Errors
    # Base error class for all PGMQ errors
    class BaseError < StandardError; end

    # Raised when a database call fails, not only when the connection to PostgreSQL fails or is lost.
    # {PGMQ::Connection#with_connection} wraps every `PG::Error` (for example a missing queue, invalid JSON or an
    # invalid integer) in this class, with the message "Database connection error: ...". It also raises it for
    # connection pool timeouts and a closed pool. Outside a transaction, the original error is in `#cause`.
    # {PGMQ::Client#transaction} raises it when the transaction fails. Then `#cause` is the error raised in the block;
    # for a database error that is the inner {ConnectionError}, with the `PG::Error` in its own `#cause`.
    #
    # With `auto_reconnect`, a lost connection makes {PGMQ::Connection#with_connection} run its block once more.
    # When that run fails too, `#cause` is the second run's error; {#first_error} keeps the first run's, which tells
    # whether a statement may already have reached the server.
    class ConnectionError < BaseError
      # @return [PG::Error, nil] the error the block raised on its first run, when {PGMQ::Connection#with_connection}
      #   ran it again; nil when the block ran once, or when the first attempt failed in the health check before the
      #   block ran
      attr_reader :first_error

      # @return [Integer] how many times {PGMQ::Connection#with_connection} checked out a connection: 2 after a re-run,
      #   else 1. A failed health check counts as a checkout: when the block ran once after one, a database error
      #   gives 2 (with no {#first_error}: nothing was sent on the failed attempt). On a {PGMQ::Client#transaction}
      #   failure, those of the transaction's own checkout; an application error raised on that single run gives 1
      attr_reader :attempts

      # @param message [String, nil] error message
      # @param first_error [PG::Error, nil] the error the block raised on its first run, when it ran again
      # @param attempts [Integer] connection checkouts made, 1 or 2
      def initialize(message = nil, first_error: nil, attempts: 1)
        super(message)
        @first_error = first_error
        @attempts = attempts
      end

      # Appends the first run's error, so logs and uncaught-error output show both runs. {#message} stays the second
      # run's alone, for callers that match on it.
      #
      # @param highlight [Boolean] passed to Exception#detailed_message
      # @return [String]
      def detailed_message(highlight: false, **)
        return super unless first_error

        first = first_error.message.to_s.encode(Encoding::UTF_8, invalid: :replace, undef: :replace)
        "#{super.encode(Encoding::UTF_8, invalid: :replace, undef: :replace)} " \
          "(first attempt: #{first.gsub(/\s+/, " ").strip})"
      end
    end

    # Raised when a queue operation is attempted on a non-existent queue
    #
    # @note Not raised by PGMQ-Ruby. A database error for a missing queue raises {ConnectionError}.
    class QueueNotFoundError < BaseError; end

    # Raised when a message cannot be found
    #
    # @note Not raised by PGMQ-Ruby.
    class MessageNotFoundError < BaseError; end

    # Raised when message serialization fails
    #
    # @note Not raised by PGMQ-Ruby.
    class SerializationError < BaseError; end

    # Raised when message deserialization fails
    #
    # @note Not raised by PGMQ-Ruby.
    class DeserializationError < BaseError; end

    # Raised when configuration is invalid
    class ConfigurationError < BaseError; end

    # Raised when a message, headers or a batch to produce do not match {PGMQ::Contracts::Message} or
    # {PGMQ::Contracts::Batch}
    class MessageInvalidError < BaseError; end

    # Raised when the arguments of a multi-queue operation do not match {PGMQ::Contracts::MultiQueue}
    class MultiQueueInvalidError < BaseError; end

    # Raised when autovacuum settings do not match {PGMQ::Contracts::Autovacuum}
    class AutovacuumSettingsInvalidError < BaseError; end

    # Raised when an invalid queue name is provided
    class InvalidQueueNameError < BaseError; end

    # Raised when a transactional client is used outside its transaction (another thread/fiber, or after the block)
    class TransactionError < BaseError; end
  end
end
