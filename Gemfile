# frozen_string_literal: true

source "https://rubygems.org"

gemspec

group :development, :test do
  gem "rake"
  gem "minitest"
  gem "mocha"
  gem "async", "~> 2.6" # Fiber Scheduler for concurrent I/O testing
end

group :test do
  # Coverage runs only on Ruby 4.1, so SimpleCov may drop support for older versions we test on
  gem "simplecov", require: false, install_if: -> { RUBY_ENGINE == "ruby" && RUBY_VERSION.start_with?("4.1.") }
  gem "warning"
end
