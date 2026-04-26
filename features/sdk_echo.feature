Feature: Non-streaming SendMessage echo over JSON-RPC
  As a user
  I want to send a user message and receive a deterministic agent reply
  So that I can rely on JSON-RPC SendMessage for simple round-trips

  Background:
    Given an echo JSON-RPC agent server is running
    And a client is created from the agent card

  Scenario: User message receives agent reply
    When the client sends a user message with text "hi"
    Then SendMessage succeeds
    And the response is an agent message with text "hello"
