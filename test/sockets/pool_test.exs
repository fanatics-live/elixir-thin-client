defmodule Split.Sockets.PoolTest do
  use ExUnit.Case

  alias Split.RPC.Message
  alias Split.Sockets.Pool
  alias Split.Sockets.PoolMetrics

  import ExUnit.CaptureLog

  setup_all context do
    test_id = :erlang.phash2(context.module)
    address = "/tmp/test-splitd-#{test_id}.sock"

    start_supervised!({Split.Test.MockSplitdServer, address: address, name: :"test-#{test_id}"})

    Split.Test.MockSplitdServer.wait_until_listening(address)

    start_supervised!({Split, address: address, pool_name: __MODULE__, pool_size: 10})

    :ok
  end

  describe "send_message/2" do
    test "should checkout a connection from the pool and send the message" do
      message = Message.splits()

      assert {:ok, message} = Pool.send_message(message, pool_name: __MODULE__)

      assert %{
               "p" => %{
                 "s" => _splits
               },
               "s" => 1
             } = message
    end

    test "emits pool queue telemetry events when message is sent successfully" do
      ref =
        :telemetry_test.attach_event_handlers(self(), [
          [:split, :queue, :start],
          [:split, :queue, :stop]
        ])

      message = Message.splits()

      assert {:ok, _response} = Pool.send_message(message, pool_name: __MODULE__)

      assert_received {[:split, :queue, :start], ^ref, _,
                       %{message: ^message, pool_name: __MODULE__}}

      assert_received {[:split, :queue, :stop], ^ref, _,
                       %{message: ^message, pool_name: __MODULE__}}
    end

    test "emits pool queue telemetry events when worker cannot be checked out" do
      ref =
        :telemetry_test.attach_event_handlers(self(), [
          [:split, :queue, :start],
          [:split, :queue, :exception]
        ])

      message = Message.splits()

      assert capture_log(fn ->
               assert {:error, _reason} =
                        Pool.send_message(message, pool_name: __MODULE__, checkout_timeout: 0)
             end) =~
               "The Split SDK was unable to provide a connection within the timeout (0 milliseconds)"

      assert_received {[:split, :queue, :start], ^ref, _,
                       %{message: ^message, pool_name: __MODULE__}}

      assert_received {[:split, :queue, :exception], ^ref, _,
                       %{
                         message: ^message,
                         kind: :exit,
                         reason: {:timeout, {NimblePool, :checkout, [__MODULE__]}},
                         stacktrace: _,
                         pool_name: __MODULE__
                       }}
    end

    test "updates pool utilization metrics" do
      # Send a wait message to the SplitdMockServer to cause it to sleep for 1 millisecond before responding
      message = %{"o" => :wait}

      {:ok, _response} = Pool.send_message(message, pool_name: __MODULE__)

      assert {:ok,
              %Split.Sockets.PoolMetrics{
                connections_available: 9,
                connections_in_use: 1,
                pool_size: 10
              }} = PoolMetrics.get(__MODULE__)

      # Wait for the connection to be returned back to the pool
      wait_connection_checkin()

      assert {:ok,
              %Split.Sockets.PoolMetrics{
                connections_available: 10,
                connections_in_use: 0,
                pool_size: 10
              }} = PoolMetrics.get(__MODULE__)
    end
  end

  # Wait 5 milliseconds, enough time for the connection to be returned back to the pool.
  defp wait_connection_checkin(), do: Process.sleep(5)

  describe "stale connection retry" do
    setup context do
      # Dedicated pool with pool_size: 1 so we can deterministically
      # hit the same connection after restarting the mock server.
      test_id = :erlang.phash2(context.test)
      address = "/tmp/test-splitd-retry-#{test_id}.sock"
      server_name = :"retry-server-#{test_id}"
      pool_name = :"retry-pool-#{test_id}"

      start_supervised!(
        {Split.Test.MockSplitdServer, address: address, name: server_name},
        id: server_name
      )

      Split.Test.MockSplitdServer.wait_until_listening(address)

      start_supervised!(
        {Split, address: address, pool_name: pool_name, pool_size: 1},
        id: pool_name
      )

      {:ok, address: address, server_name: server_name, pool_name: pool_name}
    end

    test "retries transparently when splitd restarts mid-pool-lifecycle", %{
      address: address,
      server_name: server_name,
      pool_name: pool_name
    } do
      message = Message.get_treatment(key: "user-id", feature_name: "feature")

      # Establish a pooled connection
      assert {:ok, _resp} = Pool.send_message(message, pool_name: pool_name)
      wait_connection_checkin()

      # Kill the mock splitd server (simulates splitd sidecar restart).
      # The pooled socket is now stale.
      stop_supervised!(server_name)

      # Restart the mock server on the same address (splitd comes back up)
      start_supervised!(
        {Split.Test.MockSplitdServer, address: address, name: server_name},
        id: server_name
      )

      Split.Test.MockSplitdServer.wait_until_listening(address)

      # This should: hit the stale connection, get :closed, retry with
      # a fresh connection to the new server, and succeed.
      assert {:ok, _resp} = Pool.send_message(message, pool_name: pool_name)
    end

    test "returns error when splitd is completely down (no retry helps)", %{
      server_name: server_name,
      pool_name: pool_name
    } do
      message = Message.get_treatment(key: "user-id", feature_name: "feature")

      # Establish a pooled connection
      assert {:ok, _resp} = Pool.send_message(message, pool_name: pool_name)
      wait_connection_checkin()

      # Kill splitd and don't restart it
      stop_supervised!(server_name)

      # Should fail: stale connection fails, retry also fails (no server)
      assert {:error, _reason} = Pool.send_message(message, pool_name: pool_name)
    end
  end
end
