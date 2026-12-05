defmodule Alternera.Plugins.SqsElasticMqTest do
  @moduledoc """
  A round trip against a real ElasticMQ, which speaks SQS's JSON protocol:
  send, receive, release, receive again, delete, and an empty receive; and
  the queue as a message source (`Sqs.Source`): receive, ack, a retry with
  a delay, a lapsed hold. The
  step's calls go to it over HTTP from the outbound stub, as the proxy's
  forward side would send them; ElasticMQ does not check signatures, so
  this checks the protocol, not the signer (`sig_v4_test.exs` does).

  Left out by default; with ElasticMQ on port 9324 (`ELASTICMQ_URL`, such
  as `http://127.0.0.1:9326`, for another port or host):

      docker run -d --name alternera-elasticmq -p 9324:9324 softwaremill/elasticmq-native
      mix test --only elasticmq
  """
  use ExUnit.Case, async: false

  alias Alternera.Plugin.Location
  alias Alternera.Plugin.Provisional.Source, as: Contract
  alias Alternera.Plugin.Test, as: PluginTest
  alias Alternera.Plugins.Sqs
  alias Alternera.Plugins.Sqs.Source

  @moduletag :elasticmq

  @user "0192f0c4-0000-7000-8000-000000000001"
  @request %{
    id: "exch-1",
    method: "POST",
    host: "example.com",
    url: "http://example.com/orders",
    headers: %{"content-type" => "application/json"}
  }

  setup_all do
    {:ok, _apps} = Application.ensure_all_started(:inets)
    :ok
  end

  # A queue of each test's own: what one leaves in it never reaches another.
  setup do
    base = System.get_env("ELASTICMQ_URL", "http://127.0.0.1:9324")
    name = "alternera-test-#{System.unique_integer([:positive])}"

    {200, %{"QueueUrl" => named}} =
      http_post(base <> "/", "CreateQueue", %{"QueueName" => name})

    # ElasticMQ names a queue under its own address (`localhost:9324`),
    # whatever port it is published on: the path is the queue's, the
    # address is the one it answers on.
    queue_url = base <> URI.parse(named).path

    on_exit(fn -> http_post(base <> "/", "DeleteQueue", %{"QueueUrl" => queue_url}) end)
    %{queue_url: queue_url}
  end

  setup do
    PluginTest.stub_outbound(fn request, _context, _opts ->
      {status, headers, body} = send_http(request)
      {:ok, %{status: status, headers: headers, body: body, exchange_id: "live"}}
    end)

    :ok
  end

  defp settings(queue_url, operation, more) do
    Map.merge(
      %{
        "operation" => operation,
        "direction" => "request",
        "queue_url" => queue_url,
        "region" => "elasticmq",
        "access_key_id" => "x",
        "secret_access_key" => "{{secret.SQS_SECRET}}",
        "proxy_user_id" => @user
      },
      more
    )
  end

  defp context(overrides \\ %{}),
    do: PluginTest.context(Map.merge(%{test_secrets: %{"SQS_SECRET" => "x"}}, overrides))

  defp run(queue_url, operation, more, context \\ context()) do
    PluginTest.run_step(
      PluginTest.step!(Sqs, settings(queue_url, operation, more)),
      :request,
      @request,
      context
    )
  end

  test "send, receive, release, receive again, delete, and nothing left", %{queue_url: queue} do
    vars = %{"order" => %{"id" => 7}}
    send_context = context(%{view: %{Location.empty_view() | vars: vars}})

    assert {:cont, _request, %{values: %{"message_id" => id, "status" => 200}}} =
             run(
               queue,
               "send",
               %{
                 "source" => %{"in" => "vars", "name" => "order"},
                 "attributes" => [%{"name" => "origin", "value" => "${method}"}]
               },
               send_context
             )

    receive_settings = %{"wait_time_s" => 1, "visibility_timeout_s" => 30}

    assert {:cont, _request, %{values: %{"count" => 1, "message" => first}}} =
             run(queue, "receive", receive_settings)

    assert %{
             "message_id" => ^id,
             "json" => %{"id" => 7},
             "attributes" => %{"origin" => "POST"},
             "receive_count" => 1,
             "system_attributes" => %{"SentTimestamp" => _}
           } = first

    # Hidden for 30 s: a second receive gets nothing.
    assert {:return, nil, _summary} = run(queue, "receive", %{"wait_time_s" => 0})

    assert {:cont, _request, %{values: %{"status" => 200}}} =
             run(queue, "release", %{"receipt_handle" => first["receipt_handle"]})

    assert {:cont, _request, %{values: %{"message" => again}}} =
             run(queue, "receive", receive_settings)

    assert %{"message_id" => ^id, "receive_count" => 2} = again

    assert {:cont, _request, %{values: %{"status" => 200}}} =
             run(queue, "delete", %{"receipt_handle" => again["receipt_handle"]})

    assert {:return, nil, %{status: 200}} =
             run(queue, "receive", %{"wait_time_s" => 1, "visibility_timeout_s" => 0})
  end

  test "an immediate receive deletes the batch", %{queue_url: queue} do
    for n <- 1..3 do
      ctx = context(%{view: %{Location.empty_view() | vars: %{"n" => "m#{n}"}}})

      assert {:cont, _, _} =
               run(queue, "send", %{"source" => %{"in" => "vars", "name" => "n"}}, ctx)
    end

    received =
      Stream.repeatedly(fn ->
        run(queue, "receive", %{
          "wait_time_s" => 1,
          "max_messages" => 10,
          "delete" => "immediate"
        })
      end)
      |> Enum.take_while(&match?({:cont, _, _}, &1))
      |> Enum.flat_map(fn {:cont, _, %{values: values}} -> values["messages"] end)

    assert received |> Enum.map(& &1["body"]) |> Enum.sort() == ~w(m1 m2 m3)
    assert {:return, nil, _} = run(queue, "receive", %{"wait_time_s" => 0})
  end

  test "counts says what waits and what is in flight", %{queue_url: queue} do
    for n <- 1..2 do
      ctx = context(%{view: %{Location.empty_view() | vars: %{"n" => "m#{n}"}}})

      assert {:cont, _, _} =
               run(queue, "send", %{"source" => %{"in" => "vars", "name" => "n"}}, ctx)
    end

    assert {:cont, _, %{values: %{"waiting" => 2, "in_flight" => 0}}} = run(queue, "counts", %{})

    assert {:cont, _, %{values: %{"count" => 1}}} =
             run(queue, "receive", %{"wait_time_s" => 1, "visibility_timeout_s" => 30})

    assert {:cont, _, %{values: %{"waiting" => 1, "in_flight" => 1}}} =
             run(queue, "counts", %{})
  end

  test "a queue that does not exist fails http_status with SQS's code", %{queue_url: queue} do
    missing = String.replace(queue, ~r{[^/]+\z}, "no-such-queue")

    assert {:error, "http_status", message, %{status: 400}} =
             run(missing, "receive", %{"wait_time_s" => 0})

    assert message =~ "QueueDoesNotExist"
  end

  describe "the source" do
    setup %{queue_url: queue} do
      settings = %{
        "queue_url" => queue,
        "region" => "elasticmq",
        "access_key_id" => "x",
        "secret_access_key" => "{{secret.SQS_SECRET}}"
      }

      {:ok, opts} = Contract.init(Source, settings)
      context = PluginTest.source_context(Source, %{test_secrets: %{"SQS_SECRET" => "x"}})
      {:ok, session} = Source.open(opts, context)
      %{session: session}
    end

    test "receives, acks, retries after a delay, and gets back a message whose hold lapsed",
         %{queue_url: queue, session: session} do
      for n <- 1..3,
          do:
            {200, _} =
              http_post(base(), "SendMessage", %{"QueueUrl" => queue, "MessageBody" => "m#{n}"})

      messages = receive_all(session, 3, 2_000)
      assert messages |> Enum.map(& &1.body) |> Enum.sort() == ~w(m1 m2 m3)
      assert Enum.all?(messages, &(&1.receive_count == 1 and match?(%DateTime{}, &1.sent_at)))
      by_body = Map.new(messages, &{&1.body, &1})

      assert {:ok, [_acked, _retried] = answers} =
               Source.settle(session, [
                 {by_body["m1"].handle, :ack},
                 {by_body["m2"].handle, {:retry, 4_000}}
               ])

      assert Enum.all?(answers, &(elem(&1, 1) == :ok))

      # m3's 2 s hold lapses first; m2 waits out its 4 s delay.
      Process.sleep(2_500)
      assert [%{body: "m3", receive_count: 2}] = receive_all(session, 1, 30_000)
      Process.sleep(2_000)
      assert [%{body: "m2", receive_count: 2} = m2] = receive_all(session, 1, 30_000)

      # A handle whose hold lapsed is refused; the new one is settled.
      assert {:ok, [{_old, {:error, "sqs_failure", _}}, {_new, :ok}]} =
               Source.settle(session, [{by_body["m3"].handle, :ack}, {m2.handle, :ack}])
    end

    test "an extended hold outlasts the hold it was received with, counted from the extend",
         %{queue_url: queue, session: session} do
      for n <- 1..2,
          do:
            {200, _} =
              http_post(base(), "SendMessage", %{"QueueUrl" => queue, "MessageBody" => "e#{n}"})

      [m1, _m2] = receive_all(session, 2, 2_000) |> Enum.sort_by(& &1.body)

      # One second in, m1's hold is extended by 4 s; m2's lapses at 2 s.
      Process.sleep(1_000)
      assert {:ok, [{_handle, :ok}]} = Source.extend(session, [{m1.handle, 4_000}])

      Process.sleep(1_500)
      assert [%{body: "e2", receive_count: 2} = again] = receive_all(session, 2, 30_000)

      # Counted from the extend: back about 5 s after the receive.
      Process.sleep(3_000)
      assert [%{body: "e1", receive_count: 2} = back] = receive_all(session, 1, 30_000)

      # A handle whose hold lapsed is refused an extend, as a settle is.
      assert {:ok, [{_old, {:error, "sqs_failure", _}}]} =
               Source.extend(session, [{m1.handle, 4_000}])

      assert {:ok, _settled} = Source.settle(session, [{again.handle, :ack}, {back.handle, :ack}])
    end
  end

  # Up to `count` messages, polling a second at a time until they came or a
  # poll brings none.
  defp receive_all(session, count, hold_ms, got \\ []) do
    case Source.receive(session, count - length(got), 1_000, hold_ms) do
      {:ok, []} -> got
      {:ok, more} when length(got) + length(more) >= count -> got ++ more
      {:ok, more} -> receive_all(session, count, hold_ms, got ++ more)
    end
  end

  defp base, do: System.get_env("ELASTICMQ_URL", "http://127.0.0.1:9324") <> "/"

  ## HTTP

  defp http_post(url, action, body) do
    {status, _headers, answer} =
      send_http(%{
        method: "POST",
        url: url,
        headers: [
          {"content-type", "application/x-amz-json-1.0"},
          {"x-amz-target", "AmazonSQS." <> action}
        ],
        body: Jason.encode!(body)
      })

    {status, if(answer == "", do: nil, else: Jason.decode!(answer))}
  end

  defp send_http(%{method: "POST", url: url, headers: headers, body: body}) do
    {content_type, others} =
      case List.keytake(headers, "content-type", 0) do
        {{_, type}, rest} -> {type, rest}
        nil -> {"application/octet-stream", headers}
      end

    request =
      {String.to_charlist(url), Enum.map(others, fn {k, v} -> {~c"#{k}", ~c"#{v}"} end),
       String.to_charlist(content_type), IO.iodata_to_binary(body)}

    {:ok, {{_version, status, _reason}, answer_headers, answer}} =
      :httpc.request(:post, request, [timeout: 30_000], body_format: :binary)

    {status, Enum.map(answer_headers, fn {k, v} -> {to_string(k), to_string(v)} end), answer}
  end
end
