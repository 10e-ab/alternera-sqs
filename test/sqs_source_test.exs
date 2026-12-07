defmodule Alternera.Plugins.SqsSourceTest do
  @moduledoc """
  The SQS queue as a message source (`Sqs.Source`), checked with the SDK's
  source contract and a stub that plays SQS (`Plugin.Test.stub_outbound/1`);
  the secret access key comes from the context's `:test_secrets`.
  """
  use ExUnit.Case, async: true
  use Alternera.Plugin.Test.Contract

  alias Alternera.Plugin.Provisional.Source, as: Contract
  alias Alternera.Plugin.Test, as: PluginTest
  alias Alternera.Plugins.Sqs
  alias Alternera.Plugins.Sqs.Source

  @queue "https://sqs.eu-north-1.amazonaws.com/123456789012/orders"
  @endpoint "https://sqs.eu-north-1.amazonaws.com/"
  @secret "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"
  @token "FQoGZXIvYXdzEXAMPLEsessiontoken//+abc=="

  @settings %{
    "queue_url" => @queue,
    "access_key_id" => "AKIDEXAMPLE",
    "secret_access_key" => "{{secret.AWS_SECRET}}"
  }

  source_contract(Source,
    plugin: Sqs,
    settings: [
      @settings,
      %{
        "queue_url" => "{{ORDERS_QUEUE_URL}}",
        "access_key_id" => "{{AWS_ACCESS_KEY_ID}}",
        "secret_access_key" => "{{secret.AWS_SECRET}}"
      },
      Map.merge(@settings, %{
        "queue_url" => "http://localhost:9324/000000000000/orders",
        "region" => "elasticmq"
      })
    ],
    broker: :broker
  )

  @doc false
  def broker(state) do
    PluginTest.stub_outbound(fn call, _context, _opts -> sqs(state, call) end)
    {@settings, %{test_secrets: %{"AWS_SECRET" => @secret}}}
  end

  # SQS as the contract's three states need it.
  defp sqs(:failing, _call), do: {:error, "connection", "the queue is away"}

  defp sqs(state, call) do
    case action(call) do
      "ReceiveMessage" when state == :messages ->
        answer(200, %{"Messages" => [raw("m1", "h1"), raw("m2", "h2")]})

      "ReceiveMessage" ->
        answer(200, %{})

      batch ->
        answer(200, all_successful(batch, call))
    end
  end

  defp all_successful(_batch, call),
    do: %{"Successful" => Enum.map(body(call)["Entries"], &%{"Id" => &1["Id"]}), "Failed" => []}

  defp raw(id, handle, more \\ %{}) do
    Map.merge(
      %{
        "MessageId" => id,
        "ReceiptHandle" => handle,
        "Body" => ~s({"order": "#{id}"}),
        "Attributes" => %{"ApproximateReceiveCount" => "2", "SentTimestamp" => "1794700000000"},
        "MessageAttributes" => %{
          "source" => %{"DataType" => "String", "StringValue" => "erp"},
          "priority" => %{"DataType" => "Number", "StringValue" => "3"},
          "blob" => %{"DataType" => "Binary", "BinaryValue" => "AAEC"}
        }
      },
      more
    )
  end

  defp answer(status, json),
    do: {:ok, %{status: status, headers: [], body: Jason.encode!(json), exchange_id: nil}}

  defp action(call) do
    {_name, target} = List.keyfind(call.headers, "x-amz-target", 0)
    String.replace_prefix(target, "AmazonSQS.", "")
  end

  defp body(call), do: Jason.decode!(call.body)

  defp signature(call) do
    {_name, authorization} = List.keyfind(call.headers, "authorization", 0)
    authorization |> String.split("Signature=") |> List.last()
  end

  # A session over a stub that tells the test of each call and answers with `answer`.
  defp open(answer, settings \\ @settings, secrets \\ %{"AWS_SECRET" => @secret}) do
    test = self()

    PluginTest.stub_outbound(fn call, context, opts ->
      send(test, {:called, action(call), body(call), call, context, opts})
      answer.(action(call), call)
    end)

    {:ok, opts} = Contract.init(Source, settings)

    context = PluginTest.source_context(Source, %{test_secrets: secrets})

    {:ok, session} = Source.open(opts, context)
    session
  end

  describe "settings" do
    test "every one but the region is required; the region when the URL names none" do
      assert {:error, messages} = Contract.init(Source, %{})
      assert Enum.any?(messages, &(&1 =~ "queue_url is required"))
      assert Enum.any?(messages, &(&1 =~ "access_key_id is required"))
      assert Enum.any?(messages, &(&1 =~ "secret_access_key is required"))

      local = Map.put(@settings, "queue_url", "http://localhost:9324/000000000000/orders")
      assert {:error, ["region is required: localhost names none"]} = Contract.init(Source, local)

      assert {:ok, %{region: "elasticmq"}} =
               Contract.init(Source, Map.put(local, "region", "elasticmq"))
    end

    test "a queue URL that is no URL is refused, one a variable fills is checked when it opens" do
      # One message for it: the region is not checked against a refused URL.
      assert {:error, [message]} =
               Contract.init(Source, Map.put(@settings, "queue_url", "orders"))

      assert message =~ "is not a queue URL"

      assert {:ok, opts} = Contract.init(Source, Map.put(@settings, "queue_url", "{{QUEUE}}"))
      context = PluginTest.source_context(Source, %{test_secrets: %{"AWS_SECRET" => @secret}})
      assert {:error, "invalid_config", _message} = Source.open(opts, context)
    end

    test "a region given wins, one only blanks is none, one not text is refused" do
      assert {:ok, %{region: "us-east-1"}} =
               Contract.init(Source, Map.put(@settings, "region", " us-east-1 "))

      assert {:ok, %{region: nil}} = Contract.init(Source, Map.put(@settings, "region", "  "))
      assert {:error, [message]} = Contract.init(Source, Map.put(@settings, "region", 7))
      assert message =~ "region must be text"
    end

    test "the secret is one tenant secret reference, never the key" do
      assert {:error, [message]} =
               Contract.init(Source, Map.put(@settings, "secret_access_key", @secret))

      assert message =~ "secret_access_key is one tenant secret reference"
    end

    test "a secret the tenant does not have fails the open, auth_failed" do
      {:ok, opts} = Contract.init(Source, @settings)

      assert {:error, "auth_failed", _message} =
               Source.open(opts, PluginTest.source_context(Source))
    end

    test "a tenant variable left unset at open fails it, not signed as its text" do
      context = PluginTest.source_context(Source, %{test_secrets: %{"AWS_SECRET" => @secret}})

      for {key, value} <- [
            {"access_key_id", "{{AWS_ACCESS_KEY_ID}}"},
            {"region", "{{AWS_REGION}}"}
          ] do
        {:ok, opts} = Contract.init(Source, Map.put(@settings, key, value))

        assert {:error, "invalid_config", message} = Source.open(opts, context)
        assert message =~ "#{key} holds a tenant variable that is not set"
      end
    end

    test "the session token is optional, one tenant secret reference" do
      assert {:ok, %{session_token: nil}} = Contract.init(Source, @settings)

      assert {:ok, %{session_token: "{{secret.AWS_TOKEN}}"}} =
               Contract.init(Source, Map.put(@settings, "session_token", "{{secret.AWS_TOKEN}}"))

      assert {:error, [message]} =
               Contract.init(Source, Map.put(@settings, "session_token", @token))

      assert message =~ "session_token is one tenant secret reference"

      assert %{reveal: true, required: false} =
               Enum.find(Source.source_schema(), &(&1.key == "session_token"))

      # One the tenant does not have fails the open.
      {:ok, opts} =
        Contract.init(Source, Map.put(@settings, "session_token", "{{secret.AWS_TOKEN}}"))

      context = PluginTest.source_context(Source, %{test_secrets: %{"AWS_SECRET" => @secret}})
      assert {:error, "auth_failed", message} = Source.open(opts, context)
      assert message =~ "session token"
    end

    test "SQS's own limits are its capabilities" do
      {:ok, opts} = Contract.init(Source, @settings)

      assert Source.capabilities(opts) == %{
               max_batch: 10,
               max_wait_ms: 20_000,
               max_hold_ms: 43_200_000,
               extend_hold: true
             }
    end
  end

  describe "receive/4" do
    test "asks for the free slots, the wait and the hold in seconds, signed, as the proxy user" do
      session = open(fn _action, _call -> answer(200, %{}) end)
      assert Source.receive(session, 4, 20_000, 30_001) == {:ok, []}

      assert_receive {:called, "ReceiveMessage", body, call, context, opts}

      assert %{
               "QueueUrl" => @queue,
               "MaxNumberOfMessages" => 4,
               "WaitTimeSeconds" => 20,
               "VisibilityTimeout" => 31,
               "MessageAttributeNames" => ["All"],
               "MessageSystemAttributeNames" => ["All"]
             } = body

      assert call.url == @endpoint

      assert {_name, "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/" <> _} =
               List.keyfind(call.headers, "authorization", 0)

      assert opts[:as] == {:proxy_user, context.proxy_user_id}
      assert opts[:redact_credentials?] == true
      assert opts[:timeout_ms] == 25_000
    end

    test "sends and signs the session token" do
      settings = Map.put(@settings, "session_token", "{{secret.AWS_TOKEN}}")
      secrets = %{"AWS_SECRET" => @secret, "AWS_TOKEN" => @token}
      session = open(fn _action, _call -> answer(200, %{}) end, settings, secrets)

      assert Source.receive(session, 1, 0, 30_000) == {:ok, []}
      assert_receive {:called, "ReceiveMessage", _body, call, _context, _opts}
      assert {_name, @token} = List.keyfind(call.headers, "x-amz-security-token", 0)
      {_name, authorization} = List.keyfind(call.headers, "authorization", 0)
      assert authorization =~ "SignedHeaders=content-type;host;x-amz-date;x-amz-security-token;"
    end

    test "reveals the secrets for each call, so a rotated one takes without a reopen" do
      session = open(fn _action, _call -> answer(200, %{}) end)
      assert Source.receive(session, 1, 0, 30_000) == {:ok, []}
      assert_receive {:called, _action, _body, first, _context, _opts}

      rotated = put_in(session.context.test_secrets, %{"AWS_SECRET" => "rotated-secret"})
      assert Source.receive(rotated, 1, 0, 30_000) == {:ok, []}
      assert_receive {:called, _action, _body, second, _context, _opts}

      refute signature(first) == signature(second)
      # The session keeps the reference, never the value.
      refute inspect(session.target) =~ @secret
      assert session.target.secret_access_key == "{{secret.AWS_SECRET}}"

      # A secret gone from the tenant fails the call, auth_failed.
      gone = put_in(session.context.test_secrets, %{})
      assert {:error, "auth_failed", _message} = Source.receive(gone, 1, 0, 30_000)
    end

    test "makes each message the contract's, its Binary attributes left out" do
      session = open(fn _action, _call -> answer(200, %{"Messages" => [raw("m1", "h1")]}) end)

      assert {:ok, [message]} = Source.receive(session, 10, 0, 30_000)

      assert message == %{
               id: "m1",
               handle: "h1",
               body: ~s({"order": "m1"}),
               attributes: %{"source" => "erp", "priority" => "3"},
               receive_count: 2,
               sent_at: DateTime.from_unix!(1_794_700_000_000, :millisecond)
             }

      assert {:ok, _message} = Contract.check_message(message)
    end

    test "a status outside 2xx is http_status with SQS's error, a broken answer invalid_response" do
      error = %{"__type" => "com.amazonaws.sqs#AccessDenied", "message" => "no"}
      session = open(fn _action, _call -> answer(403, error) end)

      assert {:error, "http_status", "SQS answered ReceiveMessage 403: AccessDenied: no"} =
               Source.receive(session, 1, 0, 30_000)

      session = open(fn _action, _call -> answer(200, %{"Messages" => [%{"Body" => "x"}]}) end)
      assert {:error, "invalid_response", _message} = Source.receive(session, 1, 0, 30_000)
    end
  end

  describe "settle/2" do
    test "acks delete and retries change the visibility, the delay rounded up, ten a call" do
      session = open(fn action, call -> answer(200, all_successful(action, call)) end)
      acks = for n <- 1..11, do: {"a#{n}", :ack}
      retries = [{"r1", {:retry, 1_500}}, {"r2", {:retry, 0}}, {"r3", :reject}]

      assert {:ok, answers} = Source.settle(session, acks ++ retries)
      assert Enum.map(answers, &elem(&1, 0)) == Enum.map(acks ++ retries, &elem(&1, 0))
      assert Enum.all?(answers, &(elem(&1, 1) == :ok))

      assert_receive {:called, "DeleteMessageBatch", %{"Entries" => first}, _call, _ctx, _opts}
      assert_receive {:called, "DeleteMessageBatch", %{"Entries" => second}, _call, _ctx, _opts}
      assert {length(first), length(second)} == {10, 1}
      assert %{"Id" => "0", "ReceiptHandle" => "a1"} = hd(first)

      assert_receive {:called, "ChangeMessageVisibilityBatch", %{"Entries" => changes}, _c, _x,
                      _o}

      assert Enum.map(changes, & &1["VisibilityTimeout"]) == [2, 0, 0]
    end

    test "a handle the batch refuses answers sqs_failure; the others are settled" do
      session =
        open(fn _action, _call ->
          answer(200, %{
            "Successful" => [%{"Id" => "0"}],
            "Failed" => [
              %{"Id" => "1", "Code" => "ReceiptHandleIsInvalid", "Message" => "expired"}
            ]
          })
        end)

      assert {:ok, [{"h1", :ok}, {"h2", {:error, "sqs_failure", message}}]} =
               Source.settle(session, [{"h1", :ack}, {"h2", :ack}])

      assert message =~ "ReceiptHandleIsInvalid: expired"
    end

    test "a handle the answer names neither way is not settled: invalid_response" do
      for answer <- [%{}, %{"Successful" => [%{"Id" => "1"}]}, %{"Failed" => [%{"Code" => "X"}]}] do
        session = open(fn _action, _call -> answer(200, answer) end)

        assert {:ok, [{"h1", {:error, "invalid_response", message}}, {"h2", second}]} =
                 Source.settle(session, [{"h1", :ack}, {"h2", :ack}])

        assert message =~ "does not name it settled"
        if answer["Successful"], do: assert(second == :ok)
      end
    end

    test "a call that fails answers its failure for each of its handles" do
      session = open(fn _action, _call -> {:error, "timeout", "no answer"} end)

      assert {:ok,
              [{"h1", {:error, "timeout", "no answer"}}, {"h2", {:error, "timeout", "no answer"}}]} =
               Source.settle(session, [{"h1", :ack}, {"h2", {:retry, 1_000}}])
    end
  end

  describe "extend/2" do
    test "lengthens each hold with a visibility change, in seconds rounded up, ten a call" do
      session = open(fn action, call -> answer(200, all_successful(action, call)) end)
      holds = for n <- 1..11, do: {"h#{n}", 30_001}

      assert {:ok, answers} = Source.extend(session, holds)
      assert answers == Enum.map(holds, fn {handle, _hold} -> {handle, :ok} end)

      assert_receive {:called, "ChangeMessageVisibilityBatch", %{"Entries" => first}, _c, _x, _o}
      assert_receive {:called, "ChangeMessageVisibilityBatch", %{"Entries" => second}, _c, _x, _o}
      assert {length(first), length(second)} == {10, 1}

      assert %{"Id" => "0", "ReceiptHandle" => "h1", "VisibilityTimeout" => 31} = hd(first)
      assert Enum.all?(first ++ second, &(&1["VisibilityTimeout"] == 31))
    end

    test "a handle SQS refuses, or does not name, is not extended" do
      session =
        open(fn _action, _call ->
          answer(200, %{
            "Successful" => [%{"Id" => "0"}],
            "Failed" => [%{"Id" => 1, "Code" => "MessageNotInflight", "Message" => "gone"}]
          })
        end)

      assert {:ok,
              [
                {"h1", :ok},
                {"h2", {:error, "sqs_failure", refused}},
                {"h3", {:error, "invalid_response", _unnamed}}
              ]} = Source.extend(session, [{"h1", 1_000}, {"h2", 1_000}, {"h3", 1_000}])

      assert refused =~ "MessageNotInflight: gone"
    end
  end

  describe "empty_receive?/2" do
    @receive_headers [{"X-Amz-Target", "AmazonSQS.ReceiveMessage"}]

    defp receive_call(headers \\ @receive_headers),
      do: %{method: "POST", url: @endpoint, headers: headers}

    test "a receive answered with no message is empty, whatever form the nothing takes" do
      for body <- ["", "{}", ~s({"Messages":[]})] do
        assert Source.empty_receive?(receive_call(), %{status: 200, headers: [], body: body})
      end
    end

    test "a receive that brought a message, failed, or answered unreadably is not" do
      full = ~s({"Messages":[{"MessageId":"m1","ReceiptHandle":"h1","Body":"x"}]})

      refute Source.empty_receive?(receive_call(), %{status: 200, headers: [], body: full})
      refute Source.empty_receive?(receive_call(), %{status: 500, headers: [], body: "{}"})
      refute Source.empty_receive?(receive_call(), %{status: 200, headers: [], body: "not json"})
      refute Source.empty_receive?(receive_call(), %{status: 200, headers: [], body: nil})
    end

    test "a settle call is never an empty receive" do
      delete = receive_call([{"x-amz-target", "AmazonSQS.DeleteMessageBatch"}])
      refute Source.empty_receive?(delete, %{status: 200, headers: [], body: "{}"})
    end
  end
end
