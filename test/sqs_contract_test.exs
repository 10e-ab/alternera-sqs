defmodule Alternera.Plugins.SqsContractTest do
  @moduledoc """
  The SQS step keeps the plugin contract, checked with the SDK's own kit
  and no proxy around (`cd packages/alternera_plugin_sqs && mix test`): the
  calls go to the stub `Plugin.Test.stub_outbound/1` sets, and the secret
  access key comes from the context's `:test_secrets`.
  """
  use ExUnit.Case, async: true
  use Alternera.Plugin.Test.Contract

  alias Alternera.Plugin.Location
  alias Alternera.Plugin.Settings
  alias Alternera.Plugin.Test, as: PluginTest
  alias Alternera.Plugins.Sqs
  alias Alternera.Plugins.Sqs.SigV4

  @user "0192f0c4-0000-7000-8000-000000000001"
  @queue "https://sqs.eu-north-1.amazonaws.com/123456789012/orders"
  @endpoint "https://sqs.eu-north-1.amazonaws.com/"
  @secret "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"
  @token "FQoGZXIvYXdzEXAMPLEsessiontoken//+abc=="

  @request %{
    id: "exch-1",
    method: "POST",
    host: "example.com",
    url: "http://example.com/orders",
    headers: %{"content-type" => "application/json"}
  }

  defp settings(operation, more \\ %{}) do
    Map.merge(
      %{
        "operation" => operation,
        "direction" => "request",
        "queue_url" => @queue,
        "access_key_id" => "AKIDEXAMPLE",
        "secret_access_key" => "{{secret.AWS_SECRET}}",
        "proxy_user_id" => @user
      },
      more
    )
  end

  plugin_contract(Sqs,
    settings: [
      %{
        "operation" => "send",
        "queue_url" => "https://sqs.eu-north-1.amazonaws.com/123456789012/orders",
        "access_key_id" => "{{AWS_ACCESS_KEY_ID}}",
        "secret_access_key" => "{{secret.AWS_SECRET}}",
        "proxy_user_id" => "0192f0c4-0000-7000-8000-000000000001",
        "direction" => "request",
        "attributes" => [%{"name" => "source", "value" => "${method}"}]
      },
      %{
        "operation" => "receive",
        "queue_url" => "https://sqs.eu-north-1.amazonaws.com/123456789012/orders",
        "proxy_user_id" => "0192f0c4-0000-7000-8000-000000000001",
        "direction" => "request",
        "max_messages" => 5,
        "targets" => [%{"output" => "messages", "to" => %{"in" => "vars", "name" => "msgs"}}]
      },
      %{
        "operation" => "delete",
        "queue_url" => "https://sqs.eu-north-1.amazonaws.com/123456789012/orders",
        "proxy_user_id" => "0192f0c4-0000-7000-8000-000000000001",
        "direction" => "request",
        "receipt_handle" => "${input.item.receipt_handle}"
      },
      %{
        "operation" => "counts",
        "queue_url" => "https://sqs.eu-north-1.amazonaws.com/123456789012/orders",
        "proxy_user_id" => "0192f0c4-0000-7000-8000-000000000001",
        "direction" => "request",
        "targets" => [%{"output" => "waiting", "to" => %{"in" => "vars", "name" => "waiting"}}]
      }
    ]
  )

  defp context(overrides \\ %{}),
    do: PluginTest.context(Map.merge(%{test_secrets: %{"AWS_SECRET" => @secret}}, overrides))

  defp stub(answer) do
    test = self()

    PluginTest.stub_outbound(fn call, _context, opts ->
      send(test, {:called, call, opts})
      answer.(call)
    end)
  end

  defp answer(status, body),
    do: {:ok, %{status: status, headers: [], body: body, exchange_id: "call-#{status}"}}

  defp header(call, name) do
    {_name, value} = List.keyfind(call.headers, name, 0)
    value
  end

  describe "init/1" do
    test "takes each operation's own settings and refuses the others'" do
      assert {:ok, %{operation: "receive", max_messages: 1, wait_time_s: 20}} =
               Sqs.init(settings("receive"))

      assert {:error, ["a receive step does not take attributes"]} =
               Sqs.init(settings("receive", %{"attributes" => []}))

      assert {:error, ["max_messages must be a whole number from 1 to 10"]} =
               Sqs.init(settings("receive", %{"max_messages" => 11}))

      assert {:error, ["receipt_handle is required: " <> _]} =
               Sqs.init(settings("delete"))

      assert {:ok, %{visibility_timeout_s: 0}} =
               Sqs.init(settings("release", %{"receipt_handle" => "h"}))
    end

    test "the secret access key is one secret reference, never the key itself" do
      assert {:error, ["secret_access_key is one tenant secret reference" <> _]} =
               Sqs.init(settings("send", %{"secret_access_key" => @secret}))

      assert {:error, [_]} =
               Sqs.init(settings("send", %{"secret_access_key" => "{{secret.A}}{{secret.B}}"}))

      stamped = "{{secret.AWS_SECRET.abcdefghijklmnopqrstuv}}"

      assert {:ok, %{secret_access_key: ^stamped}} =
               Sqs.init(settings("send", %{"secret_access_key" => stamped}))

      assert [{"{{secret.AWS_SECRET}}", :secret}] =
               Enum.filter(Sqs.templates(settings("send")), &match?({"{{secret." <> _, _}, &1))
    end

    test "checks a literal queue URL and region" do
      assert {:error, ["queue_url \"ftp://x/q\" is not a queue URL" <> _]} =
               Sqs.init(settings("send", %{"queue_url" => "ftp://x/q"}))

      assert {:error, [_]} = Sqs.init(settings("send", %{"queue_url" => "https://sqs.x.com/"}))

      assert {:ok, %{queue_url: "{{QUEUE}}"}} =
               Sqs.init(settings("send", %{"queue_url" => "{{QUEUE}}"}))

      assert {:error, ["region \"EU North\" is not a region's name" <> _]} =
               Sqs.init(settings("send", %{"region" => "EU North"}))
    end

    test "the region and the credentials are configurable; the rest is the step's" do
      configurable = Enum.map(Alternera.Plugin.configurable_fields(Sqs), & &1.key)
      assert Enum.sort(configurable) == ~w(access_key_id region secret_access_key session_token)

      bare = Map.drop(settings("receive"), ~w(access_key_id secret_access_key))

      assert {:ok, %{access_key_id: nil, secret_access_key: nil, session_token: nil}} =
               Sqs.init(bare)
    end

    test "every error at once, each keyed at its field" do
      settings =
        settings("receive", %{
          "queue_url" => "orders",
          "max_messages" => 11,
          "attributes" => [%{"name" => "a", "value" => "1"}],
          "proxy_user_id" => "nobody",
          "targets" => [%{"output" => "waiting", "to" => %{"in" => "vars", "name" => "w"}}]
        })

      # The schema's errors come first: the plugin's own run on settings
      # that passed it.
      assert [%{key: ["max_messages"], rule: :range}] = Settings.errors(Sqs, settings)

      settings = Map.delete(settings, "max_messages")

      assert Enum.map(Settings.errors(Sqs, settings), & &1.key) == [
               ["attributes"],
               ["queue_url"],
               ["proxy_user_id"],
               ["targets", 0, "output"]
             ]

      assert {:error, messages} = Sqs.init(settings)

      assert "To row 1: a receive step has no output \"waiting\": its outputs are messages, message, count, status" in messages

      send =
        settings("send", %{
          "attributes" => [
            %{"name" => "tenant", "value" => "1"},
            %{"name" => "", "value" => ""},
            %{"name" => " tenant ", "value" => "2"},
            %{"name" => "", "value" => "3"}
          ]
        })

      assert [%{key: ["attributes", 2, "name"]}, %{key: ["attributes", 3, "name"]}] =
               Settings.errors(Sqs, send)

      assert {:error,
              ["attribute 3: tenant is named twice", "attribute 4: an attribute needs a name"]} =
               Sqs.init(send)
    end

    test "the session token is optional, one secret reference revealed to sign" do
      assert {:ok, %{session_token: "{{secret.AWS_TOKEN}}"}} =
               Sqs.init(settings("send", %{"session_token" => " {{secret.AWS_TOKEN}} "}))

      assert {:ok, %{session_token: nil}} = Sqs.init(settings("send", %{"session_token" => ""}))

      assert {:error, ["session_token is one tenant secret reference" <> _]} =
               Sqs.init(settings("send", %{"session_token" => @token}))

      assert %{reveal: true, secrecy: :secret, required: false} =
               Enum.find(Sqs.settings_schema(), &(&1.key == "session_token"))
    end

    test "direction takes the sides the schema lists, an answer step's among them" do
      %{type: :direction, allows: allows} =
        Enum.find(Sqs.settings_schema(), &(&1.key == "direction"))

      assert allows == [:request, :response, :answer]

      for direction <- ~w(request response answer) do
        assert {:ok, _opts} = Sqs.init(settings("send", %{"direction" => direction}))
      end
    end
  end

  describe "a lenient load" do
    test "resolves a kept attribute at its stored row, past a row it left out" do
      stub(fn _call -> answer(200, ~s({"MessageId":"m-1"})) end)

      settings =
        settings("send", %{
          "attributes" => [
            %{"name" => String.duplicate("n", 257), "value" => "dropped"},
            %{"name" => "origin", "value" => "${method}"}
          ]
        })

      assert {:ok, %{attributes: [{"origin", "${method}", 1}]}, [_skipped]} = Sqs.load(settings)

      step = PluginTest.step!(Sqs, settings)

      assert {:ok, _body, %{status: 200}, _result} =
               PluginTest.run_step(step, :request_body, "hi", context(%{phase: :request_body}))

      assert_received {:called, call, _opts}

      assert %{"origin" => %{"DataType" => "String", "StringValue" => "GET"}} ==
               Jason.decode!(call.body)["MessageAttributes"]
    end

    test "skips a row the step's own checks refuse, at its stored index" do
      settings =
        settings("send", %{
          "attributes" => [
            %{"name" => String.duplicate("n", 257), "value" => "dropped"},
            %{"name" => "a", "value" => "1"},
            %{"name" => "a", "value" => "2"}
          ]
        })

      assert {:ok, %{attributes: [{"a", "1", 1}]}, skipped} = Sqs.load(settings)
      assert "skipped: attribute 3: a is named twice" in skipped

      # Saving stays strict.
      assert {:error, ["attribute 1: name must be text of at most 256 bytes"]} =
               Sqs.init(settings)

      assert {:error, ["attribute 2: a is named twice"]} =
               Sqs.init(%{settings | "attributes" => tl(settings["attributes"])})
    end

    test "skips a To row of another operation's output, keeping the next at its stored index" do
      settings =
        settings("receive", %{
          "targets" => [
            %{"output" => "message_id", "to" => %{"in" => "vars", "name" => "id"}},
            %{"output" => "count", "to" => %{"in" => "vars", "name" => "n"}},
            %{"output" => "waiting", "to" => %{"in" => "vars", "name" => "w"}}
          ]
        })

      assert {:ok, %{targets: [%{output: "count"}]}, skipped} = Sqs.load(settings)

      assert Enum.any?(skipped, &(&1 =~ ~r/To row 1: .*no output "message_id"/)),
             inspect(skipped)

      assert Enum.any?(skipped, &(&1 =~ ~r/To row 3: .*no output "waiting"/)), inspect(skipped)
    end
  end

  describe "signing" do
    test "a call is a signed JSON POST to the queue's origin" do
      stub(fn _call -> answer(200, ~s({"MessageId":"m-1","MD5OfMessageBody":"x"})) end)

      step =
        PluginTest.step!(
          Sqs,
          settings("send", %{"attributes" => [%{"name" => "origin", "value" => "${method}"}]})
        )

      assert {:ok, _body, %{status: 200}, %{values: %{"message_id" => "m-1", "status" => 200}}} =
               PluginTest.run_step(
                 step,
                 :request_body,
                 ~s({"a":1}),
                 context(%{phase: :request_body})
               )

      assert_received {:called, call, opts}
      assert call.method == "POST"
      assert call.url == @endpoint
      assert opts[:as] == {:proxy_user, @user}
      assert opts[:redact_credentials?] == true
      assert header(call, "content-type") == "application/x-amz-json-1.0"
      assert header(call, "x-amz-target") == "AmazonSQS.SendMessage"
      refute List.keymember?(call.headers, "host", 0)

      assert %{
               "QueueUrl" => @queue,
               "MessageBody" => ~s({"a":1}),
               "MessageAttributes" => %{
                 "origin" => %{"DataType" => "String", "StringValue" => "GET"}
               }
             } == Jason.decode!(call.body)

      # The signature is the one the signer gives for the headers and body
      # sent, the host the URL's, the region its host's.
      amz_date = header(call, "x-amz-date")

      expected =
        SigV4.authorization(
          %{
            method: "POST",
            path: "/",
            query: [],
            headers: [
              {"host", "sqs.eu-north-1.amazonaws.com"},
              {"content-type", "application/x-amz-json-1.0"},
              {"x-amz-date", amz_date},
              {"x-amz-target", "AmazonSQS.SendMessage"}
            ],
            body: call.body
          },
          %{
            access_key_id: "AKIDEXAMPLE",
            secret_access_key: @secret,
            region: "eu-north-1",
            service: "sqs",
            amz_date: amz_date
          }
        )

      assert header(call, "authorization") == expected
      assert expected =~ "Credential=AKIDEXAMPLE/#{binary_part(amz_date, 0, 8)}/eu-north-1/sqs/"
    end

    test "another URL needs a region, and signs its host with the port" do
      stub(fn _call -> answer(200, ~s({"Messages":[]})) end)
      local = "http://127.0.0.1:9324/000000000000/orders"

      assert {:error, "invalid_config", message} =
               PluginTest.run_step(
                 PluginTest.step!(Sqs, settings("receive", %{"queue_url" => local})),
                 :request,
                 @request,
                 context()
               )

      assert message =~ "region is not set"
      refute_received {:called, _call, _opts}

      step = PluginTest.step!(Sqs, settings("receive", %{"queue_url" => local, "region" => "x"}))
      assert {:return, nil, _summary} = PluginTest.run_step(step, :request, @request, context())
      assert_received {:called, %{url: "http://127.0.0.1:9324/"} = call, _opts}
      assert header(call, "authorization") =~ "/x/sqs/aws4_request"
    end

    test "a session token is sent in X-Amz-Security-Token and signed" do
      stub(fn _call -> answer(200, "{}") end)

      step =
        PluginTest.step!(Sqs, settings("receive", %{"session_token" => "{{secret.AWS_TOKEN}}"}))

      ctx = context(%{test_secrets: %{"AWS_SECRET" => @secret, "AWS_TOKEN" => @token}})

      assert {:return, nil, _summary} = PluginTest.run_step(step, :request, @request, ctx)
      assert_received {:called, call, _opts}
      assert header(call, "x-amz-security-token") == @token
      amz_date = header(call, "x-amz-date")

      expected =
        SigV4.authorization(
          %{
            method: "POST",
            path: "/",
            query: [],
            headers: [
              {"host", "sqs.eu-north-1.amazonaws.com"},
              {"content-type", "application/x-amz-json-1.0"},
              {"x-amz-date", amz_date},
              {"x-amz-target", "AmazonSQS.ReceiveMessage"},
              {"x-amz-security-token", @token}
            ],
            body: call.body
          },
          %{
            access_key_id: "AKIDEXAMPLE",
            secret_access_key: @secret,
            session_token: @token,
            region: "eu-north-1",
            service: "sqs",
            amz_date: amz_date
          }
        )

      assert header(call, "authorization") == expected
      assert expected =~ "SignedHeaders=content-type;host;x-amz-date;x-amz-security-token;"

      # Without one, no header.
      stub(fn _call -> answer(200, "{}") end)

      PluginTest.run_step(
        PluginTest.step!(Sqs, settings("receive")),
        :request,
        @request,
        context()
      )

      assert_received {:called, call, _opts}
      refute List.keymember?(call.headers, "x-amz-security-token", 0)
    end

    test "a session token the tenant does not have fails auth_failed and sends nothing" do
      PluginTest.stub_outbound(fn _call, _context, _opts -> flunk("a call went out") end)

      step =
        PluginTest.step!(Sqs, settings("receive", %{"session_token" => "{{secret.AWS_TOKEN}}"}))

      assert {:error, "auth_failed", message} =
               PluginTest.run_step(step, :request, @request, context())

      assert message =~ "session token"
      assert message =~ "AWS_TOKEN"
    end

    test "a secret the tenant does not have fails auth_failed and sends nothing" do
      PluginTest.stub_outbound(fn _call, _context, _opts -> flunk("a call went out") end)

      assert {:error, "auth_failed", message} =
               PluginTest.run_step(
                 PluginTest.step!(Sqs, settings("receive")),
                 :request,
                 @request,
                 PluginTest.context()
               )

      assert message =~ "AWS_SECRET"
      refute message =~ @secret
    end

    test "the region of each AWS queue URL form" do
      alias Alternera.Plugins.Sqs.Client

      assert Client.region_of(@queue) == "eu-north-1"
      assert Client.region_of("https://us-east-2.queue.amazonaws.com/1/q") == "us-east-2"

      assert Client.region_of("https://vpce-1a2b-c3d4.sqs.ap-south-1.vpce.amazonaws.com/1/q") ==
               "ap-south-1"

      assert Client.region_of("https://sqs.cn-north-1.amazonaws.com.cn/1/q") == "cn-north-1"
      assert Client.region_of("http://localhost:9324/1/q") == nil
    end
  end

  describe "send" do
    test "a value that is not text goes as JSON, with the FIFO ids" do
      stub(fn _call -> answer(200, ~s({"MessageId":"m-2"})) end)

      step =
        PluginTest.step!(
          Sqs,
          settings("send", %{
            "source" => %{"in" => "vars", "name" => "order"},
            "message_group_id" => "${method}",
            "deduplication_id" => "d-1",
            "delay_s" => 5
          })
        )

      ctx = context(%{view: %{Location.empty_view() | vars: %{"order" => %{"id" => 7}}}})

      assert {:cont, _request, %{values: %{"message_id" => "m-2"}}} =
               PluginTest.run_step(step, :request, @request, ctx)

      assert_received {:called, call, opts}

      assert %{
               "MessageBody" => ~s({"id":7}),
               "MessageGroupId" => "POST",
               "MessageDeduplicationId" => "d-1",
               "DelaySeconds" => 5
             } = Jason.decode!(call.body)

      # A template that goes into the body names it for the secret scan.
      assert opts[:references].source == %{in: :templates}
    end

    test "a status outside 2xx fails http_status with SQS's code and words" do
      stub(fn _call ->
        answer(
          400,
          ~s({"__type":"com.amazonaws.sqs#QueueDoesNotExist","message":"The specified queue does not exist."})
        )
      end)

      step =
        PluginTest.step!(Sqs, settings("send", %{"source" => %{"in" => "vars", "name" => "x"}}))

      ctx = context(%{view: %{Location.empty_view() | vars: %{"x" => "hi"}}})

      assert {:error, "http_status",
              "SQS answered 400: QueueDoesNotExist: The specified queue does not exist.",
              %{status: 400}} = PluginTest.run_step(step, :request, @request, ctx)
    end
  end

  describe "receive" do
    @messages Jason.encode!(%{
                "Messages" => [
                  %{
                    "MessageId" => "m-1",
                    "ReceiptHandle" => "h-1",
                    "Body" => ~s({"order":1}),
                    "Attributes" => %{"ApproximateReceiveCount" => "2", "SentTimestamp" => "1"},
                    "MessageAttributes" => %{
                      "origin" => %{"DataType" => "String", "StringValue" => "shop"}
                    }
                  },
                  %{"MessageId" => "m-2", "ReceiptHandle" => "h-2", "Body" => "plain"}
                ]
              })

    test "an answer larger than the call reads fails response_too_large, naming the fix" do
      stub(fn _call ->
        {:error, "response_too_large", "the response is larger than 16777216 bytes"}
      end)

      step = PluginTest.step!(Sqs, settings("receive", %{"max_messages" => 10}))

      assert {:error, "response_too_large", message, _extra} =
               PluginTest.run_step(step, :request, @request, context())

      assert message =~ "larger than 16777216 bytes"
      assert message =~ "lower max_messages"
      assert "response_too_large" in Sqs.raises(settings("receive"))
    end

    test "polls, and gives the messages as outputs with their JSON" do
      stub(fn _call -> answer(200, @messages) end)

      step =
        PluginTest.step!(
          Sqs,
          settings("receive", %{"max_messages" => 5, "visibility_timeout_s" => 60})
        )

      assert {:cont, _request, %{values: outputs}} =
               PluginTest.run_step(step, :request, @request, context())

      assert %{"count" => 2, "status" => 200, "message" => %{"message_id" => "m-1"}} = outputs

      assert [
               %{
                 "message_id" => "m-1",
                 "receipt_handle" => "h-1",
                 "receive_count" => 2,
                 "attributes" => %{"origin" => "shop"},
                 "system_attributes" => %{"SentTimestamp" => "1"},
                 "json" => %{"order" => 1}
               },
               %{"message_id" => "m-2", "body" => "plain"} = second
             ] = outputs["messages"]

      refute Map.has_key?(second, "json")

      assert_received {:called, call, _opts}
      assert header(call, "x-amz-target") == "AmazonSQS.ReceiveMessage"
      body = Jason.decode!(call.body)
      assert body["MaxNumberOfMessages"] == 5
      assert body["VisibilityTimeout"] == 60
      # The wait is cut to the step's time left (10 s in the kit's context).
      assert body["WaitTimeSeconds"] <= 8
    end

    test "an answer with an entry that is not a message fails, and nothing is deleted" do
      for stray <- [~s("stray"), ~s({"MessageId":"m-2","Body":"y"})] do
        stub(fn _call ->
          answer(
            200,
            ~s({"Messages":[{"MessageId":"m-1","ReceiptHandle":"h","Body":"x"},#{stray}]})
          )
        end)

        step = PluginTest.step!(Sqs, settings("receive", %{"delete" => "immediate"}))

        assert {:error, "invalid_response", message, %{calls: [_poll]}} =
                 PluginTest.run_step(step, :request, @request, context())

        assert message =~ "not a message with an id and a receipt handle"
        assert_received {:called, _receive, _opts}
        refute_received {:called, _delete, _opts}
      end
    end

    test "an empty poll ends the pipeline with nothing, or goes on with none" do
      for empty <- [~s({"Messages":[]}), "{}"] do
        stub(fn _call -> answer(200, empty) end)

        assert {:return, nil, %{operation: "receive", status: 200, calls: [%{status: 200}]}} =
                 PluginTest.run_step(
                   PluginTest.step!(Sqs, settings("receive")),
                   :request,
                   @request,
                   context()
                 )
      end

      step = PluginTest.step!(Sqs, settings("receive", %{"when_empty" => "continue"}))

      assert {:cont, _request, %{values: %{"count" => 0, "messages" => []}}} =
               PluginTest.run_step(step, :request, @request, context())
    end

    test "immediate deletes delete what arrived in one batch; the step goes on with those deleted" do
      test = self()

      stub = fn delete_answer ->
        PluginTest.stub_outbound(fn call, _context, _opts ->
          send(test, {:called, call})

          case header(call, "x-amz-target") do
            "AmazonSQS.ReceiveMessage" -> answer(200, @messages)
            "AmazonSQS.DeleteMessageBatch" -> answer(200, delete_answer)
          end
        end)
      end

      stub.(~s({"Successful":[{"Id":"0"},{"Id":"1"}]}))
      step = PluginTest.step!(Sqs, settings("receive", %{"delete" => "immediate"}))

      assert {:cont, _request, %{values: %{"count" => 2}, summary: %{deleted: 2}}} =
               PluginTest.run_step(step, :request, @request, context())

      assert_received {:called, _receive}
      assert_received {:called, delete}

      assert %{
               "QueueUrl" => @queue,
               "Entries" => [
                 %{"Id" => "0", "ReceiptHandle" => "h-1"},
                 %{"Id" => "1", "ReceiptHandle" => "h-2"}
               ]
             } == Jason.decode!(delete.body)

      stub.(
        ~s({"Successful":[{"Id":"0"}],"Failed":[{"Id":"1","Code":"ReceiptHandleIsInvalid","Message":"gone","SenderFault":true}]})
      )

      # Message 0 is gone from the queue: failing would lose it, so the
      # step goes on with it; message 1 stays hidden and comes again.
      assert {:cont, _request,
              %{
                values: %{"count" => 1, "messages" => [%{"message_id" => "m-1"}]},
                summary: %{deleted: 1, delete_refused: 1}
              }} = PluginTest.run_step(step, :request, @request, context())

      # A batch SQS deleted none of fails, and nothing is lost.
      stub.(
        ~s({"Failed":[{"Id":"0","Code":"InternalError","Message":"x"},{"Id":"1","Code":"InternalError","Message":"x"}]})
      )

      assert {:error, "sqs_failure", message, %{calls: [_, _]}} =
               PluginTest.run_step(step, :request, @request, context())

      assert message =~ "refused all 2 deletes: InternalError: x"

      # A refusal that names no entry is still counted as one.
      stub.(~s({"Successful":[{"Id":"0"}, {"Id":"1"}],"Failed":[{"Code":"InternalError"}]}))

      assert {:cont, _request, %{summary: %{deleted: 2, delete_refused: 1}}} =
               PluginTest.run_step(step, :request, @request, context())
    end

    test "immediate deletes count a message deleted only where Successful names it" do
      {:ok, delete_answer} = Agent.start_link(fn -> nil end)

      PluginTest.stub_outbound(fn call, _context, _opts ->
        case header(call, "x-amz-target") do
          "AmazonSQS.ReceiveMessage" -> answer(200, @messages)
          "AmazonSQS.DeleteMessageBatch" -> answer(200, Agent.get(delete_answer, & &1))
        end
      end)

      step = PluginTest.step!(Sqs, settings("receive", %{"delete" => "immediate"}))

      # An Id SQS wrote as a number names the same entry as its text.
      Agent.update(
        delete_answer,
        fn _ ->
          ~s({"Successful":[{"Id":0}],"Failed":[{"Id":1,"Code":"InternalError","Message":"x"}]})
        end
      )

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert {:cont, _request,
                  %{
                    values: %{"count" => 1, "messages" => [%{"message_id" => "m-1"}]},
                    summary: %{deleted: 1, delete_refused: 1}
                  }} = PluginTest.run_step(step, :request, @request, context())
        end)

      assert log =~ "SQS refused 1 (InternalError: x); the step goes on with the 1 it deleted"

      # One the answer names neither way is not counted deleted.
      Agent.update(delete_answer, fn _ -> ~s({"Successful":[{"Id":"0"}]}) end)

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert {:cont, _request,
                  %{
                    values: %{"count" => 1, "messages" => [%{"message_id" => "m-1"}]},
                    summary: %{deleted: 1, delete_unconfirmed: 1}
                  }} = PluginTest.run_step(step, :request, @request, context())
        end)

      assert log =~ "SQS named 1 neither way; the step goes on"

      # An answer that names none deleted fails, and nothing is lost.
      for empty <- ["{}", ~s({"Successful":[]}), ""] do
        Agent.update(delete_answer, fn _ -> empty end)

        assert {:error, "invalid_response", message, %{calls: [_, _]}} =
                 PluginTest.run_step(step, :request, @request, context())

        assert message =~ "names none of the 2 deleted"
      end
    end
  end

  describe "the call's shape" do
    test "an attribute whose value resolves to nothing is left out" do
      stub(fn _call -> answer(200, ~s({"MessageId":"m-1"})) end)

      step =
        PluginTest.step!(
          Sqs,
          settings("send", %{
            "source" => %{"in" => "vars", "name" => "x"},
            "attributes" => [
              %{"name" => "tenant", "value" => "${var.tenant}"},
              %{"name" => "kind", "value" => "order"}
            ]
          })
        )

      ctx = context(%{view: %{Location.empty_view() | vars: %{"x" => "hi"}}})
      assert {:cont, _, _} = PluginTest.run_step(step, :request, @request, ctx)
      assert_received {:called, call, _opts}

      assert Jason.decode!(call.body)["MessageAttributes"] == %{
               "kind" => %{"DataType" => "String", "StringValue" => "order"}
             }
    end

    test "a FIFO queue refuses a message's own delay" do
      fifo = "https://sqs.eu-north-1.amazonaws.com/1/orders.fifo"

      assert {:error, ["delay_s: a FIFO queue takes a delay only" <> _]} =
               Sqs.init(settings("send", %{"queue_url" => fifo, "delay_s" => 5}))

      assert {:error, ["delay_seconds is not a setting"]} =
               Sqs.init(settings("send", %{"delay_seconds" => 5}))

      assert {:ok, _opts} = Sqs.init(settings("send", %{"queue_url" => fifo}))

      PluginTest.stub_outbound(fn _call, _context, _opts -> flunk("a call went out") end)

      step =
        PluginTest.step!(
          Sqs,
          settings("send", %{
            "queue_url" => "{{QUEUE}}",
            "delay_s" => 5,
            "source" => %{"in" => "vars", "name" => "x"}
          })
        )

      ctx =
        context(%{
          tenant_vars: %{"QUEUE" => fifo},
          view:
            Map.put(%{Location.empty_view() | vars: %{"x" => "hi"}}, :tenant_vars, %{
              "QUEUE" => fifo
            })
        })

      assert {:error, "invalid_config", "delay_s: orders.fifo is a FIFO queue" <> _} =
               PluginTest.run_step(step, :request, @request, ctx)
    end

    test "an IPv6 queue URL keeps its brackets in the endpoint and the signed host" do
      stub(fn _call -> answer(200, "{}") end)
      local = "http://[::1]:9324/000000000000/orders"

      step = PluginTest.step!(Sqs, settings("receive", %{"queue_url" => local, "region" => "x"}))
      assert {:return, nil, _} = PluginTest.run_step(step, :request, @request, context())
      assert_received {:called, %{url: "http://[::1]:9324/"}, _opts}
    end
  end

  describe "delete and release" do
    defp item_context do
      context(%{
        view:
          Location.empty_view()
          |> Map.put(:input, %{"item" => %{"receipt_handle" => "h 1"}})
      })
    end

    test "a delete names the message by its receipt handle" do
      stub(fn _call -> answer(200, "{}") end)

      step =
        PluginTest.step!(
          Sqs,
          settings("delete", %{"receipt_handle" => "${input.item.receipt_handle}"})
        )

      assert {:cont, _request, %{values: %{"status" => 200}}} =
               PluginTest.run_step(step, :request, @request, item_context())

      assert_received {:called, call, _}
      assert header(call, "x-amz-target") == "AmazonSQS.DeleteMessage"
      assert Jason.decode!(call.body) == %{"QueueUrl" => @queue, "ReceiptHandle" => "h 1"}
    end

    test "a release sets the message's visibility timeout" do
      stub(fn _call -> answer(200, "{}") end)

      step =
        PluginTest.step!(
          Sqs,
          settings("release", %{"receipt_handle" => "h-1", "visibility_timeout_s" => 30})
        )

      assert {:cont, _request, _extras} = PluginTest.run_step(step, :request, @request, context())
      assert_received {:called, call, _}
      assert header(call, "x-amz-target") == "AmazonSQS.ChangeMessageVisibility"

      assert Jason.decode!(call.body) == %{
               "QueueUrl" => @queue,
               "ReceiptHandle" => "h-1",
               "VisibilityTimeout" => 30
             }
    end

    test "a release's delay is a template that resolves to the seconds" do
      stub(fn _call -> answer(200, "{}") end)
      ctx = context(%{view: %{Location.empty_view() | vars: %{"tries" => 3}}})

      step =
        PluginTest.step!(
          Sqs,
          settings("release", %{"receipt_handle" => "h-1", "delay" => "${var.tries}0"})
        )

      assert {:cont, _request, _extras} = PluginTest.run_step(step, :request, @request, ctx)
      assert_received {:called, call, _}
      assert %{"VisibilityTimeout" => 30} = Jason.decode!(call.body)
    end

    test "a delay that resolves to no whole number in range fails invalid_config" do
      PluginTest.stub_outbound(fn _call, _context, _opts -> flunk("sent a bad delay") end)

      for tries <- ["soon", "1.5", 4321, -1] do
        ctx = context(%{view: %{Location.empty_view() | vars: %{"tries" => tries}}})

        step =
          PluginTest.step!(
            Sqs,
            settings("release", %{"receipt_handle" => "h-1", "delay" => "${var.tries}0"})
          )

        assert {:error, "invalid_config", message} =
                 PluginTest.run_step(step, :request, @request, ctx)

        assert message ==
                 "delay (Visible again after) is not a whole number of seconds, 0 to 43200 when resolved"

        refute message =~ to_string(tries)
      end
    end

    test "init takes a delay or visibility_timeout_s, and checks a literal delay" do
      handle = %{"receipt_handle" => "h"}

      assert {:ok, %{delay: "${var.d}", visibility_timeout_s: nil}} =
               Sqs.init(settings("release", Map.put(handle, "delay", " ${var.d} ")))

      assert {:ok, %{delay: nil, visibility_timeout_s: 0}} = Sqs.init(settings("release", handle))
      assert {:ok, %{delay: "45"}} = Sqs.init(settings("release", Map.put(handle, "delay", "45")))

      assert {:error, ["visibility_timeout_s and delay cannot be set together"]} =
               Sqs.init(
                 settings(
                   "release",
                   Map.merge(handle, %{"delay" => "${var.d}", "visibility_timeout_s" => 5})
                 )
               )

      assert {:error, ["delay (Visible again after) is not a whole number" <> _]} =
               Sqs.init(settings("release", Map.put(handle, "delay", "50000")))

      assert {:ok, %{delay: "${var.d}", visibility_timeout_s: nil}} =
               Sqs.init(
                 settings(
                   "release",
                   Map.merge(handle, %{"delay" => "${var.d}", "visibility_timeout_s" => nil})
                 )
               )

      assert {:error, ["a delete step does not take delay"]} =
               Sqs.init(settings("delete", Map.put(handle, "delay", "5")))
    end
  end

  describe "counts" do
    test "takes no settings of the other operations" do
      assert {:ok, %{operation: "counts"}} = Sqs.init(settings("counts"))

      assert {:error, ["a counts step does not take receipt_handle"]} =
               Sqs.init(settings("counts", %{"receipt_handle" => "h"}))
    end

    test "reads the queue's attributes and gives its counts as whole numbers" do
      stub(fn _call ->
        answer(
          200,
          ~s({"Attributes":{"ApproximateNumberOfMessages":"12","ApproximateNumberOfMessagesNotVisible":"3","ApproximateNumberOfMessagesDelayed":"0","VisibilityTimeout":"30"}})
        )
      end)

      step = PluginTest.step!(Sqs, settings("counts"))

      assert {:cont, _request, %{values: values}} =
               PluginTest.run_step(step, :request, @request, context())

      assert %{"waiting" => 12, "in_flight" => 3, "delayed" => 0, "status" => 200} = values

      assert_received {:called, call, _}
      assert header(call, "x-amz-target") == "AmazonSQS.GetQueueAttributes"

      assert Jason.decode!(call.body) == %{
               "QueueUrl" => @queue,
               "AttributeNames" => [
                 "ApproximateNumberOfMessages",
                 "ApproximateNumberOfMessagesDelayed",
                 "ApproximateNumberOfMessagesNotVisible"
               ]
             }
    end

    test "a count the queue leaves out is nothing" do
      stub(fn _call -> answer(200, ~s({"Attributes":{"ApproximateNumberOfMessages":"1"}})) end)
      step = PluginTest.step!(Sqs, settings("counts"))

      assert {:cont, _request, %{values: %{"waiting" => 1, "in_flight" => nil, "delayed" => nil}}} =
               PluginTest.run_step(step, :request, @request, context())
    end

    test "an answer without Attributes fails invalid_response" do
      stub(fn _call -> answer(200, "{}") end)
      step = PluginTest.step!(Sqs, settings("counts"))

      assert {:error, "invalid_response", "SQS's answer to a counts call carries no Attributes",
              _details} = PluginTest.run_step(step, :request, @request, context())
    end

    test "takes To rows of its own outputs only" do
      to = %{"in" => "vars", "name" => "backlog"}

      assert {:ok, %{targets: [%{output: "waiting"}]}} =
               Sqs.init(
                 settings("counts", %{"targets" => [%{"output" => "waiting", "to" => to}]})
               )

      assert {:error, [message]} =
               Sqs.init(
                 settings("counts", %{"targets" => [%{"output" => "messages", "to" => to}]})
               )

      assert message =~ ~s(no output "messages")
      assert message =~ "waiting, in_flight, delayed, status"

      # The SDK's single "target" form is not one this step stores.
      assert {:error, messages} = Sqs.init(settings("counts", %{"target" => to}))
      assert "a counts step does not take target" in messages
    end

    test "other operations refuse its outputs, and it theirs" do
      to = %{"in" => "vars", "name" => "x"}

      for {operation, output, more} <- [
            {"send", "waiting", %{}},
            {"receive", "waiting", %{}},
            {"delete", "message_id", %{"receipt_handle" => "h"}}
          ] do
        targets = %{"targets" => [%{"output" => output, "to" => to}]}
        assert {:ok, _opts} = Sqs.init(settings(operation, more))
        assert {:error, [message]} = Sqs.init(settings(operation, Map.merge(more, targets)))
        assert message =~ ~s(no output "#{output}")
      end

      assert Enum.map(Sqs.operation_outputs("release"), & &1.name) == ["status"]

      assert Enum.map(Sqs.operation_outputs("bogus"), & &1.name) ==
               Enum.map(Sqs.outputs(), & &1.name)
    end

    test "describes the step and names what it raises" do
      assert Sqs.describe(settings("counts")) == "Reads the counts of orders"
      assert "invalid_response" in Sqs.raises(settings("counts"))
      refute "sqs_failure" in Sqs.raises(settings("counts"))
    end
  end

  test "a preview says what it would call, reveals nothing and sends nothing" do
    PluginTest.stub_outbound(fn _call, _context, _opts -> flunk("a preview sent the call") end)
    step = PluginTest.step!(Sqs, settings("receive"))

    # No test secrets: a preview that read the secret would fail.
    assert {:cont, _request,
            %{
              summary: %{
                would_call: "ReceiveMessage " <> @queue,
                fingerprint: "hmac-sha256:" <> _
              }
            }} =
             PluginTest.run_step(step, :request, @request, PluginTest.context(%{dry_run?: true}))
  end
end
