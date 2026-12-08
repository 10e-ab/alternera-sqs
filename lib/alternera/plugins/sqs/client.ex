defmodule Alternera.Plugins.Sqs.Client do
  @moduledoc """
  The calls an SQS step makes, for `Alternera.Plugins.Sqs`. SQS's
  JSON protocol: every call is a `POST /` to the queue URL's origin with
  `Content-Type: application/x-amz-json-1.0`, the action in
  `X-Amz-Target: AmazonSQS.<Action>` and the queue URL in the JSON body:

    * send: `SendMessage` with `MessageBody`, `MessageAttributes`,
      `MessageGroupId`, `MessageDeduplicationId` and `DelaySeconds`
      (`delay_s`),
      answered with its `MessageId`;
    * receive: `ReceiveMessage` with `MaxNumberOfMessages`,
      `WaitTimeSeconds` and `VisibilityTimeout`, answered with
      `{"Messages": [...]}`, empty or left out when none came; with
      immediate deletes, `DeleteMessageBatch` with an entry per message;
    * delete: `DeleteMessage` with the `ReceiptHandle`;
    * release: `ChangeMessageVisibility` with the `ReceiptHandle` and its
      `VisibilityTimeout`;
    * counts: `GetQueueAttributes` with the three
      `ApproximateNumberOf…` names, answered with an `Attributes` object
      of strings.

  Each call is signed with AWS Signature Version 4 (`Sqs.SigV4`) over its
  `content-type`, `host`, `x-amz-date` and `x-amz-target` headers and its
  body, with the access key id and the secret the step reveals
  (`Plugin.Secret.reveal/3`); with temporary credentials, the session token
  the step reveals too goes in `x-amz-security-token`, signed with the
  rest. It goes out through
  `Plugin.Provisional.Outbound` as the step's proxy user, its recording
  redacted. A forward pipeline of that proxy user that changes one of
  those headers or the body breaks the signature, and SQS answers `403`.
  The calls end `call_reserve_ms/1` before the step's own time, so a slow
  queue fails the step `timeout` with its call recorded rather than the
  runner stopping it.
  """

  require Logger

  alias Alternera.Plugin.Body
  alias Alternera.Plugin.Inputs
  alias Alternera.Plugin.Location
  alias Alternera.Plugin.Provisional.Outbound
  alias Alternera.Plugin.Provisional.SavedOutput
  alias Alternera.Plugin.Secret
  alias Alternera.Plugins.Sqs
  alias Alternera.Plugins.Sqs.SigV4

  # A counts step's outputs, by the queue attribute each is read from.
  @counts %{
    "waiting" => "ApproximateNumberOfMessages",
    "in_flight" => "ApproximateNumberOfMessagesNotVisible",
    "delayed" => "ApproximateNumberOfMessagesDelayed"
  }
  @count_names Enum.sort(Map.values(@counts))
  @call_reserve_ms 500
  # A receive's poll ends this long before the step's calls must: SQS
  # answers an empty poll when `WaitTimeSeconds` is up, and the answer has
  # to come back in time.
  @poll_margin_ms 1_500
  @shown_error_chars 300
  @content_type "application/x-amz-json-1.0"
  @service "sqs"

  # The hosts an AWS queue URL has, each naming its region: the service
  # endpoint, the legacy `<region>.queue.amazonaws.com` and a VPC endpoint.
  @aws_hosts [
    ~r/\Asqs\.([a-z0-9-]+)\.amazonaws\.com(?:\.cn)?\z/,
    ~r/\A([a-z0-9-]+)\.queue\.amazonaws\.com(?:\.cn)?\z/,
    ~r/\.sqs\.([a-z0-9-]+)\.vpce\.amazonaws\.com(?:\.cn)?\z/
  ]

  @doc """
  `url` as a queue URL: `http` or `https`, a host, a path naming the queue,
  no query or fragment; `{:error, message}` otherwise.
  """
  @spec check_queue_url(String.t()) :: {:ok, String.t()} | {:error, String.t()}
  def check_queue_url(url) when is_binary(url) do
    case URI.parse(String.trim(url)) do
      %URI{scheme: scheme, host: host, path: path, query: nil, fragment: nil}
      when scheme in ["http", "https"] and is_binary(host) and host != "" and
             is_binary(path) and path not in ["", "/"] ->
        {:ok, String.trim(url)}

      _other ->
        {:error,
         "queue_url #{inspect(url)} is not a queue URL, such as https://sqs.eu-north-1.amazonaws.com/123456789012/orders"}
    end
  end

  @doc "The queue's name: the last segment of its URL, or the URL as it is."
  @spec queue_name(String.t()) :: String.t()
  def queue_name(url) do
    case url |> String.trim_trailing("/") |> String.split("/") |> List.last() do
      name when is_binary(name) and name != "" -> name
      _other -> url
    end
  end

  @doc """
  Whether `queue_url` names a FIFO queue: its name ends in `.fifo`, as SQS
  requires of one.
  """
  @spec fifo?(String.t()) :: boolean()
  def fifo?(queue_url), do: queue_url |> String.trim_trailing("/") |> String.ends_with?(".fifo")

  @doc "The region an AWS queue URL's host names, or nil."
  @spec region_of(String.t()) :: String.t() | nil
  def region_of(url) do
    host = url |> URI.parse() |> Map.get(:host) |> Kernel.||("") |> String.downcase()

    Enum.find_value(@aws_hosts, fn pattern ->
      case Regex.run(pattern, host) do
        [_whole, region] -> region
        nil -> nil
      end
    end)
  end

  @doc "How long before the step's time is up its calls must be done."
  @spec call_reserve_ms(non_neg_integer()) :: non_neg_integer()
  def call_reserve_ms(time_left_ms), do: min(@call_reserve_ms, div(time_left_ms, 10))

  ## The preview

  @doc """
  What a preview says the step would do: the call, as whom and its
  fingerprint, with nothing sent and no secret revealed. A setting that
  does not resolve is named in place of the call.
  """
  @spec would_call(Inputs.t(), map(), map()) :: map()
  def would_call(inputs, opts, context) do
    case build(inputs, opts, time_left(context)) do
      {:ok, call} ->
        %{
          would_call: "#{call.action} #{call.queue_url}",
          operation: opts.operation,
          as_proxy_user_id: opts.proxy_user_id,
          fingerprint: fingerprint(call, opts),
          call: %{method: "POST", url: call.url, action: call.action}
        }

      {:error, _type, message} ->
        %{would_call: "(#{message})", operation: opts.operation, fingerprint: nil, call: nil}
    end
  end

  ## The real run

  @doc "Runs the step's operation: `call/3`'s result."
  @spec run(Inputs.t(), map(), map()) :: tuple()
  def run(inputs, opts, context) do
    left = time_left(context)
    deadline = System.monotonic_time(:millisecond) + left - call_reserve_ms(left)

    with {:ok, call} <- build(inputs, opts, remaining(deadline)),
         {:ok, signer} <- signer(inputs, opts, context, call) do
      call
      |> send_call(signer, opts, context, deadline)
      |> settle(call, signer, opts, context, deadline)
    end
  end

  defp settle({:ok, response, calls}, call, signer, opts, context, deadline) do
    summary = summary(call, opts, calls, response.status)

    case outcome(opts.operation, response) do
      {:ok, outputs} ->
        record = record(call, response, context)
        finish(opts, outputs, summary, record, {call, signer, context, deadline, calls})

      {:error, type, message} ->
        {:error, type, message, failure(summary, response.status)}
    end
  end

  defp settle({:error, type, message, calls, status}, call, _signer, opts, _context, _deadline) do
    summary = summary(call, opts, calls, status)
    {:error, type, message, failure(summary, status)}
  end

  # A receive that brought nothing ends the pipeline with nothing, or goes
  # on with no messages; one that brought some deletes them first when its
  # deletes are immediate.
  defp finish(%{operation: "receive"} = opts, %{"count" => 0}, summary, record, _sending) do
    case opts.when_empty do
      :return ->
        {:return, nil, summary}

      :continue ->
        outputs = %{"messages" => [], "message" => nil, "count" => 0, "status" => summary.status}
        {:ok, [], summary, %{outputs: outputs, record: record}}
    end
  end

  defp finish(
         %{operation: "receive", delete: :immediate} = opts,
         outputs,
         summary,
         record,
         sending
       ) do
    {call, signer, context, deadline, calls} = sending
    delete = delete_batch_call(call, outputs["messages"])

    case send_call(delete, signer, opts, context, deadline) do
      {:ok, response, more} ->
        summary =
          Map.merge(summary, %{
            calls: calls ++ more,
            outbound_us: outbound_us(calls ++ more)
          })

        settle_deletes(batch_outcome(response, outputs["messages"]), outputs, summary, record)

      {:error, type, message, more, status} ->
        summary = %{summary | calls: calls ++ more}
        {:error, type, message, failure(summary, status)}
    end
  end

  defp finish(_opts, outputs, summary, record, _sending),
    do: {:ok, [], summary, %{outputs: outputs, record: record}}

  # A message SQS deleted is gone from the queue, so the step goes on with
  # every one it deleted, even when it refused some: failing would lose
  # those. Deleted means named in `Successful`, as the source settles: one
  # refused, or named neither way, stays hidden until its visibility
  # timeout runs out, then comes again. Only a batch it deleted none of
  # fails the step.
  defp settle_deletes({:ok, deleted, [], 0}, outputs, summary, record),
    do:
      {:ok, [], Map.put(summary, :deleted, length(deleted)), %{outputs: outputs, record: record}}

  defp settle_deletes({:ok, [], [first | _] = refused, _unnamed}, _outputs, summary, _record) do
    {:error, "sqs_failure",
     "SQS refused all #{length(refused)} deletes: #{first["Code"]}: #{first["Message"]}",
     failure(summary, summary.status)}
  end

  defp settle_deletes({:ok, [], [], unnamed}, _outputs, summary, _record) do
    {:error, "invalid_response",
     "SQS's answer to the delete names none of the #{unnamed} deleted: they come again",
     failure(summary, summary.status)}
  end

  defp settle_deletes({:ok, deleted, refused, unnamed}, outputs, summary, record) do
    Logger.warning(
      "Amazon SQS step: of #{length(outputs["messages"])} deletes of #{summary.queue_url} " <>
        "SQS #{Enum.join(unsettled(refused, unnamed), " and ")}; " <>
        "the step goes on with the #{length(deleted)} it deleted, the rest come again"
    )

    summary =
      summary
      |> Map.put(:deleted, length(deleted))
      |> put_count(:delete_refused, length(refused))
      |> put_count(:delete_unconfirmed, unnamed)

    {:ok, [], summary, %{outputs: received_messages(deleted, outputs["status"]), record: record}}
  end

  defp settle_deletes({:error, type, message}, _outputs, summary, _record),
    do: {:error, type, message, failure(summary, summary.status)}

  # What became of the deletes SQS did not confirm, naming only those it had.
  defp unsettled([], unnamed), do: ["named #{unnamed} neither way"]

  defp unsettled([first | _] = refused, 0),
    do: ["refused #{length(refused)} (#{first["Code"]}: #{first["Message"]})"]

  defp unsettled(refused, unnamed),
    do: unsettled(refused, 0) ++ unsettled([], unnamed)

  defp put_count(map, _key, 0), do: map
  defp put_count(map, key, count), do: Map.put(map, key, count)

  defp failure(summary, status) do
    extra = %{calls: summary.calls, outbound_us: summary.outbound_us}
    if is_integer(status), do: Map.put(extra, :status, status), else: extra
  end

  defp summary(call, opts, calls, status) do
    %{
      operation: opts.operation,
      action: call.action,
      queue_url: call.queue_url,
      status: status,
      calls: calls,
      outbound_us: outbound_us(calls),
      fingerprint: fingerprint(call, opts)
    }
  end

  defp outbound_us(calls), do: calls |> Enum.map(&Map.get(&1, :time_us, 0)) |> Enum.sum()

  ## Building a call

  # The call the step makes, resolved against the exchange: its endpoint,
  # action and JSON body, and what the records show of it. Nothing here
  # reads the secret.
  defp build(inputs, opts, left_ms) do
    with {:ok, queue_url} <- queue_url(inputs),
         {:ok, region} <- region(inputs, opts, queue_url),
         {:ok, action, fields} <-
           operation_fields(opts.operation, inputs, opts, queue_url, left_ms) do
      body = Map.put(fields, "QueueUrl", queue_url)
      endpoint = endpoint(queue_url)

      {:ok,
       %{
         url: endpoint.url,
         host: endpoint.host,
         action: action,
         queue_url: queue_url,
         region: region,
         body: Jason.encode!(body),
         fingerprint_body: Jason.encode!(Map.delete(body, "WaitTimeSeconds"))
       }}
    end
  end

  defp queue_url(inputs) do
    case String.trim(Inputs.resolve(inputs, ["queue_url"])) do
      "" ->
        {:error, "invalid_config", "queue_url resolved to nothing"}

      url ->
        case check_queue_url(url) do
          {:ok, url} -> {:ok, url}
          {:error, message} -> {:error, "invalid_config", message}
        end
    end
  end

  # The step's region, else a Configuration step's, else the one an AWS
  # queue URL names.
  defp region(inputs, opts, queue_url) do
    given = if opts.region, do: Inputs.resolve(inputs, ["region"])

    case settle_region(given, queue_url) do
      {:ok, region} ->
        {:ok, region}

      {:error, type, message} ->
        {:error, type, message <> ": the step or a Configuration step sets it"}
    end
  end

  @doc """
  The region a call to `queue_url` is signed for: `given` when it is set,
  else the one an AWS queue URL's host names; `invalid_config` when
  neither names one.
  """
  @spec settle_region(String.t() | nil, String.t()) ::
          {:ok, String.t()} | {:error, String.t(), String.t()}
  def settle_region(given, queue_url) do
    given = if is_binary(given), do: String.trim(given), else: ""

    case {given, region_of(queue_url)} do
      {"", nil} ->
        {:error, "invalid_config", "region is not set and #{host_of(queue_url)} names none"}

      {"", region} ->
        {:ok, region}

      {region, _named} ->
        {:ok, region}
    end
  end

  defp operation_fields("send", inputs, opts, queue_url, _left) do
    with :ok <- fifo_delay(queue_url, opts),
         {:ok, body} <- message_body(inputs, opts.source) do
      fields =
        %{"MessageBody" => body}
        |> put_present("MessageAttributes", attributes(inputs, opts.attributes))
        |> put_present(
          "MessageGroupId",
          resolved(inputs, ["message_group_id"], opts.message_group_id)
        )
        |> put_present(
          "MessageDeduplicationId",
          resolved(inputs, ["deduplication_id"], opts.deduplication_id)
        )
        |> put_present("DelaySeconds", opts.delay_s)

      {:ok, "SendMessage", fields}
    end
  end

  defp operation_fields("receive", _inputs, opts, _queue_url, left) do
    wait = min(opts.wait_time_s, div(max(left - @poll_margin_ms, 0), 1000))

    fields =
      %{
        "MaxNumberOfMessages" => opts.max_messages,
        "WaitTimeSeconds" => wait,
        "MessageAttributeNames" => ["All"],
        "MessageSystemAttributeNames" => ["All"]
      }
      |> put_present("VisibilityTimeout", opts.visibility_timeout_s)

    {:ok, "ReceiveMessage", fields}
  end

  defp operation_fields("delete", inputs, _opts, _queue_url, _left) do
    with {:ok, handle} <- receipt_handle(inputs) do
      {:ok, "DeleteMessage", %{"ReceiptHandle" => handle}}
    end
  end

  defp operation_fields("release", inputs, opts, _queue_url, _left) do
    with {:ok, handle} <- receipt_handle(inputs),
         {:ok, visibility} <- release_visibility(inputs, opts) do
      {:ok, "ChangeMessageVisibility",
       %{"ReceiptHandle" => handle, "VisibilityTimeout" => visibility}}
    end
  end

  defp operation_fields("counts", _inputs, _opts, _queue_url, _left),
    do: {:ok, "GetQueueAttributes", %{"AttributeNames" => @count_names}}

  # A FIFO queue refuses a message's own delay (`fifo?/1`); a literal
  # queue URL was checked by `init/1`, one with a reference is here.
  defp fifo_delay(queue_url, %{delay_s: delay}) when is_integer(delay) do
    if fifo?(queue_url),
      do:
        {:error, "invalid_config",
         "delay_s: #{queue_name(queue_url)} is a FIFO queue, which takes a delay only as its own setting"},
      else: :ok
  end

  defp fifo_delay(_queue_url, _opts), do: :ok

  defp release_visibility(_inputs, %{delay: nil} = opts), do: {:ok, opts.visibility_timeout_s}

  defp release_visibility(inputs, _opts) do
    # The resolved value can hold message data, so the error names none.
    case release_delay(Inputs.resolve(inputs, ["delay"])) do
      {:ok, seconds} -> {:ok, seconds}
      {:error, message} -> {:error, "invalid_config", message <> " when resolved"}
    end
  end

  @doc """
  A release's `delay` as whole seconds within `visibility_timeout_s`'s
  range: `{:ok, seconds}` or `{:error, message}`, a message that names
  the editor's box and not the value. `Sqs.init/1` checks a literal one
  with it, the run one a template resolved to.
  """
  @spec release_delay(String.t()) :: {:ok, non_neg_integer()} | {:error, String.t()}
  def release_delay(text) when is_binary(text) do
    {min, max} = Sqs.range("visibility_timeout_s")

    case Integer.parse(String.trim(text)) do
      {seconds, ""} when seconds >= min and seconds <= max ->
        {:ok, seconds}

      _other ->
        {:error, "delay (Visible again after) is not a whole number of seconds, #{min} to #{max}"}
    end
  end

  defp receipt_handle(inputs) do
    case String.trim(Inputs.resolve(inputs, ["receipt_handle"])) do
      "" -> {:error, "invalid_config", "receipt_handle resolved to nothing"}
      handle -> {:ok, handle}
    end
  end

  # The batch delete of what an immediate receive got, its entries' ids
  # their place in the batch.
  defp delete_batch_call(call, messages) do
    entries =
      messages
      |> Enum.with_index()
      |> Enum.map(fn {message, index} ->
        %{"Id" => Integer.to_string(index), "ReceiptHandle" => message["receipt_handle"]}
      end)

    body = Jason.encode!(%{"QueueUrl" => call.queue_url, "Entries" => entries})
    %{call | action: "DeleteMessageBatch", body: body, fingerprint_body: body}
  end

  # The origin of the queue URL, where the JSON protocol is spoken, and the
  # `host` header the signature covers: the port only when it is not the
  # scheme's own.
  defp endpoint(queue_url) do
    uri = URI.parse(queue_url)
    host = String.downcase(uri.host)
    # An IPv6 literal loses its brackets in `URI.parse/1`'s host.
    host = if String.contains?(host, ":"), do: "[#{host}]", else: host
    default? = uri.port == URI.default_port(uri.scheme)
    authority = if default?, do: host, else: "#{host}:#{uri.port}"
    %{url: "#{uri.scheme}://#{authority}/", host: authority}
  end

  defp host_of(url), do: URI.parse(url).host || url

  defp resolved(_inputs, _at, nil), do: nil

  defp resolved(inputs, at, _raw) do
    case String.trim(Inputs.resolve(inputs, at)) do
      "" -> nil
      value -> value
    end
  end

  # String message attributes, each value resolved at its own place. SQS
  # refuses an empty value, so an attribute whose value resolves to
  # nothing is left out; none at all when none is left.
  defp attributes(inputs, pairs) do
    attributes =
      for {name, _value, index} <- pairs,
          value = Inputs.resolve(inputs, ["attributes", index, "value"]),
          value != "",
          into: %{},
          do: {name, %{"DataType" => "String", "StringValue" => value}}

    if attributes == %{}, do: nil, else: attributes
  end

  # The message body: the source's value as text, a value that is not
  # text as JSON.
  defp message_body(inputs, source) do
    case Inputs.read(inputs, source) do
      {:ok, value} when is_binary(value) ->
        if String.valid?(value),
          do: {:ok, value},
          else:
            {:error, "invalid_source",
             "the #{Location.describe(source)} is not text: SQS carries text bodies"}

      {:ok, value} ->
        case Jason.encode(value) do
          {:ok, json} ->
            {:ok, json}

          {:error, _reason} ->
            {:error, "invalid_source",
             "the #{Location.describe(source)} cannot be written as JSON"}
        end

      :missing ->
        {:error, "invalid_source", "the #{Location.describe(source)} has no value to send"}

      {:error, reason} ->
        {:error, "invalid_source",
         "the #{Location.describe(source)} could not be read: #{reason}"}
    end
  end

  defp put_present(map, _key, nil), do: map
  defp put_present(map, key, value), do: Map.put(map, key, value)

  @doc """
  The fingerprint of a resolved call: the operation, action, endpoint,
  body (a receive's wait time, which is cut to the time left, left out)
  and proxy user, so a dry run and the real run of the same call agree.
  The date and the signature are not part of it.
  """
  @spec fingerprint(map(), map()) :: String.t()
  def fingerprint(call, opts) do
    SavedOutput.fingerprint([
      opts.operation,
      call.action,
      Outbound.unstamp(call.url),
      Outbound.unstamp(call.fingerprint_body),
      opts.proxy_user_id
    ])
  end

  ## Signing

  # The access key id, resolved, and the secret and any session token,
  # revealed; the region and the service the call is signed for.
  defp signer(inputs, opts, context, call) do
    with {:ok, access_key_id} <- access_key_id(inputs, opts),
         {:ok, secret} <- secret(context, opts),
         {:ok, token} <- reveal_token(context, opts.session_token) do
      {:ok,
       %{
         access_key_id: access_key_id,
         secret: secret,
         session_token: token,
         region: call.region,
         service: @service
       }}
    end
  end

  defp access_key_id(_inputs, %{access_key_id: nil}),
    do:
      {:error, "invalid_config",
       "access_key_id is not set: the step or a Configuration step sets it"}

  defp access_key_id(inputs, _opts) do
    case String.trim(Inputs.resolve(inputs, ["access_key_id"])) do
      "" -> {:error, "invalid_config", "access_key_id resolved to nothing"}
      id -> {:ok, id}
    end
  end

  defp secret(_context, %{secret_access_key: nil}),
    do:
      {:error, "invalid_config",
       "secret_access_key is not set: the step or a Configuration step sets it"}

  defp secret(context, opts), do: reveal_secret(context, opts.secret_access_key)

  @doc """
  The secret access key `reference` names, revealed for `context` (whose
  `reveal_keys` hold `secret_access_key`), or `auth_failed`.
  """
  @spec reveal_secret(map(), String.t()) ::
          {:ok, Secret.t()} | {:error, String.t(), String.t()}
  def reveal_secret(context, reference),
    do: reveal(context, "secret_access_key", "secret access key", reference)

  @doc """
  The session token `reference` names, revealed for `context` (whose
  `reveal_keys` hold `session_token`), or `auth_failed`; nil for none.
  """
  @spec reveal_token(map(), String.t() | nil) ::
          {:ok, Secret.t() | nil} | {:error, String.t(), String.t()}
  def reveal_token(_context, nil), do: {:ok, nil}

  def reveal_token(context, reference),
    do: reveal(context, "session_token", "session token", reference)

  defp reveal(context, key, label, reference) do
    case Secret.reveal(context, key, reference) do
      {:ok, secret} -> {:ok, secret}
      {:error, message} -> {:error, "auth_failed", "the #{label} could not be read: #{message}"}
    end
  end

  # The headers a call is sent with, signed now: the session token's
  # among them when the credentials are temporary.
  defp signed_headers(call, signer) do
    amz_date = SigV4.amz_date(DateTime.utc_now())

    sig_v4 = %{
      access_key_id: signer.access_key_id,
      secret_access_key: Secret.value(signer.secret),
      session_token: if(signer.session_token, do: Secret.value(signer.session_token)),
      region: signer.region,
      service: signer.service,
      amz_date: amz_date
    }

    headers =
      [
        {"content-type", @content_type},
        {"x-amz-date", amz_date},
        {"x-amz-target", "AmazonSQS.#{call.action}"}
      ] ++ SigV4.token_headers(sig_v4)

    authorization =
      SigV4.authorization(
        %{
          method: "POST",
          path: "/",
          query: [],
          headers: [{"host", call.host} | headers],
          body: call.body
        },
        sig_v4
      )

    [{"authorization", authorization} | headers]
  end

  ## Sending

  # `{:ok, response, calls}` with the body read, or `{:error, type,
  # message, calls, status}`; `calls` in order.
  defp send_call(call, signer, opts, context, deadline) do
    case remaining(deadline) do
      0 ->
        {:error, "timeout", "the step's time ran out before the call",
         [%{method: "POST", url: call.url, action: call.action, time_us: 0}], nil}

      left ->
        request = %{
          method: "POST",
          url: call.url,
          headers: signed_headers(call, signer),
          body: call.body
        }

        started = System.monotonic_time(:microsecond)

        result =
          Outbound.call(context, request,
            as: {:proxy_user, opts.proxy_user_id},
            timeout_ms: left,
            redact_credentials?: true,
            references: references(opts)
          )

        spent = System.monotonic_time(:microsecond) - started
        entry = %{method: "POST", url: call.url, action: call.action, time_us: spent}

        case result |> received(entry) |> too_large(call.action) do
          {:ok, response, entry} -> {:ok, response, [entry]}
          {:error, type, message, entry, status} -> {:error, type, message, [entry], status}
        end
    end
  end

  defp received({:ok, %{status: status, body: body, exchange_id: id} = response}, entry) do
    text = read_body(body)
    {:ok, %{response | body: text}, Map.merge(entry, %{status: status, exchange_id: id})}
  end

  defp received({:error, type, message, details}, entry) do
    entry = Map.put(entry, :exchange_id, Map.get(details, :exchange_id))
    {:error, type, message, entry, Map.get(details, :status)}
  end

  defp received({:error, type, message}, entry), do: {:error, type, message, entry, nil}

  # A receive's answer past the 16 MiB an outbound call reads held more
  # than its batch can: the step's author reads fewer a poll.
  defp too_large({:error, "response_too_large" = type, message, entry, status}, "ReceiveMessage"),
    do:
      {:error, type,
       "#{message}: the messages of one poll are larger than the step reads; lower max_messages",
       entry, status}

  defp too_large(result, _action), do: result

  # What the call is built from, for `SecretParts.of_call/4`: the queue
  # URL's template, which also goes into the body, and as the body's
  # source the send's source, or, when a template goes into the body, a
  # location kind of no exchange part (`%{in: :templates}`), which
  # `of_call/4` counts as able to hold a stamped reference. The secret
  # access key is in none of them: it signs the call and is never sent.
  # Nor is the session token: it is revealed, not a stamped reference, and
  # goes in its header as its value.
  defp references(opts) do
    body_templates =
      [
        opts.queue_url,
        Map.get(opts, :message_group_id),
        Map.get(opts, :deduplication_id),
        Map.get(opts, :receipt_handle)
      ] ++ Enum.map(Map.get(opts, :attributes) || [], fn {_name, value, _index} -> value end)

    source =
      if Enum.any?(body_templates, &(is_binary(&1) and String.contains?(&1, "${"))),
        do: %{in: :templates},
        else: Map.get(opts, :source)

    %{url: opts.queue_url, header_values: [], source: source}
  end

  ## Calls of a message source

  @doc """
  The request for `action` with the JSON `fields` on `target`'s queue
  (`%{queue_url:, region:, access_key_id:, secret:, session_token:}`, the
  secret and the token, nil for none, revealed),
  signed now, as `Plugin.Provisional.Outbound.call/3` takes it. The queue
  URL goes into the body as every call's does. `Sqs.Source` calls it; a
  step builds its calls from its inputs (`run/3`).
  """
  @spec signed_request(String.t(), map(), map()) :: map()
  def signed_request(action, fields, %{queue_url: queue_url} = target) do
    endpoint = endpoint(queue_url)
    body = Jason.encode!(Map.put(fields, "QueueUrl", queue_url))

    signer = %{
      access_key_id: target.access_key_id,
      secret: target.secret,
      session_token: target.session_token,
      region: target.region,
      service: @service
    }

    %{
      method: "POST",
      url: endpoint.url,
      headers: signed_headers(%{host: endpoint.host, action: action, body: body}, signer),
      body: body
    }
  end

  @doc """
  An outbound call's result for `action`, read: `{:ok, answer}`, the
  answer's decoded JSON (nil when empty), or the call's failure, a status
  outside 2xx (`http_status`, with SQS's error) or an answer that is not
  JSON (`invalid_response`).
  """
  @spec answer(tuple(), String.t()) :: {:ok, term()} | {:error, String.t(), String.t()}
  def answer({:ok, %{status: status, body: body}}, action) do
    text = read_body(body)

    if status in 200..299 do
      case decode(text) do
        {:ok, answer} -> {:ok, answer}
        {:error, message} -> {:error, "invalid_response", "SQS's answer to #{action} #{message}"}
      end
    else
      {:error, "http_status", "SQS answered #{action} #{status}#{error_text(text)}"}
    end
  end

  def answer({:error, type, message, _details}, _action), do: {:error, type, message}
  def answer({:error, type, message}, _action), do: {:error, type, message}

  @doc """
  The messages of a `ReceiveMessage` answer (its decoded JSON, nil when
  empty), as SQS sent them: none when it carries none, `{:error, message}`
  (a fragment after "SQS's answer to a receive") when it is not a list of
  messages each with an id and a receipt handle.
  """
  @spec raw_messages(term()) :: {:ok, [map()]} | {:error, String.t()}
  def raw_messages(nil), do: {:ok, []}

  def raw_messages(%{"Messages" => list}) when is_list(list) do
    if Enum.all?(list, &settleable?/1),
      do: {:ok, list},
      else: {:error, "holds an entry that is not a message with an id and a receipt handle"}
  end

  def raw_messages(%{} = answer) when not is_map_key(answer, "Messages"), do: {:ok, []}
  def raw_messages(_other), do: {:error, "is not a list of messages"}

  @doc """
  The entries a batch call's answer (its decoded JSON) says SQS refused, by
  their `Id`, each as `"<code>: <message>"`; none when it names none.
  """
  @spec batch_failures(term()) :: %{String.t() => String.t()}
  def batch_failures(%{} = answer) do
    for %{"Id" => id} = entry <- failed_entries(answer), into: %{} do
      {to_string(id), "#{entry["Code"]}: #{entry["Message"]}"}
    end
  end

  def batch_failures(_answer), do: %{}

  @doc """
  The `Id`s of the entries a batch call's answer (its decoded JSON) says
  SQS settled; none when it names none.
  """
  @spec batch_successes(term()) :: MapSet.t(String.t())
  def batch_successes(%{} = answer) do
    for %{"Id" => id} <- List.wrap(Map.get(answer, "Successful")), into: MapSet.new() do
      to_string(id)
    end
  end

  def batch_successes(_answer), do: MapSet.new()

  # The `Failed` entries of a batch answer: each one SQS refused, with an
  # `Id` or, from a broken answer, without one.
  defp failed_entries(answer),
    do: answer |> Map.get("Failed") |> List.wrap() |> Enum.filter(&is_map/1)

  defp read_body(body) do
    body |> Body.wrap() |> Body.read()
  after
    Body.release(body)
  end

  ## What came back

  defp outcome(_operation, %{status: status, body: body}) when status not in 200..299,
    do: {:error, "http_status", "SQS answered #{status}#{error_text(body)}"}

  defp outcome("send", %{status: status, body: body}) do
    case decode(body) do
      {:ok, %{"MessageId" => id}} when is_binary(id) ->
        {:ok, %{"message_id" => id, "status" => status}}

      {:ok, _other} ->
        {:error, "invalid_response", "SQS's answer to a send carries no MessageId"}

      {:error, message} ->
        {:error, "invalid_response", "SQS's answer to a send #{message}"}
    end
  end

  defp outcome("receive", %{status: status, body: body}) do
    with {:ok, answer} <- decode(body),
         {:ok, list} <- raw_messages(answer) do
      {:ok, received_messages(Enum.map(list, &message/1), status)}
    else
      {:error, message} -> {:error, "invalid_response", "SQS's answer to a receive #{message}"}
    end
  end

  defp outcome("counts", %{status: status, body: body}) do
    case decode(body) do
      {:ok, %{"Attributes" => %{} = attributes}} ->
        counts = Map.new(@counts, fn {output, name} -> {output, count(attributes, name)} end)
        {:ok, Map.put(counts, "status", status)}

      {:ok, _other} ->
        {:error, "invalid_response", "SQS's answer to a counts call carries no Attributes"}

      {:error, message} ->
        {:error, "invalid_response", "SQS's answer to a counts call #{message}"}
    end
  end

  defp outcome(_delete_or_release, %{status: status}), do: {:ok, %{"status" => status}}

  # A count SQS gives as a string of digits, as a whole number; nil when the
  # queue gave none (ElasticMQ leaves some out) or it is not a number.
  defp count(attributes, name) do
    case Map.get(attributes, name) do
      value when is_integer(value) ->
        value

      value when is_binary(value) ->
        case Integer.parse(value) do
          {number, ""} -> number
          _other -> nil
        end

      _other ->
        nil
    end
  end

  # `{:ok, deleted, refused, unnamed}`: the messages SQS deleted, named in
  # `Successful` and not in `Failed`; the `Failed` entries it answered; and
  # how many messages it named neither way. An entry's `Id` is its
  # message's place in the batch, compared as text.
  defp batch_outcome(%{status: status, body: body}, _messages) when status not in 200..299,
    do: {:error, "http_status", "SQS answered the delete #{status}#{error_text(body)}"}

  defp batch_outcome(%{body: body}, messages) do
    case decode(body) do
      {:ok, answer} when is_map(answer) or is_nil(answer) ->
        answer = answer || %{}
        settled = batch_successes(answer)
        failed = batch_failures(answer)

        {deleted, unnamed} =
          messages
          |> Enum.with_index()
          |> Enum.reduce({[], 0}, fn {message, index}, {deleted, unnamed} ->
            id = Integer.to_string(index)

            cond do
              Map.has_key?(failed, id) -> {deleted, unnamed}
              MapSet.member?(settled, id) -> {[message | deleted], unnamed}
              true -> {deleted, unnamed + 1}
            end
          end)

        {:ok, Enum.reverse(deleted), failed_entries(answer), unnamed}

      {:ok, _other} ->
        {:error, "invalid_response", "SQS's answer to the delete is not an object"}

      {:error, message} ->
        {:error, "invalid_response", "SQS's answer to the delete #{message}"}
    end
  end

  defp received_messages(messages, status),
    do: %{
      "messages" => messages,
      "message" => List.first(messages),
      "count" => length(messages),
      "status" => status
    }

  # An entry a delete or release can name: an object with an id and a
  # receipt handle.
  defp settleable?(%{"MessageId" => id, "ReceiptHandle" => handle})
       when is_binary(id) and id != "" and is_binary(handle) and handle != "",
       do: true

  defp settleable?(_entry), do: false

  # A received message as the step's outputs give it.
  defp message(%{} = raw) do
    system = stringy(Map.get(raw, "Attributes"))
    body = Map.get(raw, "Body")
    text = if is_binary(body), do: body, else: ""

    %{
      "message_id" => raw["MessageId"],
      "receipt_handle" => raw["ReceiptHandle"],
      "body" => text,
      "attributes" => message_attributes(Map.get(raw, "MessageAttributes")),
      "system_attributes" => system,
      "receive_count" => integer(system["ApproximateReceiveCount"])
    }
    |> with_json(text)
  end

  # A message attribute's value: its string, or a binary one's base64 as
  # SQS sends it.
  defp message_attributes(%{} = attributes) do
    Map.new(attributes, fn {name, attribute} ->
      value =
        case attribute do
          %{"StringValue" => value} -> value
          %{"BinaryValue" => value} -> value
          _other -> nil
        end

      {to_string(name), value}
    end)
  end

  defp message_attributes(_other), do: %{}

  defp with_json(message, text) do
    case Jason.decode(text) do
      {:ok, value} when is_map(value) or is_list(value) -> Map.put(message, "json", value)
      _not_a_document -> message
    end
  end

  defp stringy(%{} = map), do: Map.new(map, fn {key, value} -> {to_string(key), value} end)
  defp stringy(_other), do: %{}

  @doc "`value`, a whole number SQS sent as a number or as digits, or nil."
  @spec integer(term()) :: integer() | nil
  def integer(value) when is_integer(value), do: value

  def integer(value) when is_binary(value) do
    case Integer.parse(value) do
      {number, ""} -> number
      _other -> nil
    end
  end

  def integer(_value), do: nil

  defp decode(""), do: {:ok, nil}

  defp decode(body) when is_binary(body) do
    case Jason.decode(body) do
      {:ok, value} -> {:ok, value}
      {:error, _reason} -> {:error, "is not JSON#{shown(body)}"}
    end
  end

  # SQS's error as `: <code>: <message>`, the code the part of `__type`
  # after its `#`; the start of the answer when it is not one.
  defp error_text(body) do
    case decode(body) do
      {:ok, %{"__type" => type} = error} when is_binary(type) ->
        code = type |> String.split("#") |> List.last()
        message = error["message"] || error["Message"]
        if is_binary(message), do: ": #{code}: #{message}", else: ": #{code}"

      _other ->
        shown(body)
    end
  end

  defp shown(body) when is_binary(body) and body != "" do
    text =
      if String.valid?(body), do: String.slice(body, 0, @shown_error_chars), else: "(not text)"

    ": " <> text
  end

  defp shown(_body), do: ""

  # A played preview's record: the call as sent, without its signature,
  # and the answer as it came.
  defp record(call, response, context) do
    if Map.get(context, :play?) == true do
      %{
        "request" => %{
          "method" => "POST",
          "url" => call.url,
          "headers" => [
            ["content-type", @content_type],
            ["x-amz-target", "AmazonSQS.#{call.action}"]
          ],
          "body" => SavedOutput.copy_body(call.body)
        },
        "response" => %{
          "status" => response.status,
          "headers" => Enum.map(response.headers, fn {name, value} -> [name, value] end),
          "body" => SavedOutput.copy_body(response.body),
          "exchange_id" => response.exchange_id
        }
      }
    end
  end

  defp time_left(context), do: Map.get(context, :time_left_ms, 10_000)

  defp remaining(deadline), do: max(deadline - System.monotonic_time(:millisecond), 0)
end
