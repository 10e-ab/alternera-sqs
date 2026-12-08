defmodule Alternera.Plugins.Sqs.Source do
  @moduledoc """
  An SQS queue as a message source
  (`Alternera.Plugin.Provisional.Source`), which a source trigger
  reads: the proxy's runner polls it, runs a pipeline once per message and
  settles each message by how its run ended.

  Its settings are the queue's and the credentials': `queue_url`,
  `region` (needed unless an AWS queue URL's host names it),
  `access_key_id`, `secret_access_key`, one tenant secret reference, and
  for temporary credentials `session_token`, another. A source stands in
  no pipeline, so no Configuration step fills them: each is set here, and
  a tenant variable (`{{NAME}}`) fills a plain one when the source opens;
  one still unfilled then (the tenant has no such variable) fails the open
  `invalid_config` rather than be sent as its text. How long a poll
  waits, how long a message stays hidden and how many come at once are the
  runner's, not settings.

  The secret and the token are revealed when the source opens, so one the
  tenant lacks fails the open `auth_failed`, and again for every call, so
  a rotated value takes at the next call; the session keeps only their
  references. The access key id is a plain setting, filled once when the
  source opens: rotated temporary credentials whose key id changes take
  when the trigger is reopened (saved, or paused and resumed).

  The calls (`Sqs.Client` signs and reads them):

    * receive: `ReceiveMessage` with `MaxNumberOfMessages` the runner's
      free slots (at most 10), `WaitTimeSeconds` the runner's wait (at most
      20) and `VisibilityTimeout` the hold in seconds, rounded up, with
      every message and system attribute; the call may take the wait and
      5 000 ms more;
    * settle: an ack is a `DeleteMessageBatch`, a retry (and a reject,
      which the queue's redrive policy moves on) a
      `ChangeMessageVisibilityBatch` with the delay in seconds, rounded
      up, at most 43 200; ten entries a call, each handle answered on its
      own from the batch's `Successful` and `Failed`. A handle whose hold
      lapsed is refused by SQS, and answers `sqs_failure`;
    * extend: a hold kept alive (`extend_hold`) is a
      `ChangeMessageVisibilityBatch` with the new hold in seconds, rounded
      up, which SQS counts from the call. SQS caps a message's hold at
      12 hours from its first receipt whatever is extended; the proxy never
      asks past the hold it would have received with.

  A message's `id` is its `MessageId`, its `handle` its `ReceiptHandle`,
  `receive_count` its `ApproximateReceiveCount` and `sent_at` its
  `SentTimestamp`. Its attributes are its String and Number message
  attributes as text; a Binary one is left out.

  Every call goes through `Plugin.Provisional.Outbound` as the trigger's
  proxy user, its `Authorization` redacted, as a step's does. The trigger's
  `record_source_calls` says which the proxy records; `empty_receive?/2`
  tells it a receive that brought nothing.
  """

  @behaviour Alternera.Plugin.Provisional.Source

  alias Alternera.Plugin.Provisional.Outbound
  alias Alternera.Plugin.Provisional.Source, as: Contract
  alias Alternera.Plugin.Secret
  alias Alternera.Plugin.SettingError
  alias Alternera.Plugin.Settings
  alias Alternera.Plugins.Sqs
  alias Alternera.Plugins.Sqs.Client

  # SQS's own limits: messages a receive or a batch takes, the longest a
  # receive waits, the longest a message stays hidden.
  @max_batch 10
  @max_wait_s 20
  @max_visibility_s 43_200
  # What a receive's call may take beyond its wait.
  @call_margin_ms 5_000
  # A settle's call.
  @settle_timeout_ms 10_000
  @variable "{{"

  @impl true
  def source_schema do
    [
      %{
        key: "queue_url",
        label: "Queue URL",
        type: :string,
        required: true,
        trim: true,
        min_length: 1,
        description:
          "The queue's URL, `https://sqs.<region>.amazonaws.com/<account>/<queue>`, or a tenant variable `{{NAME}}` that holds it."
      },
      %{
        key: "region",
        label: "Region",
        type: :string,
        required: false,
        trim: true,
        description:
          "The AWS region signed for, such as `eu-north-1`; needed unless an AWS queue URL's host names it."
      },
      %{
        key: "access_key_id",
        label: "Access key id",
        type: :string,
        required: true,
        trim: true,
        min_length: 1,
        max_length: Sqs.max_access_key_id(),
        description: "The access key id that signs the calls, often `{{AWS_ACCESS_KEY_ID}}`."
      },
      %{
        key: "secret_access_key",
        label: "Secret access key",
        type: :string,
        required: true,
        trim: true,
        min_length: 1,
        reveal: true,
        description:
          "One tenant secret reference, `{{secret.AWS_SECRET_ACCESS_KEY}}`, revealed for each call to sign it; never sent."
      },
      %{
        key: "session_token",
        label: "Session token",
        type: :string,
        required: false,
        trim: true,
        reveal: true,
        description:
          "Temporary credentials' (STS, an assumed role) session token, one tenant secret reference, `{{secret.AWS_SESSION_TOKEN}}`, revealed for each call and sent in `X-Amz-Security-Token`; left out for long-term keys."
      }
    ]
  end

  # The schema checks the types, the lengths and what is required
  # (`Plugin.Settings.cast_schema/3`: a source has no Configuration step,
  # so every required field is); this checks what it cannot say. As stored
  # a setting may hold a tenant variable (`{{NAME}}`), checked when the
  # source opens.
  @impl true
  def source_init(settings) do
    schema = source_schema()

    case Settings.cast_schema(schema, settings, configurable: []) do
      {:ok, %Settings{values: values}} ->
        case List.flatten([
               queue_url(values["queue_url"]),
               region(values["region"], values["queue_url"]),
               secret_reference(values, "secret_access_key"),
               secret_reference(values, "session_token")
             ]) do
          [] ->
            {:ok,
             %{
               queue_url: values["queue_url"],
               region: blank(values["region"]),
               access_key_id: values["access_key_id"],
               secret_access_key: values["secret_access_key"],
               session_token: blank(values["session_token"])
             }}

          errors ->
            {:error, Enum.map(errors, &Settings.message(schema, &1))}
        end

      {:error, errors} ->
        {:error, Enum.map(errors, &Settings.message(schema, &1))}
    end
  end

  defp queue_url(url) do
    if String.contains?(url, @variable) do
      []
    else
      case Client.check_queue_url(url) do
        {:ok, _url} -> []
        {:error, message} -> SettingError.new(["queue_url"], message)
      end
    end
  end

  # Needed unless the URL names it: checked here only for a literal URL
  # that is one; a refused URL has its own message, and one a variable
  # fills is checked when the source opens.
  defp region(region, url) when region in [nil, ""] do
    cond do
      String.contains?(url, @variable) ->
        []

      Client.check_queue_url(url) != {:ok, url} ->
        []

      Client.region_of(url) ->
        []

      true ->
        SettingError.new(["region"], "region is required: #{URI.parse(url).host} names none")
    end
  end

  defp region(_region, _url), do: []

  # The source contract has already refused anything but one secret
  # reference in a `reveal: true` field; this says so in this source's
  # words for a caller that does not go through it.
  defp secret_reference(values, key) do
    value = values[key]

    if value in [nil, ""] or Secret.reference?(value),
      do: [],
      else: SettingError.new([key], "#{key} is one tenant secret reference, {{secret.NAME}}")
  end

  defp blank(""), do: nil
  defp blank(value), do: value

  @impl true
  def capabilities(_opts),
    do: %{
      max_batch: @max_batch,
      max_wait_ms: @max_wait_s * 1000,
      max_hold_ms: @max_visibility_s * 1000,
      extend_hold: true
    }

  @impl true
  def open(opts, context) do
    with {:ok, queue_url} <- filled_url(opts.queue_url),
         :ok <- filled(:access_key_id, opts.access_key_id),
         :ok <- filled(:region, opts.region),
         {:ok, region} <- Client.settle_region(opts.region, queue_url),
         target = %{
           queue_url: queue_url,
           region: region,
           access_key_id: opts.access_key_id,
           secret_access_key: opts.secret_access_key,
           session_token: opts.session_token
         },
         {:ok, _credentials} <- credentials(target, context) do
      {:ok, %{target: target, context: context}}
    end
  end

  defp filled_url(url) do
    with :ok <- filled(:queue_url, url) do
      case Client.check_queue_url(url) do
        {:ok, url} -> {:ok, url}
        {:error, message} -> {:error, "invalid_config", message}
      end
    end
  end

  # A plain setting with its tenant variables filled in: one left as
  # written names a variable the tenant does not have, and would be sent
  # (or signed) as its text.
  defp filled(key, value) do
    if is_binary(value) and String.contains?(value, @variable),
      do: {:error, "invalid_config", "#{key} holds a tenant variable that is not set"},
      else: :ok
  end

  # The secret and any session token, revealed now: for each call, so a
  # rotated one takes at once and the session holds no secret.
  defp credentials(target, context) do
    with {:ok, secret} <- Client.reveal_secret(context, target.secret_access_key),
         {:ok, token} <- Client.reveal_token(context, target.session_token) do
      {:ok, %{secret: secret, session_token: token}}
    end
  end

  @impl true
  def receive(session, max, wait_ms, hold_ms) do
    wait_s = min(div(wait_ms, 1000), @max_wait_s)

    fields = %{
      "MaxNumberOfMessages" => min(max, @max_batch),
      "WaitTimeSeconds" => wait_s,
      "VisibilityTimeout" => seconds(hold_ms),
      "MessageAttributeNames" => ["All"],
      "MessageSystemAttributeNames" => ["All"]
    }

    with {:ok, answer} <- post(session, "ReceiveMessage", fields, wait_s * 1000 + @call_margin_ms) do
      case Client.raw_messages(answer) do
        {:ok, raw} -> {:ok, Enum.map(raw, &message/1)}
        {:error, message} -> {:error, "invalid_response", "SQS's answer to a receive #{message}"}
      end
    end
  end

  # A delay or a hold in whole seconds, rounded up, within what SQS takes.
  defp seconds(ms), do: min(div(ms + 999, 1000), @max_visibility_s)

  defp message(raw) do
    system = Map.get(raw, "Attributes") || %{}

    %{
      id: raw["MessageId"],
      handle: raw["ReceiptHandle"],
      body: if(is_binary(raw["Body"]), do: raw["Body"], else: ""),
      attributes: attributes(Map.get(raw, "MessageAttributes")),
      receive_count: positive(system["ApproximateReceiveCount"]),
      sent_at: sent_at(system["SentTimestamp"])
    }
  end

  # String and Number attributes as text; a Binary one has none.
  defp attributes(%{} = attributes) do
    for {name, %{"StringValue" => value}} <- attributes, is_binary(value), into: %{} do
      {to_string(name), value}
    end
  end

  defp attributes(_none), do: %{}

  defp positive(value) do
    case Client.integer(value) do
      count when is_integer(count) and count > 0 -> count
      _other -> nil
    end
  end

  defp sent_at(value) do
    with ms when is_integer(ms) <- Client.integer(value),
         {:ok, at} <- DateTime.from_unix(ms, :millisecond) do
      at
    else
      _other -> nil
    end
  end

  @impl true
  def settle(session, verdicts) do
    answers =
      verdicts
      |> Enum.group_by(&kind/1)
      |> Enum.flat_map(fn {kind, entries} ->
        entries |> Enum.chunk_every(@max_batch) |> Enum.flat_map(&settle_batch(session, kind, &1))
      end)
      |> Map.new()

    # Answered in the order asked.
    {:ok, Enum.map(verdicts, fn {handle, _verdict} -> {handle, Map.fetch!(answers, handle)} end)}
  end

  # Lengthening a hold is a change of visibility, as a retry's delay is.
  @impl true
  def extend(session, holds) do
    answers =
      holds
      |> Enum.map(fn {handle, hold_ms} -> {handle, {:retry, hold_ms}} end)
      |> Enum.chunk_every(@max_batch)
      |> Enum.flat_map(&settle_batch(session, :change, &1))

    {:ok, answers}
  end

  defp kind({_handle, :ack}), do: :delete
  defp kind({_handle, _retry_or_reject}), do: :change

  defp settle_batch(session, kind, entries) do
    {action, rows} = batch(kind, entries)

    case post(session, action, %{"Entries" => rows}, @settle_timeout_ms) do
      # Settled only where SQS says so: an answer that names an entry
      # neither way (an empty one, a broken one) settled nothing it can
      # vouch for, and the message comes back after its hold.
      {:ok, answer} ->
        settled = Client.batch_successes(answer)
        failed = Client.batch_failures(answer)

        entries
        |> Enum.with_index()
        |> Enum.map(fn {{handle, _verdict}, index} ->
          id = Integer.to_string(index)

          cond do
            Map.has_key?(failed, id) ->
              {handle, {:error, "sqs_failure", "SQS refused it: #{failed[id]}"}}

            MapSet.member?(settled, id) ->
              {handle, :ok}

            true ->
              {handle,
               {:error, "invalid_response", "SQS's answer to #{action} does not name it settled"}}
          end
        end)

      {:error, type, message} ->
        Enum.map(entries, fn {handle, _verdict} -> {handle, {:error, type, message}} end)
    end
  end

  defp batch(:delete, entries) do
    {"DeleteMessageBatch",
     entries
     |> Enum.with_index()
     |> Enum.map(fn {{handle, _ack}, index} ->
       %{"Id" => Integer.to_string(index), "ReceiptHandle" => handle}
     end)}
  end

  defp batch(:change, entries) do
    {"ChangeMessageVisibilityBatch",
     entries
     |> Enum.with_index()
     |> Enum.map(fn {{handle, verdict}, index} ->
       %{
         "Id" => Integer.to_string(index),
         "ReceiptHandle" => handle,
         "VisibilityTimeout" => delay_s(verdict)
       }
     end)}
  end

  defp delay_s({:retry, ms}), do: seconds(ms)
  defp delay_s(:reject), do: 0

  @impl true
  def close(_session, _reason), do: :ok

  # A `ReceiveMessage` (said by its `x-amz-target`) answered 2xx with no
  # message: no body, `{}`, or an empty `Messages`. Anything else, an
  # unreadable answer among them, is worth recording.
  @impl true
  def empty_receive?(%{headers: headers}, %{status: status, body: body})
      when is_integer(status) and status in 200..299 and is_binary(body) do
    receive? =
      Enum.any?(headers, fn {name, value} ->
        String.downcase(name) == "x-amz-target" and value == "AmazonSQS.ReceiveMessage"
      end)

    receive? and no_messages?(body)
  end

  def empty_receive?(_request, _response), do: false

  defp no_messages?(""), do: true

  defp no_messages?(body) do
    case Jason.decode(body) do
      {:ok, answer} -> Client.raw_messages(answer) == {:ok, []}
      {:error, _not_json} -> false
    end
  end

  # One call: `{:ok, answer}`, the answer's JSON (nil when empty), or a failure.
  defp post(%{target: target, context: context}, action, fields, timeout_ms) do
    with {:ok, credentials} <- credentials(target, context) do
      request = Client.signed_request(action, fields, Map.merge(target, credentials))

      context
      |> Contract.call_context(timeout_ms)
      |> Outbound.call(request,
        as: {:proxy_user, context.proxy_user_id},
        timeout_ms: timeout_ms,
        redact_credentials?: true
      )
      |> Client.answer(action)
    end
  end
end
