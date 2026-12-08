defmodule Alternera.Plugins.Sqs do
  @moduledoc """
  Sends to and receives from Amazon SQS queues, or any service that speaks
  SQS's JSON protocol (ElasticMQ, LocalStack). One step does one
  `operation`:

    * `send` sends one message to the queue: its body is the step's
      `source` (the side's body by default), with `attributes` (String
      message attributes), and, for a FIFO queue, `message_group_id` and
      `deduplication_id`, or `delay_s`;
    * `receive` long-polls the queue for up to `max_messages` messages,
      waiting up to `wait_time_s` for the first, and hides each from other
      consumers for the queue's visibility timeout, or
      `visibility_timeout_s`. Its outputs are the messages (`messages`,
      `message` the first, `count`). A poll that brings none ends the
      pipeline with nothing (`when_empty: "return"`, the default), which a
      trigger's run counts as empty, or goes on with no messages
      (`"continue"`). With `delete: "immediate"` the messages are deleted
      as they arrive (at most once); the default, `"manual"`, leaves that
      to later steps;
    * `delete` deletes one received message by its `receipt_handle`;
    * `release` makes a received message visible again after
      `visibility_timeout_s` (default 0: at once), so the queue delivers it
      again;
    * `counts` reads the queue's approximate counts: the messages waiting (`waiting`), received and
      not yet deleted (`in_flight`) and delayed (`delayed`).

      %{"operation" => "receive",
        "queue_url" => "https://sqs.eu-north-1.amazonaws.com/123456789012/orders",
        "access_key_id" => "{{AWS_ACCESS_KEY_ID}}",
        "secret_access_key" => "{{secret.AWS_SECRET_ACCESS_KEY}}",
        "proxy_user_id" => "0192…",
        "max_messages" => 5}

  A queue is consumed by a source trigger (`Pipelines.Trigger`, mode
  `message`) whose source is this plugin's (`source/0`, `Sqs.Source`): the
  proxy polls the queue, runs the pipeline once per message and deletes or
  releases each one by how its run ended. A receive step in a pipeline a
  continuous trigger runs, with a For each that deletes each message
  (`${input.item.receipt_handle}`), does the same by hand.

  ## The calls

  Every call is a `POST` to the queue URL's origin with the queue URL in
  its JSON body (`AmazonSQS.<Action>` in `X-Amz-Target`), signed with AWS
  Signature Version 4 (`Sqs.SigV4`) for the service `sqs` in `region`
  (taken from an AWS queue URL's host when left out). It goes to the
  forward side as the proxy user `proxy_user_id` names
  (`Plugin.Provisional.Outbound`), as a Request step's does, and is
  recorded as an exchange of its own under the step's, its
  `Authorization` redacted.

  `access_key_id` is a plain template, so a tenant variable fills it;
  `secret_access_key` is one tenant secret reference,
  `{{secret.AWS_SECRET_ACCESS_KEY}}`, revealed in-process to sign the call
  (`Plugin.Secret.reveal/3`) and never sent. Temporary credentials (STS, an
  assumed role) add `session_token`, one tenant secret reference too,
  revealed and sent in `X-Amz-Security-Token`, which the signature covers.
  The three and `region` may be set by a Configuration step
  (`configurable`). `queue_url`, the receipt
  handle, the FIFO ids and the attributes' values are plain templates:
  each goes into a message the queue keeps and hands to its consumers.

  ## Results

  A status outside 2xx fails `http_status`, with the status, SQS's error
  code and its message; an immediate delete SQS refuses for a message
  fails `sqs_failure`; an answer that is not the JSON it should be fails
  `invalid_response`. A failed call keeps the outbound call's type
  (`connection`, `timeout`, `tls`, …).

  A message is `%{"message_id", "receipt_handle", "body", "attributes",
  "system_attributes", "receive_count"}`, plus `"json"` when its body
  parses as a JSON object or array.

  ## In the preview

  The step reaches outside (`side_effect?/0`): a preview sends nothing,
  reveals no secret and says what it would call, with the call's
  `fingerprint`; a played one runs for real and returns its `record`. In a
  request phase that runs provisionally it waits for the deciding pass.
  """

  use Alternera.Plugin,
    id: "sqs",
    docs: "../../../docs/sqs.md",
    guide: "../../../docs/guide.md",
    name: "Amazon SQS",
    description:
      "Sends a message to an Amazon SQS queue, receives messages with a long poll, deletes or releases a received one, or reads the queue's counts. It is also the message source of a source trigger. Calls are signed (AWS Signature Version 4) with an access key and a tenant secret, and a session token for temporary credentials, as a proxy user.",
    directional: true,
    stoppable: true,
    run_in_task: true,
    exchange: true,
    settings: :cast

  @behaviour Alternera.Plugin.Provisional.Editing

  alias Alternera.Plugin.Location
  alias Alternera.Plugin.Secret
  alias Alternera.Plugin.SettingError
  alias Alternera.Plugin.Settings
  alias Alternera.Plugin.Targets
  alias Alternera.Plugins.Sqs.Client

  @doc "The queue as a message source, for a source trigger (`Sqs.Source`)."
  @spec source() :: module()
  def source, do: Alternera.Plugins.Sqs.Source

  @operations ~w(send receive delete release counts)
  @when_empty ~w(return continue)
  @delete_modes ~w(manual immediate)

  @common ~w(operation direction queue_url region access_key_id secret_access_key session_token proxy_user_id targets)
  @by_operation %{
    "send" => ~w(source message_group_id deduplication_id delay_s attributes),
    "receive" => ~w(max_messages wait_time_s visibility_timeout_s when_empty delete),
    "delete" => ~w(receipt_handle),
    "release" => ~w(receipt_handle visibility_timeout_s delay),
    "counts" => []
  }

  @outputs_by_operation %{
    "send" => ~w(message_id status),
    "receive" => ~w(messages message count status),
    "delete" => ~w(status),
    "release" => ~w(status),
    "counts" => ~w(waiting in_flight delayed status)
  }

  # SQS's own limits.
  @max_messages {1, 10}
  @wait_time_s {0, 20}
  @visibility_timeout_s {0, 43_200}
  @delay_s {0, 900}

  # The longest delay template a release takes, in bytes: ours, not SQS's.
  @max_delay 1024

  @default_max_messages 1
  @default_wait_time_s 20
  @max_id 128
  @max_name 256
  @max_attributes 10
  @max_access_key_id 128

  @doc "The longest access key id a step or a source takes, in bytes."
  @spec max_access_key_id() :: pos_integer()
  def max_access_key_id, do: @max_access_key_id

  # A proxy user's id: a UUID in its hyphenated form, either case.
  @uuid ~r/\A[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\z/
  @region ~r/\A[a-z0-9][a-z0-9-]{0,62}\z/

  @doc "The operations a step does."
  @spec operations() :: [String.t()]
  def operations, do: @operations

  @doc """
  The outputs a step of `operation` produces, a subset of `outputs/0`: a
  To row of another operation's output would write nothing, so `init/1`
  refuses it, and the editor offers only these. An unknown operation has
  all of them.
  """
  @spec operation_outputs(String.t() | nil) :: [Alternera.Plugin.output()]
  def operation_outputs(operation) do
    case Map.fetch(@outputs_by_operation, operation) do
      {:ok, names} -> Enum.filter(outputs(), &(&1.name in names))
      :error -> outputs()
    end
  end

  @doc "The settings keys `operation` takes beside the common ones."
  @spec operation_keys(String.t()) :: [String.t()]
  def operation_keys(operation), do: Map.get(@by_operation, operation, [])

  @doc "The schema's defaults, by key."
  @spec defaults() :: %{String.t() => term()}
  def defaults,
    do: for(%{key: key, default: value} <- settings_schema(), into: %{}, do: {key, value})

  @doc "The inclusive range of a number setting."
  @spec range(String.t()) :: {integer(), integer()}
  def range("max_messages"), do: @max_messages
  def range("wait_time_s"), do: @wait_time_s
  def range("visibility_timeout_s"), do: @visibility_timeout_s
  def range("delay_s"), do: @delay_s

  ## Settings

  # The schema checks types, enums, ranges, lengths and defaults, the
  # direction and the locations (`Plugin.Settings`); a release takes a
  # number or a template, never both.
  @impl true
  def settings_rules, do: [{:at_most_one, ["visibility_timeout_s", "delay"]}]

  # What no schema says: which keys each operation takes, the shapes of a
  # literal queue URL, region, secret reference and proxy user, what a
  # FIFO queue refuses, a literal release delay, the attribute rows the
  # editor left blank or named twice, and To rows of the operation's own
  # outputs. Every error is keyed at its field.
  @impl true
  def settings_opts(%Settings{values: values, raw: raw} = settings) do
    operation = values["operation"]
    attributes = attributes(Settings.rows(settings, ["attributes"]))

    errors =
      List.flatten([
        other_operations(raw, operation),
        queue_url(values["queue_url"]),
        region(values["region"]),
        secret_reference(values, "secret_access_key"),
        secret_reference(values, "session_token"),
        proxy_user(values["proxy_user_id"]),
        receipt_handle(values, operation),
        delay(values["delay"], operation),
        fifo_delay(values, operation),
        attribute_errors(attributes),
        own_outputs(settings, operation)
      ])

    case errors do
      [] -> {:ok, opts(settings, operation, attributes)}
      errors -> {:error, errors}
    end
  end

  defp opts(%Settings{values: values, direction: direction} = settings, operation, attributes) do
    Map.merge(own_opts(operation, settings, attributes), %{
      operation: operation,
      direction: direction,
      queue_url: values["queue_url"],
      region: blank(values["region"]),
      access_key_id: blank(values["access_key_id"]),
      secret_access_key: blank(values["secret_access_key"]),
      session_token: blank(values["session_token"]),
      proxy_user_id: String.downcase(values["proxy_user_id"]),
      targets: settings.targets || []
    })
  end

  defp own_opts("send", %Settings{values: values} = settings, attributes) do
    %{
      source: Map.get(settings.locations, ["source"]) || own_body(settings.direction),
      message_group_id: blank(values["message_group_id"]),
      deduplication_id: blank(values["deduplication_id"]),
      delay_s: values["delay_s"],
      attributes: for({:ok, name, value, index} <- attributes, do: {name, value, index})
    }
  end

  defp own_opts("receive", %Settings{values: values}, _attributes) do
    %{
      max_messages: values["max_messages"],
      wait_time_s: values["wait_time_s"],
      visibility_timeout_s: values["visibility_timeout_s"],
      when_empty: String.to_existing_atom(values["when_empty"]),
      delete: String.to_existing_atom(values["delete"])
    }
  end

  defp own_opts("delete", %Settings{values: values}, _attributes),
    do: %{receipt_handle: values["receipt_handle"]}

  defp own_opts("release", %Settings{values: values}, _attributes) do
    delay = blank(values["delay"])

    %{
      receipt_handle: values["receipt_handle"],
      delay: delay,
      visibility_timeout_s: values["visibility_timeout_s"] || if(delay, do: nil, else: 0)
    }
  end

  defp own_opts("counts", _settings, _attributes), do: %{}

  # A key of another operation: the editor drops them when the operation
  # is switched, so one that is stored would never be read. The SDK's
  # `"target"` beside a To list is not one this step takes either.
  defp other_operations(raw, operation) do
    for key <- Map.keys(raw) -- (@common ++ operation_keys(operation)), is_binary(key) do
      SettingError.new([key], "a #{operation} step does not take #{key}")
    end
  end

  # A literal is checked here; one with a reference when it is resolved.
  defp queue_url(url) do
    if template?(url) do
      []
    else
      case Client.check_queue_url(url) do
        {:ok, _url} -> []
        {:error, message} -> SettingError.new(["queue_url"], message)
      end
    end
  end

  # Empty is taken from an AWS queue URL's host when the call is built.
  defp region(region) when region in [nil, ""], do: []

  defp region(region) do
    if template?(region) or Regex.match?(@region, region),
      do: [],
      else:
        SettingError.new(
          ["region"],
          "region #{inspect(region)} is not a region's name, such as eu-north-1"
        )
  end

  # The secret access key or the session token: one tenant secret
  # reference (`Plugin.Secret.reference?/1`), never the value itself.
  # Empty is left to a Configuration step: the runner fails the step
  # `not_configured` when none sets the secret; no token is none.
  defp secret_reference(values, key) do
    value = values[key]

    if value in [nil, ""] or Secret.reference?(value),
      do: [],
      else:
        SettingError.new(
          [key],
          "#{key} is one tenant secret reference, {{secret.NAME}}, never the value itself"
        )
  end

  defp proxy_user(id) do
    if is_binary(id) and Regex.match?(@uuid, id),
      do: [],
      else: SettingError.new(["proxy_user_id"], "proxy_user_id is not a proxy user's id")
  end

  defp receipt_handle(values, operation) when operation in ["delete", "release"] do
    if values["receipt_handle"] in [nil, ""],
      do:
        SettingError.new(
          ["receipt_handle"],
          "receipt_handle is required: the handle the receive gave the message"
        ),
      else: []
  end

  defp receipt_handle(_values, _operation), do: []

  # A release's delay as a template, for one the pipeline works out; a
  # whole number of seconds is `visibility_timeout_s`. Text with no
  # template is checked here, a template when it resolves (`Sqs.Client`).
  defp delay(delay, "release") when is_binary(delay) and delay != "" do
    if template?(delay) do
      []
    else
      case Client.release_delay(delay) do
        {:ok, _seconds} -> []
        {:error, message} -> SettingError.new(["delay"], message)
      end
    end
  end

  defp delay(_delay, _operation), do: []

  # A FIFO queue takes a delay only as its own setting, and refuses a
  # message's `DelaySeconds`. A queue URL with a reference is checked when
  # it is resolved (`Sqs.Client`).
  defp fifo_delay(%{"delay_s" => delay, "queue_url" => url}, "send")
       when is_integer(delay) and is_binary(url) do
    if not template?(url) and Client.fifo?(url),
      do:
        SettingError.new(
          ["delay_s"],
          "delay_s: a FIFO queue takes a delay only as its own setting"
        ),
      else: []
  end

  defp fifo_delay(_values, _operation), do: []

  # Each attribute row as `{:ok, name, value, index}`, `index` its place in
  # the stored list (`Settings.rows/2`: a lenient load may have left a row
  # out of `values`), which its value's template is resolved at, or
  # `{:error, error}`. A row with neither a name nor a value is one the
  # editor just added, and is left out.
  defp attributes(rows) do
    rows
    |> Enum.reject(fn {row, _index} -> row["name"] == "" and row["value"] == "" end)
    |> Enum.map(fn
      {%{"name" => ""}, index} ->
        {:error, SettingError.new(["attributes", index, "name"], "an attribute needs a name")}

      {row, index} ->
        {:ok, row["name"], row["value"], index}
    end)
  end

  defp attribute_errors(attributes) do
    {errors, _seen} =
      Enum.reduce(attributes, {[], MapSet.new()}, fn
        {:error, error}, {errors, seen} ->
          {[error | errors], seen}

        {:ok, name, _value, index}, {errors, seen} ->
          if MapSet.member?(seen, name),
            do:
              {[
                 SettingError.new(["attributes", index, "name"], "#{name} is named twice")
                 | errors
               ], seen},
            else: {errors, MapSet.put(seen, name)}
      end)

    Enum.reverse(errors)
  end

  # A To row of another operation's output would write nothing. The parsed
  # rows are the kept ones in order, named by their stored index.
  defp own_outputs(%Settings{targets: rows} = settings, operation) do
    names = Enum.map(operation_outputs(operation), & &1.name)
    indexes = Enum.map(Settings.rows(settings, ["targets"]), &elem(&1, 1))

    for {%{output: output}, index} <- Enum.zip(rows || [], indexes), output not in names do
      SettingError.new(
        ["targets", index, "output"],
        "a #{operation} step has no output #{inspect(output)}: its outputs are #{Enum.join(names, ", ")}"
      )
    end
  end

  defp own_body(direction),
    do: %{in: Location.own_body(Location.phase_side(direction)), path: nil}

  defp blank(""), do: nil
  defp blank(value), do: value

  defp template?(text), do: String.contains?(text, "${") or String.contains?(text, "{{")

  ## Outputs

  @impl true
  def outputs do
    [
      %{
        name: "messages",
        label: "Messages",
        description:
          "The messages a receive got (empty when none): each with message_id, receipt_handle, body, json (a JSON body), attributes, system_attributes, receive_count",
        kind: :value,
        keyed?: false,
        default?: true
      },
      %{
        name: "message",
        label: "First message",
        description: "The first message a receive got, as in messages; nothing when none came",
        kind: :value,
        keyed?: false,
        default?: false
      },
      %{
        name: "count",
        label: "Count",
        description: "How many messages a receive got",
        kind: :value,
        keyed?: false,
        default?: false
      },
      %{
        name: "message_id",
        label: "Message id",
        description: "The id SQS gave the message a send sent",
        kind: :value,
        keyed?: false,
        default?: false
      },
      %{
        name: "waiting",
        label: "Waiting",
        description: "Messages ready to receive",
        kind: :value,
        keyed?: false,
        default?: false
      },
      %{
        name: "in_flight",
        label: "In flight",
        description: "Messages received and not yet deleted",
        kind: :value,
        keyed?: false,
        default?: false
      },
      %{
        name: "delayed",
        label: "Delayed",
        description: "Messages sent with a delay not yet over",
        kind: :value,
        keyed?: false,
        default?: false
      },
      %{
        name: "status",
        label: "Status",
        description: "The status SQS answered the call with",
        kind: :status,
        keyed?: false,
        default?: false
      }
    ]
  end

  ## The runner's view of the step

  @impl true
  def side_effect?, do: true

  # A send without a source reads its side's own body, which puts it in
  # that body's phase (`Plugin.Signature`); the schema's `source` role
  # covers one that names its source.
  @impl Alternera.Plugin
  def signature(settings, derived) do
    settings = Map.new(settings, fn {key, value} -> {to_string(key), value} end)

    if Map.get(settings, "operation") == "send" and not Map.has_key?(settings, "source") do
      own = %{location: own_body(derived.direction || :request), at: []}
      %{derived | reads: derived.reads ++ [own]}
    else
      derived
    end
  end

  # In a request phase that runs provisionally the step waits for the
  # deciding pass; in a preview it says what it would call; else it calls.
  @impl true
  def call(inputs, opts, context) do
    cond do
      Map.get(context, :provisional?) == true ->
        {:ok, [], %{deferred: true, needs_body: true}}

      Map.get(context, :dry_run?) == true ->
        {:ok, [], Client.would_call(inputs, opts, context)}

      true ->
        Client.run(inputs, opts, context)
    end
  end

  ## The editor and the reference

  @impl true
  def editor, do: Alternera.Plugins.Sqs.Editor

  @impl Alternera.Plugin.Provisional.Editing
  def initial_settings(_side), do: %{"operation" => "send", "queue_url" => ""}

  @impl Alternera.Plugin.Provisional.Editing
  def configuration_toggle?, do: true

  @impl true
  def raises(settings) when is_map(settings) do
    calls =
      ~w(auth_failed http_status invalid_config connection response_too_large tls timeout) ++
        ~w(unavailable) ++
        ~w(blocked not_found invalid_request depth_exceeded forward_pipeline_failed)

    case Map.get(settings, "operation") do
      "send" ->
        calls ++ ["invalid_source", "invalid_response"]

      "counts" ->
        calls ++ ["invalid_response"]

      "receive" ->
        received = calls ++ ["invalid_response"]

        if Map.get(settings, "delete") == "immediate",
          do: received ++ ["sqs_failure"],
          else: received

      _delete_or_release ->
        calls
    end
  end

  def raises(_settings), do: []

  @impl true
  def describe(%{"operation" => operation, "queue_url" => url}) when is_binary(url) do
    queue = Client.queue_name(url)

    case operation do
      "send" -> "Sends to #{queue}"
      "receive" -> "Receives from #{queue}"
      "delete" -> "Deletes a message of #{queue}"
      "release" -> "Releases a message of #{queue}"
      "counts" -> "Reads the counts of #{queue}"
      _other -> "Amazon SQS"
    end
  end

  def describe(_settings), do: "Amazon SQS"

  @impl true
  def settings_schema do
    [
      %{
        key: "operation",
        configurable: false,
        type: :enum,
        required: true,
        values: @operations,
        description:
          "What the step does: `send` a message, `receive` messages (a long poll), `delete` or `release` (deliver again) a received one, or read the queue's `counts`."
      },
      %{
        key: "direction",
        type: :direction,
        allows: [:request, :response, :answer],
        required: true,
        description:
          "The side the step runs on; its section gives it: `answer` on an Implementation of own steps."
      },
      %{
        key: "queue_url",
        configurable: false,
        type: :string,
        required: true,
        trim: true,
        min_length: 1,
        role: :template,
        secrecy: :plain,
        template_label: "queue URL",
        description:
          "The queue's URL, `https://sqs.<region>.amazonaws.com/<account>/<queue>`. The call is a POST to its origin."
      },
      %{
        key: "region",
        type: :string,
        required: false,
        trim: true,
        role: :template,
        secrecy: :plain,
        template_label: "region",
        description:
          "The AWS region signed for, such as `eu-north-1`; needed unless an AWS queue URL's host names it. A Configuration step may set it."
      },
      %{
        key: "access_key_id",
        type: :string,
        required: true,
        trim: true,
        max_length: @max_access_key_id,
        role: :template,
        secrecy: :plain,
        template_label: "access key id",
        description:
          "The access key id that signs the calls, often `{{AWS_ACCESS_KEY_ID}}`. A Configuration step may set it."
      },
      %{
        key: "secret_access_key",
        type: :string,
        required: true,
        trim: true,
        role: :template,
        secrecy: :secret,
        reveal: true,
        description:
          "The secret access key as one tenant secret reference, `{{secret.AWS_SECRET_ACCESS_KEY}}`, never sent. A Configuration step may set it."
      },
      %{
        key: "session_token",
        type: :string,
        required: false,
        trim: true,
        role: :template,
        secrecy: :secret,
        reveal: true,
        description:
          "Temporary credentials' (STS, an assumed role) session token as one tenant secret reference, `{{secret.AWS_SESSION_TOKEN}}`, sent in `X-Amz-Security-Token` and signed; left out for long-term keys. A Configuration step may set it."
      },
      %{
        key: "proxy_user_id",
        configurable: false,
        type: :string,
        required: true,
        trim: true,
        description: "The calls' proxy user: active, granted \"Pipelines may act as this user\"."
      },
      Location.schema_field(
        "source",
        "send: the message body's place (the side's body when left out); a value that is not text goes as JSON.",
        required: false,
        role: :location
      ),
      %{
        key: "message_group_id",
        configurable: false,
        type: :string,
        required: false,
        trim: true,
        max_length: @max_id,
        role: :template,
        secrecy: :plain,
        template_label: "message group id",
        description: "send: the message group a FIFO queue keeps in order."
      },
      %{
        key: "deduplication_id",
        configurable: false,
        type: :string,
        required: false,
        trim: true,
        max_length: @max_id,
        role: :template,
        secrecy: :plain,
        template_label: "deduplication id",
        description:
          "send: a FIFO queue drops a repeat of this id within five minutes; left out, content-based deduplication hashes the body."
      },
      %{
        key: "delay_s",
        label: "Delay (s)",
        configurable: false,
        type: :integer,
        required: false,
        range: @delay_s,
        description: "send: how long the queue holds the message first; a FIFO queue refuses it."
      },
      %{
        key: "attributes",
        configurable: false,
        type: :list,
        required: false,
        max_items: @max_attributes,
        item_label: "attribute",
        item: %{
          fields: [
            %{
              key: "name",
              type: :string,
              required: true,
              trim: true,
              max_length: @max_name,
              description: "The attribute's name."
            },
            %{
              key: "value",
              type: :string,
              required: true,
              role: :template,
              secrecy: :plain,
              description: "The attribute's value, a template, sent as a String attribute."
            }
          ]
        },
        description:
          "send: the message's attributes, at most #{@max_attributes}, each a String attribute."
      },
      %{
        key: "max_messages",
        label: "Batch size",
        configurable: false,
        type: :integer,
        required: false,
        range: @max_messages,
        default: @default_max_messages,
        description:
          "receive: the most messages one poll brings (default #{@default_max_messages})."
      },
      %{
        key: "wait_time_s",
        label: "Wait time (s)",
        configurable: false,
        type: :integer,
        required: false,
        range: @wait_time_s,
        default: @default_wait_time_s,
        description:
          "receive: how long SQS waits for a message (default 20, cut to the time left)."
      },
      %{
        key: "visibility_timeout_s",
        label: "Visibility timeout (s)",
        configurable: false,
        type: :integer,
        required: false,
        range: @visibility_timeout_s,
        description:
          "receive: how long each message stays hidden (the queue's setting when left out), covering its work and delete. release: until it comes again (default 0)."
      },
      %{
        key: "when_empty",
        configurable: false,
        type: :enum,
        required: false,
        values: @when_empty,
        default: "return",
        description:
          "receive: a poll that brought no message: `return` (default) ends the pipeline with nothing, an empty run to a trigger; `continue` goes on with none."
      },
      %{
        key: "delete",
        configurable: false,
        type: :enum,
        required: false,
        values: @delete_modes,
        default: "manual",
        description:
          "receive: `manual` (default) leaves deleting to later steps, so a message whose work fails comes again; `immediate` deletes on arrival (at most once)."
      },
      %{
        key: "delay",
        configurable: false,
        type: :string,
        required: false,
        trim: true,
        max_length: @max_delay,
        role: :template,
        secrecy: :plain,
        template_label: "delay",
        description: "release: the seconds as a template, instead of `visibility_timeout_s`."
      },
      %{
        key: "receipt_handle",
        configurable: false,
        type: :string,
        required: false,
        trim: true,
        role: :template,
        secrecy: :plain,
        template_label: "receipt handle",
        description:
          "delete, release (required): the message's handle, `${input.item.receipt_handle}` in a For each over a receive's messages."
      },
      Targets.schema_field(
        outputs(),
        "Only the operation's own: receive `messages` (default), `message`, `count`; send `message_id`; counts `waiting`, `in_flight`, `delayed`; all `status`."
      )
    ]
  end
end
