defmodule Alternera.Plugins.Sqs do
  @moduledoc """
  Sends to and receives from Amazon SQS queues, or any service that speaks
  SQS's JSON protocol (ElasticMQ, LocalStack). One step does one
  `operation`:

    * `send` sends one message to the queue: its body is the step's
      `source` (the side's body by default), with `attributes` (String
      message attributes), and, for a FIFO queue, `message_group_id` and
      `deduplication_id`, or `delay_seconds`;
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
  (`Plugin.Secret.reveal/3`) and never sent. Both and `region` may be set
  by a Configuration step (`configurable`). `queue_url`, the receipt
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
      "Sends a message to an Amazon SQS queue, receives messages with a long poll, deletes or releases a received one, or reads the queue's counts. It is also the message source of a source trigger. Calls are signed (AWS Signature Version 4) with an access key and a tenant secret, as a proxy user.",
    directional: true,
    stoppable: true,
    run_in_task: true,
    exchange: true

  @behaviour Alternera.Plugin.Provisional.Editing

  alias Alternera.Plugin.Location
  alias Alternera.Plugin.Targets
  alias Alternera.Plugins.Sqs.Client

  @doc "The queue as a message source, for a source trigger (`Sqs.Source`)."
  @spec source() :: module()
  def source, do: Alternera.Plugins.Sqs.Source

  @operations ~w(send receive delete release counts)
  @directions ~w(request response answer)
  @when_empty ~w(return continue)
  @delete_modes ~w(manual immediate)

  @common ~w(operation direction queue_url region access_key_id secret_access_key proxy_user_id targets)
  @by_operation %{
    "send" => ~w(source message_group_id deduplication_id delay_seconds attributes),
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
  @delay_seconds {0, 900}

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
  # One tenant secret reference, stamped or not (`Plugin.Secret.reveal/3`).
  @secret_reference ~r/\A\{\{secret\.[A-Za-z0-9_]+(?:\.[A-Za-z0-9_-]{22})?\}\}\z/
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

  @doc "A receive step's defaults, by key."
  @spec defaults() :: %{String.t() => term()}
  def defaults,
    do: %{
      "max_messages" => @default_max_messages,
      "wait_time_s" => @default_wait_time_s,
      "when_empty" => "return",
      "delete" => "manual"
    }

  @doc "The inclusive range of a number setting."
  @spec range(String.t()) :: {integer(), integer()}
  def range("max_messages"), do: @max_messages
  def range("wait_time_s"), do: @wait_time_s
  def range("visibility_timeout_s"), do: @visibility_timeout_s
  def range("delay_seconds"), do: @delay_seconds

  ## Settings

  @impl true
  def init(settings) when is_map(settings) do
    settings = Map.new(settings, fn {key, value} -> {to_string(key), value} end)

    with {:ok, operation} <- operation(settings),
         :ok <- known_keys(settings, operation),
         {:ok, direction, access} <- direction(Map.get(settings, "direction")),
         {:ok, queue_url} <- queue_url(Map.get(settings, "queue_url")),
         {:ok, region} <- region(Map.get(settings, "region")),
         {:ok, access_key_id} <- optional_text(settings, "access_key_id", @max_access_key_id),
         {:ok, secret} <- secret_access_key(Map.get(settings, "secret_access_key")),
         {:ok, user} <- proxy_user(Map.get(settings, "proxy_user_id")),
         {:ok, own} <- operation_opts(operation, settings, direction, access),
         :ok <- fifo_delay(queue_url, own),
         {:ok, rows} <- rows(settings, operation, access) do
      {:ok,
       Map.merge(own, %{
         operation: operation,
         direction: direction,
         queue_url: queue_url,
         region: region,
         access_key_id: access_key_id,
         secret_access_key: secret,
         proxy_user_id: user,
         targets: rows
       })}
    else
      {:error, message} -> {:error, ["Amazon SQS: " <> message]}
    end
  end

  def init(_settings), do: {:error, ["Amazon SQS: settings are an object"]}

  defp operation(%{"operation" => operation}) when operation in @operations, do: {:ok, operation}

  defp operation(%{"operation" => other}),
    do: {:error, "operation #{inspect(other)} is not one of #{Enum.join(@operations, ", ")}"}

  defp operation(_settings),
    do: {:error, "operation is required: one of #{Enum.join(@operations, ", ")}"}

  defp known_keys(settings, operation) do
    case Map.keys(settings) -- (@common ++ operation_keys(operation)) do
      [] ->
        :ok

      unknown ->
        {:error, "a #{operation} step does not take #{Enum.join(Enum.sort(unknown), ", ")}"}
    end
  end

  defp direction(direction) when direction in @directions do
    case direction do
      "answer" -> {:ok, :answer, :answer}
      side -> {:ok, String.to_existing_atom(side), String.to_existing_atom(side)}
    end
  end

  defp direction(nil),
    do: {:error, "a step needs a direction (its section gives it)"}

  defp direction(other),
    do: {:error, "direction #{inspect(other)} is not one of #{Enum.join(@directions, ", ")}"}

  # A literal is checked here; one with a reference when it is resolved.
  defp queue_url(url) when is_binary(url) do
    case String.trim(url) do
      "" -> {:error, "queue_url is required: the queue's URL"}
      url -> if template?(url), do: {:ok, url}, else: Client.check_queue_url(url)
    end
  end

  defp queue_url(nil), do: {:error, "queue_url is required: the queue's URL"}
  defp queue_url(_other), do: {:error, "queue_url is a URL"}

  # Empty is taken from an AWS queue URL's host when the call is built.
  defp region(nil), do: {:ok, nil}

  defp region(region) when is_binary(region) do
    region = String.trim(region)

    cond do
      region == "" -> {:ok, nil}
      template?(region) -> {:ok, region}
      Regex.match?(@region, region) -> {:ok, region}
      true -> {:error, "region #{inspect(region)} is not a region's name, such as eu-north-1"}
    end
  end

  defp region(_other), do: {:error, "region is text"}

  # Empty is left to a Configuration step (the runner fails the step
  # `not_configured` when none sets it).
  defp secret_access_key(nil), do: {:ok, nil}

  defp secret_access_key(text) when is_binary(text) do
    text = String.trim(text)

    cond do
      text == "" ->
        {:ok, nil}

      Regex.match?(@secret_reference, text) ->
        {:ok, text}

      true ->
        {:error,
         "secret_access_key is one tenant secret reference, {{secret.NAME}}, never the key itself"}
    end
  end

  defp secret_access_key(_other),
    do: {:error, "secret_access_key is one tenant secret reference, {{secret.NAME}}"}

  defp optional_text(settings, key, max) do
    case Map.get(settings, key) do
      nil -> {:ok, nil}
      text when is_binary(text) -> text |> String.trim() |> checked_text(key, max)
      _other -> {:error, "#{key} is text"}
    end
  end

  defp checked_text("", _key, _max), do: {:ok, nil}

  defp checked_text(text, key, max) do
    if byte_size(text) > max,
      do: {:error, "#{key} is at most #{max} bytes"},
      else: {:ok, text}
  end

  defp proxy_user(id) when is_binary(id) do
    id = String.trim(id)

    if Regex.match?(@uuid, id),
      do: {:ok, String.downcase(id)},
      else: {:error, "proxy_user_id is not a proxy user's id"}
  end

  defp proxy_user(_none),
    do: {:error, "proxy_user_id is required: the proxy user the calls are made as"}

  defp operation_opts("send", settings, direction, access) do
    with {:ok, source} <- source(settings, direction, access),
         {:ok, group} <- optional_text(settings, "message_group_id", @max_id),
         {:ok, dedup} <- optional_text(settings, "deduplication_id", @max_id),
         {:ok, delay} <- number(settings, "delay_seconds", nil),
         {:ok, attributes} <- attributes(Map.get(settings, "attributes")) do
      {:ok,
       %{
         source: source,
         message_group_id: group,
         deduplication_id: dedup,
         delay_seconds: delay,
         attributes: attributes
       }}
    end
  end

  defp operation_opts("receive", settings, _direction, _access) do
    with {:ok, max} <- number(settings, "max_messages", @default_max_messages),
         {:ok, wait} <- number(settings, "wait_time_s", @default_wait_time_s),
         {:ok, visibility} <- number(settings, "visibility_timeout_s", nil),
         {:ok, when_empty} <- choice(settings, "when_empty", @when_empty),
         {:ok, delete} <- choice(settings, "delete", @delete_modes) do
      {:ok,
       %{
         max_messages: max,
         wait_time_s: wait,
         visibility_timeout_s: visibility,
         when_empty: when_empty,
         delete: delete
       }}
    end
  end

  defp operation_opts("delete", settings, _direction, _access) do
    with {:ok, handle} <- receipt_handle(settings) do
      {:ok, %{receipt_handle: handle}}
    end
  end

  defp operation_opts("release", settings, _direction, _access) do
    with {:ok, handle} <- receipt_handle(settings),
         {:ok, delay} <- delay(settings),
         {:ok, visibility} <-
           number(settings, "visibility_timeout_s", if(delay, do: nil, else: 0)) do
      {:ok, %{receipt_handle: handle, visibility_timeout_s: visibility, delay: delay}}
    end
  end

  defp operation_opts("counts", _settings, _direction, _access), do: {:ok, %{}}

  # A FIFO queue takes a delay only as its own setting, and refuses a
  # message's `DelaySeconds`. A queue URL with a reference is checked when
  # it is resolved (`Sqs.Client`).
  defp fifo_delay(queue_url, %{delay_seconds: delay}) when is_integer(delay) do
    if not template?(queue_url) and Client.fifo?(queue_url),
      do: {:error, "delay_seconds: a FIFO queue takes a delay only as its own setting"},
      else: :ok
  end

  defp fifo_delay(_queue_url, _opts), do: :ok

  # A release's delay as a template, for one the pipeline works out; a
  # whole number of seconds is `visibility_timeout_s`. Text with no
  # template is checked here, a template when it resolves (`Sqs.Client`).
  defp delay(settings) do
    with {:ok, delay} <- optional_text(settings, "delay", @max_delay) do
      cond do
        is_nil(delay) ->
          {:ok, nil}

        Map.get(settings, "visibility_timeout_s") != nil ->
          {:error, "a release takes visibility_timeout_s or delay, not both"}

        template?(delay) ->
          {:ok, delay}

        true ->
          with {:ok, _seconds} <- Client.delay_seconds(delay), do: {:ok, delay}
      end
    end
  end

  defp receipt_handle(settings) do
    case Map.get(settings, "receipt_handle") do
      text when is_binary(text) ->
        case String.trim(text) do
          "" -> {:error, "receipt_handle is required: the handle the receive gave the message"}
          handle -> {:ok, handle}
        end

      nil ->
        {:error, "receipt_handle is required: the handle the receive gave the message"}

      _other ->
        {:error, "receipt_handle is text"}
    end
  end

  # Left out, the source is the side's own body: the request's in Before
  # and an Implementation, the response's in After.
  defp source(settings, direction, access) do
    case Map.get(settings, "source") do
      nil ->
        {:ok, own_body(direction)}

      %{} = raw ->
        with {:ok, location} <- Location.parse(raw),
             :ok <- Location.allowed(location, access, :read) do
          {:ok, location}
        else
          {:error, message} -> {:error, "source: " <> message}
        end

      _other ->
        {:error, "source is a place of the exchange"}
    end
  end

  defp own_body(direction),
    do: %{in: Location.own_body(Location.phase_side(direction)), path: nil}

  defp number(settings, key, default) do
    case Map.get(settings, key) do
      nil ->
        {:ok, default}

      value when is_integer(value) ->
        {min, max} = range(key)

        if value in min..max,
          do: {:ok, value},
          else: {:error, "#{key} is #{min} to #{max}"}

      other ->
        {:error, "#{key} is a whole number, not #{inspect(other)}"}
    end
  end

  defp choice(settings, key, values) do
    case Map.get(settings, key) do
      nil -> {:ok, String.to_existing_atom(hd(values))}
      value when is_binary(value) -> choice_value(value, key, values)
      other -> {:error, "#{key} #{inspect(other)} is not one of #{Enum.join(values, ", ")}"}
    end
  end

  defp choice_value(value, key, values) do
    if value in values,
      do: {:ok, String.to_existing_atom(value)},
      else: {:error, "#{key} #{inspect(value)} is not one of #{Enum.join(values, ", ")}"}
  end

  defp attributes(nil), do: {:ok, []}

  # Each attribute as `{name, value, index}`, `index` its place in the
  # stored list, which its value's template is resolved at. A row with
  # neither a name nor a value is one the editor just added, and is left
  # out; SQS takes at most ten.
  defp attributes(list) when is_list(list) do
    list
    |> Enum.with_index()
    |> Enum.reject(fn {entry, _index} -> blank_attribute?(entry) end)
    |> Enum.reduce_while({:ok, []}, fn {entry, index}, {:ok, acc} ->
      at = index + 1

      case attribute(entry) do
        {:ok, {name, value}} ->
          if List.keymember?(acc, name, 0),
            do: {:halt, {:error, "attribute #{at}: #{name} is named twice"}},
            else: {:cont, {:ok, [{name, value, index} | acc]}}

        {:error, message} ->
          {:halt, {:error, "attribute #{at}: #{message}"}}
      end
    end)
    |> case do
      {:ok, pairs} when length(pairs) > @max_attributes ->
        {:error, "a message takes at most #{@max_attributes} attributes"}

      {:ok, pairs} ->
        {:ok, Enum.reverse(pairs)}

      error ->
        error
    end
  end

  defp attributes(_other), do: {:error, "attributes is a list of {name, value}"}

  defp blank_attribute?(%{"name" => name, "value" => value})
       when is_binary(name) and is_binary(value),
       do: String.trim(name) == "" and value == ""

  defp blank_attribute?(_entry), do: false

  defp attribute(%{"name" => name, "value" => value}) when is_binary(name) and is_binary(value) do
    case String.trim(name) do
      "" -> {:error, "an attribute needs a name"}
      name when byte_size(name) > @max_name -> {:error, "a name is at most #{@max_name} bytes"}
      name -> {:ok, {name, value}}
    end
  end

  defp attribute(%{"name" => _name}), do: {:error, "an attribute's value is text"}
  defp attribute(_entry), do: {:error, "an attribute is a {name, value} object"}

  defp rows(settings, operation, access) do
    case Targets.parse(settings, operation_outputs(operation), access) do
      {:ok, rows} -> {:ok, rows}
      {:error, message} -> {:error, message}
    end
  end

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
        type: :enum,
        required: true,
        values: ~w(request response),
        description: "The side the step runs on; its section gives it."
      },
      %{
        key: "queue_url",
        configurable: false,
        type: :string,
        required: true,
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
        role: :template,
        secrecy: :secret,
        reveal: true,
        description:
          "The secret access key as one tenant secret reference, `{{secret.AWS_SECRET_ACCESS_KEY}}`, never sent. A Configuration step may set it."
      },
      %{
        key: "proxy_user_id",
        configurable: false,
        type: :string,
        required: true,
        description: "The calls' proxy user: active, granted \"Pipelines may act as this user\"."
      },
      Map.put(
        Location.schema_field(
          "source",
          "send: the message body's place (the side's body when left out); a value that is not text goes as JSON.",
          false
        ),
        :role,
        :location
      ),
      %{
        key: "message_group_id",
        configurable: false,
        type: :string,
        required: false,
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
        role: :template,
        secrecy: :plain,
        template_label: "deduplication id",
        description:
          "send: a FIFO queue drops a repeat of this id within five minutes; left out, content-based deduplication hashes the body."
      },
      %{
        key: "delay_seconds",
        configurable: false,
        type: :integer,
        required: false,
        range: @delay_seconds,
        description: "send: how long the queue holds the message first; a FIFO queue refuses it."
      },
      %{
        key: "attributes",
        configurable: false,
        type: :list,
        required: false,
        item_label: "attribute",
        item: %{
          fields: [
            %{key: "name", type: :string, required: true, description: "The attribute's name."},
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
        configurable: false,
        type: :integer,
        required: false,
        range: @max_messages,
        description:
          "receive: the most messages one poll brings (default #{@default_max_messages})."
      },
      %{
        key: "wait_time_s",
        configurable: false,
        type: :integer,
        required: false,
        range: @wait_time_s,
        description:
          "receive: how long SQS waits for a message (default 20, cut to the time left)."
      },
      %{
        key: "visibility_timeout_s",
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
        description:
          "receive: a poll that brought no message: `return` (default) ends the pipeline with nothing, an empty run to a trigger; `continue` goes on with none."
      },
      %{
        key: "delete",
        configurable: false,
        type: :enum,
        required: false,
        values: @delete_modes,
        description:
          "receive: `manual` (default) leaves deleting to later steps, so a message whose work fails comes again; `immediate` deletes on arrival (at most once)."
      },
      %{
        key: "delay",
        configurable: false,
        type: :string,
        required: false,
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
