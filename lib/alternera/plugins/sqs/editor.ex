defmodule Alternera.Plugins.Sqs.Editor do
  @moduledoc """
  Editor for an SQS step's settings (`Alternera.Plugins.Sqs`), on the
  editor contract (`Alternera.Plugin.Editor`):

    * **Operation**, a segmented Send / Receive / Delete / Release.
      Switching drops the settings of the other operations, so the save
      never sees a key the new one does not take; Delete and Release start
      with the receipt handle of a For each's item
      (`${input.item.receipt_handle}`).
    * **Queue URL** and **Proxy user** (`granted_proxy_users`).
    * **Region**, **Access key id** and **Secret access key**: blank
      leaves them to a Configuration step (`Editor.ByMatch`); the secret is
      a `{{secret.NAME}}` reference, typed as it is, with no template
      suggestions.
    * Send: **Body** (`source`, `Editor.LocationPicker`, the side's body by
      default), **Message group id**, **Deduplication id**, **Delay** and
      **Attributes** rows.
    * Receive: **Batch size**, **Wait time**, **Visibility timeout**,
      **When no message comes** and **Delete**, with a note that a consume
      trigger reads a queue without a receive step.
    * Delete and Release: **Receipt handle**; Release also **Visible
      again after**.
    * **To** (`targets`), the `TargetList` of the plugin's outputs.

  A text field is stored trimmed and left out when blank, a number as an
  integer when it is one and as typed otherwise, so the save refuses it by
  name (`Plugin.Editor.put_text/3`, `put_number/3`). The settings go to the
  pipeline editor with `Plugin.Editor.notify_step_settings_changed/2`.
  """
  use Phoenix.LiveComponent
  require Logger

  import Alternera.Plugin.Editor
  import Alternera.Plugin.Editor.SuggestInput, only: [suggest_input: 1]

  alias Alternera.Plugin.Editor.ByMatch
  alias Alternera.Plugin.Editor.LocationPicker
  alias Alternera.Plugin.Editor.TargetList
  alias Alternera.Plugin.Editor.TemplateSuggestions
  alias Alternera.Plugins.Sqs

  @input_class "alternera-input-sm w-full font-mono"
  @row_input_class "alternera-input-sm w-full"
  @select_class "alternera-input-sm"

  @operations [
    {"send", "Send"},
    {"receive", "Receive"},
    {"delete", "Delete"},
    {"release", "Release"},
    {"counts", "Counts"}
  ]

  # The text and number fields, by the input's suffix: the setting and how
  # it is stored.
  @fields %{
    "queue-url" => {"queue_url", :text},
    "region" => {"region", :text},
    "access-key-id" => {"access_key_id", :text},
    "secret-access-key" => {"secret_access_key", :text},
    "message-group-id" => {"message_group_id", :text},
    "deduplication-id" => {"deduplication_id", :text},
    "delay-seconds" => {"delay_seconds", :number},
    "max-messages" => {"max_messages", :number},
    "wait-time-s" => {"wait_time_s", :number},
    "visibility-timeout-s" => {"visibility_timeout_s", :number},
    "receipt-handle" => {"receipt_handle", :text},
    "release-after" => {"delay", :seconds}
  }

  @common ~w(direction queue_url region access_key_id secret_access_key proxy_user_id targets)
  @item_receipt_handle "${input.item.receipt_handle}"

  @impl true
  def update(assigns, socket) do
    {:ok,
     socket
     |> assign(assigns)
     |> assign_new(:errors, fn -> [] end)
     |> assign_new(:configured, fn -> %{} end)
     |> assign_new(:read_only, fn -> false end)
     |> assign_new(:json_paths, fn -> %{} end)
     |> assign_new(:name_hints, fn -> %{} end)
     |> assign_new(:steps_before, fn -> [] end)
     |> assign_new(:granted_proxy_users, fn -> [] end)
     |> assign(:prefix, assigns[:prefix] || socket.assigns[:prefix])}
  end

  @impl true
  def handle_event(event, params, %{assigns: %{read_only: true}} = socket) do
    Logger.warning(
      "Sqs.Editor #{event} refused: the pipeline editor is read-only (#{inspect(Map.keys(params))})"
    )

    {:noreply, socket}
  end

  def handle_event("operation", %{"choice" => operation}, socket) do
    settings = settings(socket.assigns.settings)

    if operation in Sqs.operations() do
      put_settings(socket, switch(settings, operation))
    else
      Logger.warning("Sqs.Editor ignored operation #{inspect(operation)}")
      {:noreply, socket}
    end
  end

  # A segmented choice that leaves its default out of the settings.
  def handle_event("choose", %{"field" => field, "choice" => value}, socket)
      when field in ["when_empty", "delete"] do
    settings = settings(socket.assigns.settings)

    if value == Sqs.defaults()[field],
      do: put_settings(socket, Map.delete(settings, field)),
      else: put_settings(socket, Map.put(settings, field, value))
  end

  def handle_event("change", %{"_target" => [name]} = params, socket)
      when is_map_key(params, name) do
    %{prefix: prefix, settings: raw} = socket.assigns
    settings = settings(raw)
    value = Map.fetch!(params, name)

    case field(name, prefix) do
      {:field, {key, :text}} when is_binary(value) ->
        put_settings(socket, put_text(settings, key, value))

      {:field, {key, :number}} when is_binary(value) ->
        put_settings(socket, put_number(settings, key, value))

      {:field, {_key, :seconds}} when is_binary(value) ->
        put_settings(socket, put_release_after(settings, value))

      {:proxy_user, _} when is_binary(value) ->
        put_settings(socket, put_text(settings, "proxy_user_id", value))

      {:attribute, row, part} when is_binary(value) ->
        put_settings(socket, put_attribute(settings, row, part, value))

      _other ->
        Logger.warning("Sqs.Editor ignored a change of #{name}")
        {:noreply, socket}
    end
  end

  def handle_event("location", params, socket) do
    %{prefix: prefix, settings: raw} = socket.assigns
    settings = settings(raw)

    case LocationPicker.changed(params, prefix, settings, side(settings)) do
      {:ok, settings} ->
        put_settings(socket, settings)

      :error ->
        Logger.warning("Sqs.Editor ignored a location change: #{inspect(Map.keys(params))}")
        {:noreply, socket}
    end
  end

  def handle_event("add_attribute", _params, socket) do
    settings = settings(socket.assigns.settings)
    rows = Map.get(settings, "attributes", []) ++ [%{"name" => "", "value" => ""}]
    put_settings(socket, Map.put(settings, "attributes", rows))
  end

  def handle_event("remove_attribute", %{"row" => row}, socket) do
    settings = settings(socket.assigns.settings)
    rows = Map.get(settings, "attributes", [])

    case Integer.parse(to_string(row)) do
      {at, ""} when at >= 0 and at < length(rows) ->
        put_settings(socket, put_attributes(settings, List.delete_at(rows, at)))

      _other ->
        Logger.warning("Sqs.Editor ignored remove_attribute #{inspect(row)}")
        {:noreply, socket}
    end
  end

  def handle_event("targets", params, socket) do
    %{prefix: prefix, settings: raw} = socket.assigns
    settings = settings(raw)

    case TargetList.changed(params, prefix, rows(settings), side(settings), outputs(settings)) do
      {:ok, rows} ->
        put_settings(socket, put_rows(settings, rows))

      :error ->
        Logger.warning("Sqs.Editor ignored a To row change: #{inspect(Map.keys(params))}")
        {:noreply, socket}
    end
  end

  def handle_event("add_target", _params, socket) do
    settings = settings(socket.assigns.settings)
    put_settings(socket, put_rows(settings, TargetList.add(rows(settings), outputs(settings))))
  end

  def handle_event("remove_target", %{"row" => row}, socket) do
    settings = settings(socket.assigns.settings)

    case TargetList.remove(rows(settings), row) do
      {:ok, rows} ->
        put_settings(socket, put_rows(settings, rows))

      :error ->
        Logger.warning("Sqs.Editor ignored remove_target #{inspect(row)}")
        {:noreply, socket}
    end
  end

  def handle_event(event, params, socket) do
    Logger.warning("Sqs.Editor ignored #{event}: #{inspect(Map.keys(params))}")
    {:noreply, socket}
  end

  # What an input's name says it edits.
  defp field(name, prefix) do
    case String.replace_prefix(name, prefix <> "-sqs-", "") do
      "proxy-user" ->
        {:proxy_user, nil}

      "attribute-" <> rest ->
        with [row, part] when part in ["name", "value"] <- String.split(rest, "-", parts: 2),
             {at, ""} <- Integer.parse(row) do
          {:attribute, at, part}
        else
          _other -> :unknown
        end

      suffix ->
        case Map.fetch(@fields, suffix) do
          {:ok, field} -> {:field, field}
          :error -> :unknown
        end
    end
  end

  # The settings of `operation`: the common ones kept, the others' dropped.
  # A delete or release names the message a For each hands it. A receive's
  # visibility timeout and a release's mean different things, so neither
  # carries over to the other.
  defp switch(settings, operation) do
    from = operation(settings)

    settings
    |> Map.take(@common ++ Sqs.operation_keys(operation))
    |> then(&if(from == operation, do: &1, else: Map.delete(&1, "visibility_timeout_s")))
    |> Map.put("operation", operation)
    |> keep_rows(operation)
    |> then(fn switched ->
      if operation in ["delete", "release"],
        do: Map.put_new(switched, "receipt_handle", @item_receipt_handle),
        else: switched
    end)
  end

  # The To rows of an output `operation` produces; the others would be
  # refused on save (`Sqs.init/1`).
  defp keep_rows(%{"targets" => rows} = settings, operation) when is_list(rows) do
    names = MapSet.new(Sqs.operation_outputs(operation), & &1.name)
    kept = Enum.filter(rows, &(is_map(&1) and MapSet.member?(names, &1["output"])))
    Map.put(settings, "targets", kept)
  end

  defp keep_rows(settings, _operation), do: settings

  # A release's one "Visible again after" box: a whole number is stored
  # as `visibility_timeout_s`, anything else (a template) as `delay`, so
  # the step never carries both.
  defp put_release_after(settings, value) do
    settings = Map.drop(settings, ["visibility_timeout_s", "delay"])

    case String.trim(value) do
      "" ->
        settings

      trimmed ->
        if Regex.match?(~r/\A\d+\z/, trimmed),
          do: put_number(settings, "visibility_timeout_s", trimmed),
          else: Map.put(settings, "delay", trimmed)
    end
  end

  defp put_attribute(settings, row, part, value) do
    rows = Map.get(settings, "attributes", [])

    if row < length(rows),
      do: Map.put(settings, "attributes", List.update_at(rows, row, &Map.put(&1, part, value))),
      else: settings
  end

  defp put_attributes(settings, []), do: Map.delete(settings, "attributes")
  defp put_attributes(settings, rows), do: Map.put(settings, "attributes", rows)

  # The pipeline editor hears of a change only when the settings changed.
  defp put_settings(socket, settings) do
    if settings == settings(socket.assigns.settings) do
      {:noreply, socket}
    else
      notify_step_settings_changed(socket.assigns, settings)
      {:noreply, assign(socket, :settings, settings)}
    end
  end

  defp settings(settings) when is_map(settings),
    do: Map.new(settings, fn {key, value} -> {to_string(key), value} end)

  defp settings(_settings), do: %{}

  defp rows(settings), do: TargetList.rows(settings, outputs(settings))

  # The outputs the step's operation produces: the To rows offer only
  # these (`Sqs.operation_outputs/1`).
  defp outputs(settings), do: Sqs.operation_outputs(operation(settings))

  defp put_rows(settings, []), do: Map.delete(settings, "targets")
  defp put_rows(settings, rows), do: Map.put(settings, "targets", rows)

  defp side(%{"direction" => "response"}), do: "response"
  defp side(%{"direction" => "answer"}), do: "answer"
  defp side(_settings), do: "request"

  defp operation(%{"operation" => operation}) when is_binary(operation), do: operation
  defp operation(_settings), do: "send"

  defp text(nil), do: ""
  defp text(value) when is_binary(value), do: value
  defp text(value), do: to_string(value)

  defp proxy_user_options(users, selected) do
    options = Enum.map(users || [], &{&1.display_name, to_string(&1.id)})

    # A stored user no longer granted stays shown, so the save names it.
    if is_binary(selected) and selected != "" and
         not Enum.any?(options, &(elem(&1, 1) == selected)),
       do: options ++ [{"#{selected} (not granted)", selected}],
       else: options
  end

  defp number_placeholder(key), do: key |> then(&Sqs.defaults()[&1]) |> text()

  defp range(key), do: Sqs.range(key)

  @impl true
  def render(assigns) do
    # The From Configuration fields' context (`ByMatch.context/3`).
    assigns =
      assign(assigns, :by_match, ByMatch.context(Sqs, assigns[:configured], assigns[:settings]))

    settings = settings(assigns.settings)
    operation = operation(settings)

    assigns =
      assign(assigns,
        values: settings,
        operation: operation,
        operations: @operations,
        side: side(settings),
        rows: rows(settings),
        outputs: outputs(settings),
        attributes: Map.get(settings, "attributes", []),
        when_empty: Map.get(settings, "when_empty", "return"),
        delete: Map.get(settings, "delete", "manual"),
        proxy_users:
          proxy_user_options(assigns.granted_proxy_users, Map.get(settings, "proxy_user_id")),
        templates: TemplateSuggestions.for_step(assigns),
        location_hints:
          LocationPicker.hints(assigns.name_hints || %{}, assigns.json_paths || %{}),
        input_class: @input_class,
        row_input_class: @row_input_class,
        select_class: @select_class
      )

    ~H"""
    <div id={@id} data-step-editor="sqs" class="group/code">
      <.section_toggle id={@id} editing={assigns[:editing_in]}>Configuration</.section_toggle>
      <div id={"#{@id}-content"} class="mt-2 space-y-3 group-data-[collapsed]/code:hidden">
        <div id={"#{@prefix}-sqs-operation"}>
          <span
            id={"#{@prefix}-sqs-operation-label"}
            class="block text-xs font-medium text-gray-700 dark:text-gray-300"
          >
            Operation
          </span>
          <div
            class="alternera-segmented mt-1"
            role="radiogroup"
            aria-labelledby={"#{@prefix}-sqs-operation-label"}
          >
            <button
              :for={{value, label} <- @operations}
              type="button"
              id={"#{@prefix}-sqs-operation-#{value}"}
              role="radio"
              aria-checked={to_string(@operation == value)}
              phx-click="operation"
              phx-value-choice={value}
              phx-target={@myself}
              disabled={@read_only}
              class="alternera-segment px-3"
            >
              {label}
            </button>
          </div>
          <p
            id={"#{@prefix}-sqs-operation-help"}
            class="mt-1 text-xs text-gray-500 dark:text-gray-300"
          >
            {operation_help(@operation)}
          </p>
        </div>

        <.callout
          :if={@operation == "receive"}
          kind={:info}
          size={:sm}
          id={"#{@prefix}-sqs-trigger-note"}
        >
          <:title>Run it from a trigger</:title>
          A source trigger (Pipelines → Triggers, a Source trigger, source Amazon SQS) reads this queue itself: it runs a pipeline once per message and deletes each one the pipeline answers with a 2xx, so the pipeline needs no receive step. A receive step suits a pipeline a continuous trigger runs, with a For each over its messages that does the work and deletes each one; give that trigger a timeout longer than the wait time plus the work.
        </.callout>

        <.text_field
          prefix={@prefix}
          field="queue-url"
          label="Queue URL"
          value={@values["queue_url"]}
          placeholder="https://sqs.eu-north-1.amazonaws.com/123456789012/orders"
          suggestions={@templates}
          read_only={@read_only}
          target={@myself}
        />

        <div class="grid grid-cols-1 md:grid-cols-3 gap-3">
          <.text_field
            prefix={@prefix}
            field="region"
            label="Region"
            value={@values["region"]}
            {ByMatch.field(@by_match, "region", example: "from the queue URL")}
            suggestions={nil}
            read_only={@read_only}
            target={@myself}
          />
          <.text_field
            prefix={@prefix}
            field="access-key-id"
            label="Access key id"
            value={@values["access_key_id"]}
            {ByMatch.field(@by_match, "access_key_id", example: "{{AWS_ACCESS_KEY_ID}}")}
            suggestions={nil}
            read_only={@read_only}
            target={@myself}
          />
          <div>
            <label
              for={"#{@prefix}-sqs-secret-access-key"}
              class="block text-xs font-medium text-gray-700 dark:text-gray-300"
            >
              Secret access key
            </label>
            <input
              type="text"
              id={"#{@prefix}-sqs-secret-access-key"}
              name={"#{@prefix}-sqs-secret-access-key"}
              value={text(@values["secret_access_key"])}
              {ByMatch.field(@by_match, "secret_access_key", example: "{{secret.AWS_SECRET_ACCESS_KEY}}")}
              spellcheck="false"
              autocomplete="off"
              phx-change="change"
              phx-debounce="300"
              phx-target={@myself}
              disabled={@read_only}
              class={[@input_class, "mt-1"]}
            />
          </div>
        </div>
        <p id={"#{@prefix}-sqs-credentials-help"} class="text-xs text-gray-500 dark:text-gray-300">
          The calls are signed with this key pair (AWS Signature Version 4). The secret is one tenant secret reference, {"{{secret.NAME}}"}: the step reads it to sign and never sends it.
        </p>
        <ByMatch.note
          id={"#{@prefix}-sqs-credentials-note"}
          plugin={Sqs}
          key="access_key_id"
          value={@values["access_key_id"]}
        />

        <div>
          <label
            for={"#{@prefix}-sqs-proxy-user"}
            class="block text-xs font-medium text-gray-700 dark:text-gray-300"
          >
            Proxy user
          </label>
          <select
            id={"#{@prefix}-sqs-proxy-user"}
            name={"#{@prefix}-sqs-proxy-user"}
            phx-change="change"
            phx-target={@myself}
            disabled={@read_only}
            class={[@select_class, "mt-1 w-full"]}
          >
            <option value="">Choose a proxy user...</option>
            {Phoenix.HTML.Form.options_for_select(@proxy_users, @values["proxy_user_id"])}
          </select>
          <p
            id={"#{@prefix}-sqs-proxy-user-help"}
            class="mt-1 text-xs text-gray-500 dark:text-gray-300"
          >
            The calls go out as this user. A forward pipeline of the user that changes their headers or body breaks the signature.
          </p>
          <p
            :if={@granted_proxy_users == []}
            id={"#{@prefix}-sqs-no-proxy-users"}
            role="note"
            class="mt-1 text-xs text-amber-700 dark:text-amber-300"
          >
            No proxy user may be acted as yet: a tenant admin grants "Pipelines may act as this user" on a proxy user (Tenant → Proxy users).
          </p>
        </div>

        <div :if={@operation == "send"} id={"#{@prefix}-sqs-send"} class="space-y-3">
          <LocationPicker.grid id={"#{@prefix}-locations"}>
            <LocationPicker.picker
              prefix={@prefix}
              role="source"
              label="Body"
              error={LocationPicker.error_for(@errors, "source")}
              side={@side}
              settings={@values}
              hints={@location_hints}
              target={@myself}
              input_class={@row_input_class}
              steps_before={@steps_before}
            />
          </LocationPicker.grid>
          <div class="grid grid-cols-1 md:grid-cols-3 gap-3">
            <.text_field
              prefix={@prefix}
              field="message-group-id"
              label="Message group id"
              value={@values["message_group_id"]}
              placeholder="none (FIFO queues)"
              suggestions={@templates}
              read_only={@read_only}
              target={@myself}
            />
            <.text_field
              prefix={@prefix}
              field="deduplication-id"
              label="Deduplication id"
              value={@values["deduplication_id"]}
              placeholder="none (FIFO queues)"
              suggestions={@templates}
              read_only={@read_only}
              target={@myself}
            />
            <.number_field
              prefix={@prefix}
              field="delay-seconds"
              key="delay_seconds"
              label="Delay (s)"
              value={@values["delay_seconds"]}
              placeholder="the queue's"
              read_only={@read_only}
              target={@myself}
            />
          </div>
          <div id={"#{@prefix}-sqs-attributes"}>
            <div class="flex items-center justify-between">
              <span class="text-xs font-medium text-gray-700 dark:text-gray-300">Attributes</span>
              <button
                type="button"
                id={"#{@prefix}-sqs-add-attribute"}
                phx-click="add_attribute"
                phx-target={@myself}
                disabled={@read_only}
                class="alternera-btn alternera-btn-outline alternera-btn-xs"
              >
                <.icon name="hero-plus" class="h-3 w-3" /> Add attribute
              </button>
            </div>
            <p :if={@attributes == []} class="mt-1 text-xs text-gray-500 dark:text-gray-300">
              None. Each is sent as a String message attribute; SQS takes at most ten.
            </p>
            <div
              :for={{attribute, row} <- Enum.with_index(@attributes)}
              id={"#{@prefix}-sqs-attribute-#{row}"}
              class="mt-1 flex items-center gap-2"
            >
              <input
                type="text"
                id={"#{@prefix}-sqs-attribute-#{row}-name"}
                name={"#{@prefix}-sqs-attribute-#{row}-name"}
                value={text(attribute["name"])}
                placeholder="Name"
                aria-label={"Attribute #{row + 1} name"}
                phx-change="change"
                phx-debounce="300"
                phx-target={@myself}
                disabled={@read_only}
                class={[@row_input_class, "font-mono flex-1 min-w-0"]}
              />
              <.suggest_input
                id={"#{@prefix}-sqs-attribute-#{row}-value"}
                name={"#{@prefix}-sqs-attribute-#{row}-value"}
                value={text(attribute["value"])}
                mode="template"
                suggestions={@templates}
                placeholder="Value"
                aria-label={"Attribute #{row + 1} value"}
                phx-change="change"
                phx-debounce="300"
                phx-target={@myself}
                disabled={@read_only}
                class={[@row_input_class, "font-mono"]}
                wrapper_class="flex-1 min-w-0"
              />
              <button
                type="button"
                id={"#{@prefix}-sqs-attribute-#{row}-remove"}
                phx-click="remove_attribute"
                phx-value-row={row}
                phx-target={@myself}
                disabled={@read_only}
                aria-label={"Remove attribute #{row + 1}"}
                class="alternera-icon-btn"
              >
                <.icon name="hero-trash" class="h-3 w-3" />
              </button>
            </div>
          </div>
        </div>

        <div :if={@operation == "receive"} id={"#{@prefix}-sqs-receive"} class="space-y-3">
          <div class="grid grid-cols-1 md:grid-cols-3 gap-3">
            <.number_field
              prefix={@prefix}
              field="max-messages"
              key="max_messages"
              label="Batch size"
              value={@values["max_messages"]}
              placeholder={number_placeholder("max_messages")}
              read_only={@read_only}
              target={@myself}
            />
            <.number_field
              prefix={@prefix}
              field="wait-time-s"
              key="wait_time_s"
              label="Wait time (s)"
              value={@values["wait_time_s"]}
              placeholder={number_placeholder("wait_time_s")}
              read_only={@read_only}
              target={@myself}
            />
            <.number_field
              prefix={@prefix}
              field="visibility-timeout-s"
              key="visibility_timeout_s"
              label="Visibility timeout (s)"
              value={@values["visibility_timeout_s"]}
              placeholder="the queue's"
              read_only={@read_only}
              target={@myself}
            />
          </div>
          <.choice
            prefix={@prefix}
            field="when_empty"
            label="When no message comes"
            value={@when_empty}
            choices={[{"return", "End the run"}, {"continue", "Go on"}]}
            help={
              if(@when_empty == "return",
                do: "The pipeline ends with nothing: a trigger counts the run as empty.",
                else: "The steps after it run with no messages (Count 0)."
              )
            }
            read_only={@read_only}
            target={@myself}
          />
          <.choice
            prefix={@prefix}
            field="delete"
            label="Delete"
            value={@delete}
            choices={[{"manual", "With a Delete step"}, {"immediate", "On arrival"}]}
            help={
              if(@delete == "manual",
                do:
                  "A Delete step deletes each message once its work is done; one that is not deleted is delivered again when its visibility timeout runs out.",
                else:
                  "Every message is deleted as it arrives: one whose work fails is lost (at most once)."
              )
            }
            read_only={@read_only}
            target={@myself}
          />
        </div>

        <div
          :if={@operation in ["delete", "release"]}
          id={"#{@prefix}-sqs-settle"}
          class="grid grid-cols-1 md:grid-cols-3 gap-3"
        >
          <.text_field
            prefix={@prefix}
            field="receipt-handle"
            label="Receipt handle"
            value={@values["receipt_handle"]}
            placeholder="${input.item.receipt_handle}"
            suggestions={@templates}
            read_only={@read_only}
            target={@myself}
            class="md:col-span-2"
          />
          <%!-- A whole number or a template, `put_release_after/2` --%>
          <.text_field
            :if={@operation == "release"}
            prefix={@prefix}
            field="release-after"
            label="Visible again after (s)"
            value={@values["delay"] || @values["visibility_timeout_s"]}
            placeholder="0"
            suggestions={@templates}
            read_only={@read_only}
            target={@myself}
          />
        </div>

        <TargetList.list
          prefix={@prefix}
          rows={@rows}
          outputs={@outputs}
          side={@side}
          errors={@errors}
          hints={@location_hints}
          target={@myself}
          input_class={@row_input_class}
          select_class={@select_class}
        />
      </div>
    </div>
    """
  end

  defp operation_help("send"), do: "Sends the body as one message to the queue."

  defp operation_help("receive"),
    do:
      "Waits for messages on the queue and hides them from other consumers; its Messages output holds them."

  defp operation_help("delete"), do: "Deletes a received message from the queue."

  defp operation_help("release"),
    do: "Makes a received message visible again, so the queue delivers it again."

  defp operation_help("counts"),
    do: "Reads how many messages wait, are in flight or are delayed; write them with To rows."

  attr(:prefix, :string, required: true)
  attr(:field, :string, required: true)
  attr(:label, :string, required: true)
  attr(:value, :any, required: true)
  attr(:placeholder, :string, default: nil)

  attr(:title, :string,
    default: nil,
    doc: "the hover of a From Configuration field (`ByMatch.title/3`)"
  )

  attr(:suggestions, :any, required: true)
  attr(:read_only, :boolean, required: true)
  attr(:target, :any, required: true)
  attr(:class, :string, default: nil)

  defp text_field(assigns) do
    ~H"""
    <div class={@class}>
      <label
        for={"#{@prefix}-sqs-#{@field}"}
        class="block text-xs font-medium text-gray-700 dark:text-gray-300"
      >
        {@label}
      </label>
      <.suggest_input
        id={"#{@prefix}-sqs-#{@field}"}
        name={"#{@prefix}-sqs-#{@field}"}
        value={text(@value)}
        mode="template"
        suggestions={@suggestions}
        placeholder={@placeholder}
        title={@title}
        spellcheck="false"
        phx-change="change"
        phx-debounce="300"
        phx-target={@target}
        disabled={@read_only}
        class="alternera-input-sm w-full font-mono"
        wrapper_class="mt-1"
      />
    </div>
    """
  end

  attr(:prefix, :string, required: true)
  attr(:field, :string, required: true)
  attr(:key, :string, required: true)
  attr(:label, :string, required: true)
  attr(:value, :any, required: true)
  attr(:placeholder, :string, default: nil)
  attr(:read_only, :boolean, required: true)
  attr(:target, :any, required: true)

  defp number_field(assigns) do
    {min, max} = range(assigns.key)
    assigns = assign(assigns, min: min, max: max)

    ~H"""
    <div>
      <label
        for={"#{@prefix}-sqs-#{@field}"}
        class="block text-xs font-medium text-gray-700 dark:text-gray-300"
      >
        {@label}
      </label>
      <input
        type="number"
        id={"#{@prefix}-sqs-#{@field}"}
        name={"#{@prefix}-sqs-#{@field}"}
        value={text(@value)}
        placeholder={@placeholder}
        min={@min}
        max={@max}
        autocomplete="off"
        phx-change="change"
        phx-debounce="300"
        phx-target={@target}
        disabled={@read_only}
        class="alternera-input-sm mt-1 w-full"
      />
    </div>
    """
  end

  attr(:prefix, :string, required: true)
  attr(:field, :string, required: true)
  attr(:label, :string, required: true)
  attr(:value, :string, required: true)
  attr(:choices, :list, required: true)
  attr(:help, :string, required: true)
  attr(:read_only, :boolean, required: true)
  attr(:target, :any, required: true)

  defp choice(assigns) do
    ~H"""
    <div id={"#{@prefix}-sqs-#{@field}"}>
      <span
        id={"#{@prefix}-sqs-#{@field}-label"}
        class="block text-xs font-medium text-gray-700 dark:text-gray-300"
      >
        {@label}
      </span>
      <div
        class="alternera-segmented mt-1"
        role="radiogroup"
        aria-labelledby={"#{@prefix}-sqs-#{@field}-label"}
      >
        <button
          :for={{value, label} <- @choices}
          type="button"
          id={"#{@prefix}-sqs-#{@field}-#{value}"}
          role="radio"
          aria-checked={to_string(@value == value)}
          phx-click="choose"
          phx-value-field={@field}
          phx-value-choice={value}
          phx-target={@target}
          disabled={@read_only}
          class="alternera-segment px-3"
        >
          {label}
        </button>
      </div>
      <p class="mt-1 text-xs text-gray-500 dark:text-gray-300">{@help}</p>
    </div>
    """
  end
end
