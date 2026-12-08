defmodule Alternera.Plugins.SqsEditorTest do
  # The editor's own storing of what is typed, without a LiveView around
  # it: `handle_event/3` on a bare socket, reading back its settings.
  use ExUnit.Case, async: true

  alias Alternera.Plugins.Sqs
  alias Alternera.Plugins.Sqs.Editor

  @prefix "p"
  @release %{
    "operation" => "release",
    "queue_url" => "https://sqs.eu-north-1.amazonaws.com/123456789012/orders",
    "receipt_handle" => "${input.item.receipt_handle}",
    "direction" => "request",
    "access_key_id" => "AKIDEXAMPLE",
    "secret_access_key" => "{{secret.AWS_SECRET}}",
    "proxy_user_id" => "0192f0c4-0000-7000-8000-000000000001"
  }

  defp socket(settings) do
    %Phoenix.LiveView.Socket{
      assigns: %{
        __changed__: %{},
        prefix: @prefix,
        settings: settings,
        notify: %Phoenix.LiveComponent.CID{cid: 1},
        node_key: "sqs-1"
      }
    }
  end

  defp type(settings, field, value) do
    name = "#{@prefix}-sqs-#{field}"

    {:noreply, socket} =
      Editor.handle_event("change", %{"_target" => [name], name => value}, socket(settings))

    socket.assigns.settings
  end

  # A number field `Default.field/1` draws: `<prefix>-f[key]`.
  defp schema_type(settings, key, value) do
    params = %{"_target" => ["#{@prefix}-f", key], "#{@prefix}-f" => %{key => value}}
    {:noreply, socket} = Editor.handle_event("change", params, socket(settings))
    socket.assigns.settings
  end

  describe "the send's Delay box" do
    test "stores delay_s as a whole number" do
      send = %{@release | "operation" => "send"} |> Map.delete("receipt_handle")
      settings = schema_type(send, "delay_s", " 30 ")
      assert settings["delay_s"] == 30
      refute Map.has_key?(settings, "delay_seconds")
      assert {:ok, %{delay_s: 30}} = Sqs.init(settings)
    end
  end

  describe "the Session token box" do
    test "stores the reference, and leaves it out when cleared" do
      settings = type(@release, "session-token", " {{secret.AWS_TOKEN}} ")
      assert settings["session_token"] == "{{secret.AWS_TOKEN}}"
      assert {:ok, %{session_token: "{{secret.AWS_TOKEN}}"}} = Sqs.init(settings)

      refute Map.has_key?(type(settings, "session-token", " "), "session_token")
    end

    test "survives a switch of operation" do
      settings = Map.put(@release, "session_token", "{{secret.AWS_TOKEN}}")

      {:noreply, socket} =
        Editor.handle_event("operation", %{"choice" => "counts"}, socket(settings))

      assert socket.assigns.settings["session_token"] == "{{secret.AWS_TOKEN}}"
    end
  end

  describe "a release's Visible again after box" do
    test "stores a whole number as visibility_timeout_s" do
      settings = type(@release, "release-after", " 45 ")
      assert settings["visibility_timeout_s"] == 45
      refute Map.has_key?(settings, "delay")
      assert {:ok, %{visibility_timeout_s: 45, delay: nil}} = Sqs.init(settings)
    end

    test "stores anything else as delay, and replaces the number" do
      settings =
        @release
        |> Map.put("visibility_timeout_s", 45)
        |> type("release-after", "${input.item.receive_count}0")

      assert settings["delay"] == "${input.item.receive_count}0"
      refute Map.has_key?(settings, "visibility_timeout_s")
      assert {:ok, %{delay: "${input.item.receive_count}0"}} = Sqs.init(settings)
    end

    test "a number replaces a delay, and clearing the box drops both" do
      with_delay = Map.put(@release, "delay", "${var.d}")

      settings = type(with_delay, "release-after", "045")
      assert settings["visibility_timeout_s"] == 45
      refute Map.has_key?(settings, "delay")

      cleared = type(with_delay, "release-after", "  ")
      refute Map.has_key?(cleared, "delay")
      refute Map.has_key?(cleared, "visibility_timeout_s")
      assert {:ok, %{visibility_timeout_s: 0, delay: nil}} = Sqs.init(cleared)
    end

    test "a value that is no whole number is a delay the step refuses" do
      settings = type(@release, "release-after", "1.5")
      assert settings["delay"] == "1.5"

      assert {:error, ["delay (Visible again after) is not a whole number" <> _]} =
               Sqs.init(settings)
    end
  end

  describe "a save's errors" do
    import Phoenix.LiveViewTest

    defp render_editor(settings) do
      render_component(Editor,
        id: "pipeline-step-editor-sqs-1",
        prefix: @prefix,
        node_key: "sqs-1",
        settings: settings,
        errors: elem(Sqs.init(settings), 1),
        setting_errors: Alternera.Plugin.Settings.errors(Sqs, settings),
        name_hints: %{},
        json_paths: %{},
        granted_proxy_users: [],
        steps_before: []
      )
    end

    test "show under the fields they are keyed at, the schema's number fields among them" do
      html =
        render_editor(
          %{
            @release
            | "operation" => "receive",
              "queue_url" => "orders",
              "proxy_user_id" => "nobody"
          }
          |> Map.delete("receipt_handle")
        )

      assert html =~ ~s(id="p-sqs-queue-url-error")
      assert html =~ "is not a queue URL"
      assert html =~ ~s(id="p-sqs-proxy-user-error")

      html =
        render_editor(
          @release
          |> Map.merge(%{"operation" => "receive", "max_messages" => 11})
          |> Map.delete("receipt_handle")
        )

      assert html =~ ~s(id="p-f-max_messages-error")
      assert html =~ "a whole number from 1 to 10"
    end

    test "a blank visibility timeout or delay is said to be the queue's" do
      receive_step = @release |> Map.put("operation", "receive") |> Map.delete("receipt_handle")
      assert render_editor(receive_step) =~ "A blank visibility timeout is the queue's own."

      send_step = @release |> Map.put("operation", "send") |> Map.delete("receipt_handle")
      assert render_editor(send_step) =~ "A blank delay is the queue's own."
    end
  end
end
