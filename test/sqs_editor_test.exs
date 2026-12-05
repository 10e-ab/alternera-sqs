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

      assert {:error, ["Amazon SQS: delay (Visible again after) is not a whole number" <> _]} =
               Sqs.init(settings)
    end
  end
end
