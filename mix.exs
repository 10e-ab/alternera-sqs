defmodule AlterneraPluginSqs.MixProject do
  use Mix.Project

  @version "0.9.1"
  @source_url "https://github.com/10e-ab/alternera-sqs"

  def project do
    [
      app: :alternera_plugin_sqs,
      version: @version,
      description:
        "The Amazon SQS step for Alternera pipelines: send, receive, delete and release messages in SQS's JSON protocol, signed with AWS Signature Version 4, and an SQS queue as a message source.",
      package: package(),
      docs: docs(),
      source_url: @source_url,
      elixir: "~> 1.19",
      # The LiveView compiler writes the editor's colocated hooks, if it ever
      # has any (`_build/<env>/phoenix-colocated/alternera_plugin_sqs/`),
      # which the proxy's `mix alternera.plugin_assets` imports into its bundle.
      compilers: [:phoenix_live_view] ++ Mix.compilers(),
      start_permanent: Mix.env() == :prod,
      deps: deps()
    ]
  end

  def application do
    [extra_applications: [:logger]]
  end

  defp deps do
    [
      # 0.10.1: a lenient load skips a row settings_opts/1 refuses.
      sdk(:alternera_plugin_sdk, "~> 0.10.1"),
      sdk(:alternera_plugin_editor, "~> 0.10.0"),
      {:jason, "~> 1.2"},
      {:ex_doc, "~> 0.34", only: :dev, runtime: false}
    ]
  end

  defp package do
    [
      licenses: ["Apache-2.0"],
      links: %{"GitHub" => @source_url, "Alternera" => "https://github.com/10e-ab/alternera"},
      # The user guide page and the assistant notes are read at compile time.
      files: ~w(lib docs/sqs.md docs/guide.md mix.exs README.md LICENSE NOTICE)
    ]
  end

  defp docs do
    [
      main: "readme",
      extras: ["README.md"],
      source_ref: "v#{@version}",
      source_url_pattern: "#{@source_url}/blob/v#{@version}/%{path}#L%{line}"
    ]
  end

  # The SDK's packages from Hex (their source is github.com/10e-ab/alternera-sdk),
  # or from a checkout of that repository when ALTERNERA_SDK_PATH names one,
  # while a contract and this code change together. Overridden only then: in a
  # checkout the SDK's packages name each other by path, and Hex refuses to
  # build a package with an overridden dependency.
  defp sdk(app, requirement) do
    case System.get_env("ALTERNERA_SDK_PATH") do
      unset when unset in [nil, ""] ->
        {app, requirement}

      checkout ->
        # Absolute only: Mix evaluates a package's mix.exs from that package's
        # directory, where a relative path names somewhere else.
        if Path.type(checkout) != :absolute,
          do: Mix.raise("ALTERNERA_SDK_PATH must be an absolute path, got: #{checkout}")

        {app, path: Path.join(checkout, Atom.to_string(app)), override: true}
    end
  end
end
