defmodule Pipelines.MixProject do
  use Mix.Project

  def project do
    [
      app: :pipelines,
      version: "0.1.0",
      build_path: "../../_build",
      config_path: "../../config/config.exs",
      deps_path: "../../deps",
      lockfile: "../../mix.lock",
      elixir: "~> 1.20",
      start_permanent: Mix.env() == :prod,
      deps: deps()
    ]
  end

  # Run "mix help compile.app" to learn about applications.
  def application do
    [
      extra_applications: [:logger],
      mod: {Pipelines.Application, []}
    ]
  end

  # Run "mix help deps" to learn about dependencies.
  defp deps do
    [
      {:broadway, "~> 1.0"},
      {:jason, "~> 1.4"},
      {:httpoison, "~> 2.0"},
      {:observability, in_umbrella: true}
    ]
  end
end
