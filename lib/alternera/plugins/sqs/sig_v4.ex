defmodule Alternera.Plugins.Sqs.SigV4 do
  @moduledoc """
  AWS Signature Version 4 for one request, signed in the `Authorization`
  header (`AWS4-HMAC-SHA256`), for `Alternera.Plugins.Sqs`.

  It is generic over the method, path, query, headers, body, region and
  service: it signs exactly the headers it is given (each name lowercased,
  each value trimmed, inner runs of spaces folded to one), which must
  include `host` and `x-amz-date`. The path is signed as given, already
  URI-encoded once, as every service but S3 expects; the query is sorted by
  name and then value and each part encoded as RFC 3986 unreserved.

  The tests check it against the AWS SigV4 test suite's `get-vanilla`,
  `post-vanilla` and `get-vanilla-query` signatures, and against a request
  signed by an independent implementation.
  """

  @algorithm "AWS4-HMAC-SHA256"

  @typedoc "A request to sign: `path` encoded, `query` a list of `{name, value}`."
  @type request :: %{
          required(:method) => String.t(),
          required(:path) => String.t(),
          required(:query) => [{String.t(), String.t()}],
          required(:headers) => [{String.t(), String.t()}],
          required(:body) => iodata()
        }

  @typedoc "Who signs and for what: the key pair, the region and service, and the time."
  @type signer :: %{
          required(:access_key_id) => String.t(),
          required(:secret_access_key) => String.t(),
          required(:region) => String.t(),
          required(:service) => String.t(),
          required(:amz_date) => String.t()
        }

  @doc """
  The `Authorization` header's value for `request`, signed by `signer`.
  `request`'s headers must hold the `x-amz-date` that `signer.amz_date`
  names.
  """
  @spec authorization(request(), signer()) :: String.t()
  def authorization(request, signer) do
    {signed_headers, canonical} = canonical_request(request)
    signature = signature(string_to_sign(canonical, signer), signer)

    "#{@algorithm} Credential=#{signer.access_key_id}/#{scope(signer)}, " <>
      "SignedHeaders=#{signed_headers}, Signature=#{signature}"
  end

  @doc """
  The canonical request, as `{signed_headers, text}`: the method, path,
  canonical query, the headers as `name:value` lines, the signed header
  names joined by `;`, and the hex SHA-256 of the body.
  """
  @spec canonical_request(request()) :: {String.t(), String.t()}
  def canonical_request(request) do
    headers =
      request.headers
      |> Enum.map(fn {name, value} -> {String.downcase(name), fold(value)} end)
      |> Enum.group_by(&elem(&1, 0), &elem(&1, 1))
      |> Enum.map(fn {name, values} -> {name, Enum.join(values, ",")} end)
      |> Enum.sort()

    signed_headers = Enum.map_join(headers, ";", &elem(&1, 0))

    text =
      Enum.join(
        [
          request.method,
          request.path,
          canonical_query(request.query),
          Enum.map_join(headers, "", fn {name, value} -> "#{name}:#{value}\n" end),
          signed_headers,
          hex_sha256(request.body)
        ],
        "\n"
      )

    {signed_headers, text}
  end

  @doc "The string to sign for a canonical request."
  @spec string_to_sign(String.t(), signer()) :: String.t()
  def string_to_sign(canonical, signer),
    do: Enum.join([@algorithm, signer.amz_date, scope(signer), hex_sha256(canonical)], "\n")

  @doc "The credential scope: `<date>/<region>/<service>/aws4_request`."
  @spec scope(signer()) :: String.t()
  def scope(signer),
    do: "#{date(signer.amz_date)}/#{signer.region}/#{signer.service}/aws4_request"

  @doc "The time as SigV4 writes it, `YYYYMMDDTHHMMSSZ`, in UTC."
  @spec amz_date(DateTime.t()) :: String.t()
  def amz_date(%DateTime{} = time) do
    time
    |> DateTime.shift_zone!("Etc/UTC")
    |> DateTime.truncate(:second)
    |> Calendar.strftime("%Y%m%dT%H%M%SZ")
  end

  defp signature(string_to_sign, signer) do
    ("AWS4" <> signer.secret_access_key)
    |> hmac(date(signer.amz_date))
    |> hmac(signer.region)
    |> hmac(signer.service)
    |> hmac("aws4_request")
    |> hmac(string_to_sign)
    |> Base.encode16(case: :lower)
  end

  defp canonical_query(query) do
    query
    |> Enum.map(fn {name, value} -> {encode(name), encode(value)} end)
    |> Enum.sort()
    |> Enum.map_join("&", fn {name, value} -> "#{name}=#{value}" end)
  end

  defp encode(text), do: URI.encode(to_string(text), &URI.char_unreserved?/1)

  defp fold(value), do: value |> to_string() |> String.split() |> Enum.join(" ")

  defp date(<<date::binary-8, "T", _rest::binary>>), do: date

  defp hmac(key, data), do: :crypto.mac(:hmac, :sha256, key, data)

  defp hex_sha256(data), do: :crypto.hash(:sha256, data) |> Base.encode16(case: :lower)
end
