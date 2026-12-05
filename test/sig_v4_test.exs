defmodule Alternera.Plugins.Sqs.SigV4Test do
  @moduledoc """
  The signer against the AWS SigV4 test suite (`get-vanilla`,
  `post-vanilla`, `get-vanilla-query`: its example key pair, 2015-08-30
  12:36:00 UTC, `us-east-1`, the service `service`), and an SQS JSON call
  signed by an independent implementation (Python's `hmac` and `hashlib`).
  """
  use ExUnit.Case, async: true

  alias Alternera.Plugins.Sqs.SigV4

  @suite %{
    access_key_id: "AKIDEXAMPLE",
    secret_access_key: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
    region: "us-east-1",
    service: "service",
    amz_date: "20150830T123600Z"
  }

  @suite_headers [{"Host", "example.amazonaws.com"}, {"X-Amz-Date", "20150830T123600Z"}]

  defp suite(method, query \\ []),
    do: %{method: method, path: "/", query: query, headers: @suite_headers, body: ""}

  test "get-vanilla" do
    assert SigV4.authorization(suite("GET"), @suite) ==
             "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, " <>
               "SignedHeaders=host;x-amz-date, " <>
               "Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31"
  end

  test "post-vanilla" do
    assert SigV4.authorization(suite("POST"), @suite) =~
             "Signature=5da7c1a2acd57cee7505fc6676e4e544621c30862966e37dddb68e92efbe5d6b"
  end

  test "get-vanilla-query, its parameters sorted" do
    request = suite("GET", [{"Param2", "value2"}, {"Param1", "value1"}])

    assert SigV4.authorization(request, @suite) =~
             "Signature=b97d918cfa904a5beff61c982a1b6f458b799221646efd99d3219ec94cdf2500"
  end

  test "the canonical request lowercases, folds and sorts the headers" do
    request = %{
      suite("GET")
      | headers: [{"X-Amz-Date", "20150830T123600Z"}, {"My-Header", "  a   b "}, {"Host", "h"}]
    }

    {signed, text} = SigV4.canonical_request(request)
    assert signed == "host;my-header;x-amz-date"
    assert text =~ "host:h\nmy-header:a b\nx-amz-date:20150830T123600Z\n\n"
  end

  test "an SQS JSON call as an independent implementation signs it" do
    body =
      ~s({"QueueUrl":"https://sqs.eu-north-1.amazonaws.com/123456789012/orders","MessageBody":"hi"})

    request = %{
      method: "POST",
      path: "/",
      query: [],
      headers: [
        {"content-type", "application/x-amz-json-1.0"},
        {"host", "sqs.eu-north-1.amazonaws.com"},
        {"x-amz-date", "20261114T101500Z"},
        {"x-amz-target", "AmazonSQS.SendMessage"}
      ],
      body: body
    }

    signer = %{@suite | region: "eu-north-1", service: "sqs", amz_date: "20261114T101500Z"}

    assert SigV4.authorization(request, signer) ==
             "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20261114/eu-north-1/sqs/aws4_request, " <>
               "SignedHeaders=content-type;host;x-amz-date;x-amz-target, " <>
               "Signature=d6dcdef8ad14bc3ffbca1a247e4baad592b1e70d218d025eb46f34d32b60d1ca"
  end

  test "amz_date/1 writes UTC to the second" do
    assert SigV4.amz_date(~U[2026-11-14 10:15:00.123Z]) == "20261114T101500Z"
  end
end
