---
title: Amazon SQS
section: Pipeline plugins
order: 27
summary: Pipeline plugin that sends messages to Amazon SQS queues, and receives, deletes and releases them, and reads a queue's message counts; also the message source of a source trigger.
verified: "0.1.0"
---

An **Amazon SQS** step talks to an SQS queue, or to any service that
speaks SQS's JSON protocol, such as a local emulator for development. One
step does one **Operation**:

| Operation | What it does |
|-----------|--------------|
| **Send** (`send`) | Sends one message to the queue. |
| **Receive** (`receive`) | Waits for messages on the queue (a long poll) and hides them from other consumers. |
| **Delete** (`delete`) | Deletes a received message from the queue. |
| **Release** (`release`) | Makes a received message visible again, so the queue delivers it again. |
| **Counts** (`counts`) | Reads the queue's attributes and how many messages it holds. |

Sending fits anywhere in a pipeline, on traffic or in a called pipeline.
To consume a queue, a [source trigger](#as-a-triggers-source) reads
it and runs a pipeline once per message, with no SQS step in it; a
receive step in a pipeline that a [pipeline trigger](pipeline-triggers.md)
runs over and over does the same by hand, as the
[queue consumer](#consuming-a-queue) below shows. Add a step from
[**Pipelines**](app:/pipelines).

## The queue and its credentials

Every step names the **Queue URL** (`queue_url`), such as
`https://sqs.eu-north-1.amazonaws.com/123456789012/orders`, and signs its
calls with an access key (AWS Signature Version 4):

- **Access key id** (`access_key_id`), the key's id, often a
  [tenant variable](pipelines.md#tenant-variables-and-secrets),
  `{{AWS_ACCESS_KEY_ID}}`;
- **Secret access key** (`secret_access_key`), exactly one tenant secret
  reference, `{{secret.AWS_SECRET_ACCESS_KEY}}`, never the key itself. The
  step reads the secret to sign each call and never sends it;
- **Session token** (`session_token`), only for temporary credentials,
  such as those of an assumed IAM role or AWS STS: exactly one tenant
  secret reference, `{{secret.AWS_SESSION_TOKEN}}`. The step sends it in
  the `X-Amz-Security-Token` header and signs it with the call. Leave it
  empty for an IAM user's long-term access key;
- **Region** (`region`), such as `eu-north-1`. An AWS queue URL names its
  region in its host, so it is needed only for a queue at another URL.

The key belongs to an IAM user or role allowed the SQS actions the steps
use: `sqs:SendMessage`, `sqs:ReceiveMessage`, `sqs:DeleteMessage`,
`sqs:ChangeMessageVisibility` and, for **Counts**, `sqs:GetQueueAttributes`.
The credentials and the region are usually the same for every step, so a
[Configuration step](pipelines.md#plugin-settings) sets them once
(**Add plugin** → Amazon SQS), and a step that leaves them empty takes
them from it. Temporary credentials expire: whatever renews them must
update the tenant secrets (and the access key id's variable), which the
next call reads. The queue URL, the receipt handle, the FIFO ids and
the attributes' values take `${…}` templates, never a secret: they go
into the message, which the queue keeps and hands to every consumer.

The calls go out as the **Proxy user** (`proxy_user_id`): one of the
tenant's, active, with **Pipelines may act as this user** granted, as for
a [Request](plugin-request.md#the-call-goes-through-the-forward-side)
step. Each call is an exchange of its own, recorded under the step's
exchange, its `Authorization` header shown as `[REDACTED]`; a session
token's `X-Amz-Security-Token` header is recorded as sent. Its JSON body
is recorded as sent, the message body of a send or the messages a
receive brought included; only a credential field (such as `password`
or `access_token`) is masked, and the tenant's own
[redaction](recording.md#redaction) applies on top. The signature
covers the call's `Content-Type`, `Host`, `X-Amz-Date` and
`X-Amz-Target` headers and its body, so a forward pipeline of that proxy
user that changes any of them makes SQS refuse the call with `403`, as
does a message body that holds a secret reference.

## Sending

A send sends **Body** (`source`) as the message: the request's body in
Before or an Implementation, the response's in After, or any place of the
exchange. A value that is not text (a variable holding an object) is sent
as JSON.

| Field | Setting | |
|-------|---------|-|
| **Message group id** | `message_group_id` | The group a FIFO queue keeps in order; a FIFO queue needs one. |
| **Deduplication id** | `deduplication_id` | The id a FIFO queue drops a second message by, within five minutes. Left out, a queue with content-based deduplication uses the body's hash. |
| **Delay (s)** | `delay_s` | How long the queue holds the message before delivering it, up to 900; the queue's own delay when left out. A FIFO queue (its name ends in `.fifo`) takes a delay only as its own setting, so a step that sets one for it fails. |
| **Attributes** | `attributes` | Name and value pairs sent with the message as String attributes, at most 10; a value is a template, and an attribute whose value resolves to nothing is left out. |

```yaml
- plugin: sqs
  configuration:
    operation: send
    queue_url: https://sqs.eu-north-1.amazonaws.com/123456789012/orders
    proxy_user_id: "0192f0c4-…"
    attributes:
      - name: source
        value: ${path.shop}
    targets:
      - output: message_id
        to:
          in: vars
          name: order_message
```

The step's **Message id** output is the id SQS gave the message.

SQS takes a message of up to 1 MiB (1,048,576 bytes), or less when the
queue sets a smaller **Maximum message size**. A larger one is not sent:
the step fails `http_status` with SQS's `MessageTooLong`.

## Consuming a queue

A receive asks the queue for up to **Batch size** (`max_messages`, 1 to
10, default 1) messages and waits up to **Wait time** (`wait_time_s`, up
to 20, default 20) for the first one. The queue hides each message it
hands out for its visibility timeout, or **Visibility timeout**
(`visibility_timeout_s`, up to 43200) when the step sets one: no other
consumer gets it until it is deleted, or until the timeout runs out, when
the queue delivers it again. Pick a timeout that covers the work on a
batch.

Its outputs:

| Output | What it is |
|--------|------------|
| Messages (`messages`, the default) | The list of messages, each `{"message_id", "receipt_handle", "body", "json", "attributes", "system_attributes", "receive_count"}`; `json` is the body read as JSON, present only when the body is a JSON object or array |
| First message (`message`) | The first of them |
| Count (`count`) | How many came |
| Status (`status`) | The status SQS answered with |

`attributes` holds the message attributes by name, each its value, and
`system_attributes` what SQS keeps of the message, such as
`SentTimestamp`; `receive_count` is how many times it has been received.

**When no message comes** (`when_empty`) is **End the run** (`return`,
the default): the pipeline ends with nothing, which a trigger counts as
an empty run. **Go on** (`continue`) runs the next steps with no messages.

**Delete** (`delete`) is **With a Delete step** (`manual`, the default):
later steps delete each message once its work is done, and one whose work
failed is delivered again. **On arrival** (`immediate`) deletes every
message as it arrives, before any work, so a message whose work fails is
lost. A message counts as deleted only when SQS's answer says so. When
SQS refuses some of the deletes, or its answer leaves some out, the step
goes on with the messages it deleted, and the others stay hidden until
their visibility timeout runs out, when the queue delivers them again.
When it deletes none, or the delete call fails, the step fails.

The pipeline that consumes runs from a **Continuous** trigger on the
[**Triggers**](app:/pipelines?pipelines_tab=triggers) tab, whose next
run starts as soon as the last one ends:

```yaml
name: orders consumer
before:
  - id: aws
    plugin: configuration
    configuration:
      plugins:
        sqs:
          access_key_id: "{{AWS_ACCESS_KEY_ID}}"
          secret_access_key: "{{secret.AWS_SECRET_ACCESS_KEY}}"
  - id: poll
    plugin: sqs
    configuration:
      operation: receive
      queue_url: https://sqs.eu-north-1.amazonaws.com/123456789012/orders
      proxy_user_id: "0192f0c4-…"
      max_messages: 5
  - id: each
    type: for_each
    configuration:
      each:
        in: steps
        id: poll
        output: messages
      on_item_error: collect
    steps:
      - id: deliver
        plugin: request
        configuration:
          method: POST
          url: https://erp.example.com/orders
          proxy_user_id: "0192f0c4-…"
          source:
            in: input
            name: item
            path: json
      - id: done
        plugin: sqs
        configuration:
          operation: delete
          queue_url: https://sqs.eu-north-1.amazonaws.com/123456789012/orders
          proxy_user_id: "0192f0c4-…"
          receipt_handle: ${input.item.receipt_handle}
```

Each message goes to the For each's steps, and the Delete step runs only
when the work before it did not fail. A failed message stays hidden until
its visibility timeout runs out, then the queue delivers it again, and its
**receive_count** grows; the queue's own redrive policy decides when it
goes to a dead-letter queue. **On item error** `collect` keeps one bad
message from failing the run for the others. To hand a message back at
once instead, catch the failure with a
[Try](pipelines.md#choice-and-try) and **Release** it there.

Set the trigger's **Timeout** above the wait time plus the work on a
batch, and turn **Record runs** off once the consumer works: an idle
consumer polls thousands of times a day. The wait is shortened to the
step's own time left less a second and a half, in whole seconds, so a
short timeout never cuts a poll off; under a **Timeout** of about three
seconds the wait is 0 and each poll comes back at once, which a
continuous trigger then repeats once a second.

## As a trigger's source

A [source trigger](pipeline-triggers.md#source-triggers) can read an SQS
queue itself: its source is `sqs`, and its source settings are the
queue's and the credentials':

| Setting | |
|---|---|
| `queue_url` | The queue's URL, or a tenant variable that holds it. |
| `region` | Needed unless an AWS queue URL's host names it. |
| `access_key_id` | Often `{{AWS_ACCESS_KEY_ID}}`. |
| `secret_access_key` | One tenant secret reference, `{{secret.AWS_SECRET_ACCESS_KEY}}`. |
| `session_token` | For temporary credentials only, one tenant secret reference, `{{secret.AWS_SESSION_TOKEN}}`. |

No Configuration step runs for a source, so each is set here. A
tenant variable it names that the tenant does not have stops the trigger
from opening the source, rather than be sent as its text. The secret
and the session token are read again for every call, so renewed ones
take at once; the access key id is read when the trigger opens the
source, so credentials whose key id changes take when the trigger is
saved again, or paused and resumed. The calls
go out as the trigger's proxy user. A poll asks for at most ten
messages, waits up to 20 seconds for the first (less where the
trigger's **Long poll wait** says, in whole seconds), and hides each for the
trigger's hold. SQS keeps a message hidden for at most 12 hours, more
than any trigger's hold: the longest is 2 hours 30 minutes 30 seconds (a
15-minute timeout for each of ten messages, and 30 seconds to settle).
How many a poll asks for and how long the hold is are in
[Polls, holds and pauses](pipeline-triggers.md#polls-holds-and-pauses). It runs the
pipeline once per message, then deletes a message the pipeline answered
with a 2xx, and makes any other visible again after its retry time,
where the queue's own redrive policy moves one that keeps coming back to
a dead-letter queue.

The pipeline gets each message's body as its request body, and the rest
of the message as its input `message`. SQS's largest message, 1 MiB, is
as large as the tenant's **Body inspection cap (bytes)** unless that was
changed, so a step that reads the body takes it. A body over the cap is
refused by the first step that reads it, a 413, and the message is
rejected; raise the pipeline's **Body limit** to read larger ones, as for
any request. The parsed `json` in `message` is left out (null) when it
would not fit the cap as an input; the body is still there. The request
is typed `application/json` when the body is a JSON object or array,
`text/plain` when it is other text, and `application/octet-stream`
otherwise. With **Record runs** on, each run is recorded with the
message's body, as a proxied request is, under the tenant's recording and
redaction settings.

The trigger's calls to SQS count towards its proxy user's
[usage plan](usage-plans.md), at the forward door, as the runs do: an idle
consumer's long polls are three a minute, about 4,320 a day, and each
message adds its run and its delete. Give the proxy user no plan, or one
whose quota and rate leave room for them: a poll the plan refuses counts
as a failed poll, and the consumer backs off.

These calls are not recorded unless the trigger's **Record the source's
calls** says so
([Seeing the source's calls](pipeline-triggers.md#seeing-the-sources-calls)).
At **Polls with messages** a `ReceiveMessage` that SQS answered with no
message is left out, and every other call is recorded: receives that
brought messages, `DeleteMessageBatch` and `ChangeMessageVisibilityBatch`.
At **Every call** the empty polls are recorded too. A recorded call is
masked as a step's is ([The queue and its credentials](#the-queue-and-its-credentials)):
its `Authorization` header and any credential field; the messages a
receive brought are recorded as SQS sent them.

## Deleting and releasing

A **Delete** or **Release** step names the message by its **Receipt
handle** (`receipt_handle`), which a For each over a receive's messages
reads as `${input.item.receipt_handle}`; the editor fills that in. A
delete removes the message. A release sets its visibility timeout to
**Visible again after** (`visibility_timeout_s`, default 0), so the queue
delivers it again that many seconds later. The field also takes a
template, such as `${input.item.receive_count}0` to wait longer each
time a message comes back; a template is stored as `delay` in place of
`visibility_timeout_s`, and must resolve to a whole number of seconds
from 0 to 43200, or the step fails with `invalid_config`.

A receipt handle is good only until the message's visibility timeout
runs out; after that SQS refuses a release with `400`, and the step
fails with `http_status`.

## Reading the counts

A **Counts** step (`counts`) asks SQS for the queue's message counts
and gives, as outputs to write with **To** rows:

| Output | What it is |
|--------|------------|
| `waiting` | Messages that wait to be received (`ApproximateNumberOfMessages`). |
| `in_flight` | Messages received and not yet deleted or visible again (`ApproximateNumberOfMessagesNotVisible`). |
| `delayed` | Messages sent with a delay that has not run out (`ApproximateNumberOfMessagesDelayed`). |
| `status` | The HTTP status of the answer. |

The counts are whole numbers. A count the queue's answer leaves out is
not written, so a variable a row writes it to keeps any value it had
before. SQS counts approximately: a count may lag a send or a delete by
a few seconds. The step takes no other settings, and reading the counts
changes nothing on the queue.

## Errors

| Type | When |
|------|------|
| `auth_failed` | The secret access key's or the session token's secret could not be read, such as a name the tenant has no secret for. |
| `http_status` | SQS answered outside 2xx; the message carries SQS's error code and its words, such as `QueueDoesNotExist` or `SignatureDoesNotMatch`, and the error the status. |
| `sqs_failure` | SQS refused to delete every one of an immediate receive's messages. |
| `invalid_response` | The answer is not the JSON it should be, a receive's holds an entry that is not a message with an id and a receipt handle, an immediate receive's delete answer names none of its messages deleted, or a counts answer carries no `Attributes`. |
| `invalid_source` | A send's body has no value or is not text. |
| `invalid_config` | The queue URL is not one, the region is not set and the URL names none, the access key id or the receipt handle resolves to nothing, a release's delay resolves to no whole number of seconds in range, or a send sets a delay for a FIFO queue. |
| `response_too_large` | A receive's answer was larger than the 16 MiB the step reads: ten of SQS's largest messages can be. Lower **Batch size** (`max_messages`). |
| `connection`, `timeout`, `tls`, … | The call failed as a [Request](plugin-request.md#statuses-errors-and-retries) step's does. |

A step whose access key id or secret access key is set neither by the
step nor by a Configuration step does not run, and fails with
`not_configured`.

## In the preview

The step reaches outside the proxy. In the pipeline editor's preview it
sends nothing, reads no secret and says which call it would make;
**Play** runs it for real once and keeps its result for later previews.
Playing a receive hides the messages it receives, and playing a delete
deletes one.
