An sqs step does one "operation": send, receive, delete, release or
counts, against
an Amazon SQS queue (or any service that speaks SQS's JSON protocol).
"queue_url" is the queue's URL (https://sqs.<region>.amazonaws.com/<account>/<queue>).
The calls are signed with AWS Signature Version 4: "access_key_id" (often a
{{VAR}}) and "secret_access_key", which is exactly one tenant secret
reference, "{{secret.AWS_SECRET_ACCESS_KEY}}", never the key itself;
temporary credentials (STS, an assumed role) add "session_token", one
secret reference too ("{{secret.AWS_SESSION_TOKEN}}").
"region" is taken from an AWS queue URL's host when left out and is needed
for any other URL. These are usually set once by a configuration step's
plugins key (plugins: {sqs: {...}}). "proxy_user_id" is a granted proxy
user: the calls go out as that user.

send sends "source" (the side's body when left out) as one message, with
"attributes" ([{name, value}], String attributes, at most 10), optional
"message_group_id" and "deduplication_id" (FIFO queues) and
"delay_s" (0 to 900); outputs message_id and status.

receive long-polls ("wait_time_s" 0 to 20, default 20, "max_messages" 1 to
10, optional "visibility_timeout_s") and outputs "messages" (each
{message_id, receipt_handle, body, json when the body is JSON, attributes,
system_attributes, receive_count}), "message" (the first) and "count". A
queue consumer is best a source trigger ("source": "sqs",
"source_settings" {queue_url, region, access_key_id, secret_access_key,
session_token}):
it runs the pipeline once per message (body as the request body, the
rest as json input "message") and deletes
it on a 2xx; that pipeline has no sqs step. Done by hand, a consumer is a
pipeline run by a continuous pipeline trigger: a receive step, a for_each over {in: steps, id: <receive id>, output:
messages} whose inline steps do the work and end with an sqs delete step
(receipt_handle "${input.item.receipt_handle}"). An empty poll ends the
pipeline with nothing ("when_empty": "return", the default), which the
trigger counts as an empty run; "continue" goes on with count 0.
"delete": "immediate" deletes on arrival instead (at most once; the step goes on with the messages SQS deleted and fails only when it refused all). A message
that is not deleted is delivered again when its visibility timeout runs
out; release ("visibility_timeout_s", default 0, or "delay", a template
resolving to the seconds, e.g. "${input.item.receive_count}0") makes it
visible again sooner. The trigger's timeout must cover the wait time plus the work.

counts reads the queue's approximate "waiting", "in_flight" and "delayed"
(integers; one SQS leaves out is not written).
Targets name only the operation's own outputs.
