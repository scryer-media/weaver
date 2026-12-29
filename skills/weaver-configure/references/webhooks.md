# Webhooks

A webhook sends an HTTP request to one address each time an event it was
chosen for happens. The events are those scripts can run on.

## What it holds

| Field | Meaning |
|---|---|
| `events` | One or more of those `WebhookOptions` lists |
| `method` | `POST`, `PUT`, or `GET`, which sends no body |
| `address` | An http or https address. Past its host it may be a template |
| `route` | Which saved route it leaves on: `OUTBOUND`, `CROSS_SEED_SEARCH`, or `RSS_FEED` with a `feedId`. While that one is down it waits; it takes no other. `WebhookOptions` lists none of a part this build leaves out |
| `contentType` | What the body template writes: `JSON`, `FORM` or `TEXT` |
| `bodyTemplate` | The body; null sends every fact of the event as JSON |
| `headers` | Added to each request, as written but for `{secret:NAME}`. None may be empty |
| `username`, `password` | HTTP Basic |
| `signingSecret` | Signs each message. A key of 16 to 512 bytes in base64, standard alphabet, padded or not, with or without `whsec_` ahead of it |

Requests follow the Standard Webhooks convention. Every one has `webhook-id`,
the same on each try of one delivery, by which a receiver that gets one twice
can tell, and `webhook-timestamp`, the time of this try in seconds since 1970.
With a signing secret it also has `webhook-signature`: `v1,` and the base64
HMAC-SHA256, under the key, of the id, a full stop, the timestamp, a full stop
and the body.

## Templates

A fact goes in braces, and a brace that is meant as one is doubled:
`{{"text":"{name} is {status}"}}`. A value is written as the field needs it:
escaped for a JSON string, percent-encoded in a form or an address.

- `{job_id:06}` pads a number with zeros.
- `{name|truncate:80}` cuts it, `{name|space:.}` puts a full stop for spaces.
- Of a list, `{tags|limit:3|join:, }`; `{files|json_list}` is a JSON array.
- `{?message: Cause: {message}}` is there only when `message` has a value.

A fact the event does not have is empty. Check every template with
`PreviewWebhookTemplate`, once for each event, before saving it.

`CROSS_SEED_ADDED` has the facts of the torrent added, and
`CROSS_SEED_FAILED` none of a job but the info hash. Both have
`source_job_id` (the job whose files it is of, empty when there is none),
`source_kind` (`torrent`, `usenet`), `origin` (`operator`, `feed`, `search`,
`announce`) and `outcome` (`added`, `added_partly`, `added_waiting`, or why it
failed, such as `not_proven`).

## Named secrets

`{secret:NAME}` in the address past its host, in the body or in a header's
value stands for the value of the named secret `NAME`, letter case ignored. It
is escaped as a fact is, as it stands in a header, and takes no filter.
`passwordSecretId` and `signingSecretId` link one whole, by its id, as the
password or the signing secret; left out, `password` and `signingSecret` say
what becomes of what is stored. What is read back holds names, never values,
and so does a preview. A webhook follows a secret that is renamed or given
another value, and a secret it links cannot be deleted.

Names and ids are in `ListSecrets`, and `CreateSecret` keeps a new one (both
`weaver-migrate`). In a browser, linking a secret the webhook does not link yet,
or changing the scheme, host or port of a webhook that links any, needs a
recent password check (`REAUTH_REQUIRED`). An app linked with OAuth may do
neither (`FORBIDDEN`). Search sources and RSS feeds go by the same rule.

## Add, edit, test

1. Read `WebhookOptions`, and `Webhooks` for those there are.
2. To edit, read `WebhookSettings` to a private file and build the input from
   it. Its address may hold a token, so never print it:

   ```sh
   jq '{id: .data.webhook.id, input: (.data.webhook
     | {name, enabled, events, method, address, contentType, bodyTemplate, username,
        route: (.route | with_entries(select(.value != null))),
        headers: [.headers[] | {name}]})}' webhook.json > vars.json
   ```

3. Put a secret in with `scripts/add-secret.sh`: `address`, `password`,
   `signingSecret`, or `header:<Name>` for a header's value. For a new
   signing secret, `NewWebhookSecret` makes one and keeps nothing; its answer
   is a secret, so it goes to a private file and is never printed:

   ```sh
   umask 077
   sh "$G" "$S"/operations/NewWebhookSecret.graphql > secret.json
   jq -r .data.newWebhookSecret secret.json > secret.txt
   sh "$S"/scripts/add-secret.sh vars.json signingSecret vars.json --file secret.txt
   ```

   The receiver needs the same secret: tell the operator which file holds it.
4. Show the change with `scripts/show-change.sh`, naming the host, the events
   and the route, and wait for a yes. Then `AddWebhook` or `UpdateWebhook`.
5. `TestWebhook` with one of its events, after a yes naming the host.
   `outcome` is `DELIVERED`, or `FAILED` with a `cause`
   (`refusal-codes.md`, "Webhooks").

## Deliveries

`WebhookDeliveries` lists what is owed and the latest 200 that ended. Each
webhook gets its deliveries in order, and one that fails holds up no other
webhook. A 2xx answer is a delivery. A network failure, a 429 or a 5xx is
tried again after 10 seconds, 1, 5 and 15 minutes, or later when the receiver
says so, five times in all; any other answer fails at once. A route that is
closed or down uses up no try; a receiver an open route cannot reach does.

| `outcome` | Meaning |
|---|---|
| `WAITING` | Not sent yet |
| `WAITING_FOR_ROUTE` | Its route is down |
| `RETRYING` | A try failed and another is due |
| `DELIVERED`, `FAILED` | It ended |
| `DROPPED` | 1,000 were owed already, so it was not sent |

What is owed for 24 hours fails. Turning a webhook off drops what it is owed;
removing one also removes the record.
