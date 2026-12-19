# language_model

The [client interface](src/language_model.rs) performs one streaming model
request. The [agent](../agent/README.md#native-execution) owns scheduling,
conversation history, permissions and tool execution.

## Native model configuration

Each native profile embeds one [LanguageModelConfig](src/language_model_config.rs)
in `backend.model`. Only `provider` and `model` are required inside this object.
The registry rejects the former string form and unknown fields. For example,
this backend uses a local Ollama server with its OpenAI-compatible codec.

```json
{
  "kind": "native",
  "instructions": "Review the assigned edit.",
  "model": {
    "provider": "ollama/openai",
    "model": "qwen3:8b"
  }
}
```

| Rig selection | Default credential | Request format |
| --- | --- | --- |
| `openai` | `OPENAI_API_KEY` | Rig routing at the default host, Chat Completions for a custom URL |
| `anthropic` | `ANTHROPIC_API_KEY` | Messages |
| `gcp.gemini` | `GEMINI_API_KEY` | GenerateContent |
| `ollama/openai` | Anonymous | Chat Completions |

Use a registered Rig selection with a streaming completion preset. If a
vendor supports multiple formats, specify the format explicitly, as in
`ollama/openai`. Unknown, ambiguous, catalog-only and short-lived login
selections fail validation. Azure requires a custom endpoint and an API key.
Validation cannot establish whether the remote model supports a given option.

- `api_key_env` names an environment variable. When specified, it must supply
  a nonblank key at inference time, with no fallback. Otherwise an authenticated
  preset uses Rig's default key variables in order and local optional-auth
  presets remain anonymous. Never embed a secret in the profile.
- `base_url` overrides the preset endpoint. Authenticated overrides require
  an explicit `api_key_env`. Endpoint environment overrides are ignored.
  Use HTTPS or HTTP with a literal loopback IP. User information, queries and
  fragments are rejected. Built-in localhost defaults use 127.0.0.1.
- `max_tokens` is a positive output limit. `temperature` must be finite and
  nonnegative. Both apply to every model round. Omit either to leave it to
  Rig and the provider. Teammates no longer supplies a fixed 8192-token limit.

## Execution invariants

```mermaid
classDiagram
    LanguageModelConfig ..> RigProvider : resolves
    LanguageModelClient <|-- LanguageModelProvider
    LanguageModelProvider <|.. RigProvider
    LanguageModelProvider <|.. FakeProvider
    LanguageModelProvider --> LanguageModel : offers
    RigProvider --> Transport
    LanguageModelClient ..> LanguageModelCompletionEvent : streams
    class LanguageModel {
        id
        provider_id
    }
    class LanguageModelClient {
        <<interface>>
        stream_completion(model, request)
    }
    class LanguageModelProvider {
        <<interface>>
        id()
        default_model()
        provided_models()
    }
    class LanguageModelCompletionEvent {
        <<enumeration>>
        Text
        Reasoning
        Arguments
        Finished
    }
```

The headless interfaces follow [Zed's model, client and provider separation](https://github.com/zed-industries/zed/blob/main/crates/language_model/src/language_model.rs).
Teammates polls the stream on the active Tokio turn. The provider needs no GPUI
application context, settings view or UI executor.

- `LanguageModel` describes a model by its ID and canonical Rig provider ID.
  It contains no client, credentials or conversation state.
- `LanguageModelProvider` extends `LanguageModelClient`. A resolved profile
  offers exactly its configured model as the default. The [Rig provider](src/rig_provider.rs)
  rejects a different provider or model and any request-level model override
  before opening a stream. Each profile keeps its own endpoint and credentials.
- `LanguageModelRequest` uses Rig's completion request representation. The
  [test provider](src/fake_provider.rs) applies the same selection checks
  and records requests for the execution-loop tests.

Validation and replay require no credentials. Availability checks local key
presence without a network probe. Live resolution builds a Rig completion
model with catalog facts and the shared transport. The agent requires a
provider call ID before executing a tool. Models that omit IDs cannot use
tools through this adapter.

The [transport](src/transport.rs) sends one POST with
redirects and retries disabled. Non-success statuses fail the request.
Unary and multipart requests are disabled. Dropping the stream releases
local work. It cannot revoke a request already accepted by the provider.

Text, reasoning and argument fragments are provisional. Only a complete
response can supply tool calls. The adapter finishes the provider stream
once, preserving call IDs, metadata, usage and finish reason. The agent
checks those fields and acknowledges the response before tool execution.

Only this crate imports `rig-core`. It supplies the provider codec, message
and request types, schema generation and stream folding. Its mandatory
`rig-http` dependency defines the transport interface. The [dependency
test](../teammates/tests/dependencies.rs) checks production and test edges.
The scripted model is enabled only through the `test-utils` feature.
