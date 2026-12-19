# language_model

The [client interface](src/language_model.rs) performs one streaming model
request. The [agent](../agent/README.md#native-execution) owns scheduling,
conversation history, permissions and tool execution.

```mermaid
classDiagram
    LanguageModelClient <|.. RigLanguageModel
    RigLanguageModel --> Transport
    RigLanguageModel ..> CompletionEvent
    class LanguageModelClient {
        <<interface>>
        stream_completion()
    }
    class CompletionEvent {
        <<enumeration>>
        Text
        Reasoning
        Arguments
        Finished
    }
```

The native provider must implement streaming Chat Completions over
server-sent events. The [transport](src/transport.rs) sends one POST with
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
