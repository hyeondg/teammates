//! ACP v2 permission messages. The host retains grant checks, deadlines and cancellation.
use agent_client_protocol::v2::schema::{
    self, RequestPermissionRequest, RequestPermissionResponse, SessionId,
};

use crate::Call;

const ALLOW: &str = "allow-once";
const DENY: &str = "reject-once";

pub fn request(session: &SessionId, call: &Call, path: &str) -> RequestPermissionRequest {
    let title = format!("Allow {} on {path}?", call.name);
    let tool = schema::ToolCallUpdate::new(schema::ToolCallId::new(protocol::new_acp_prompt_id()))
        .title(title.clone())
        .status(schema::ToolCallStatus::Pending)
        .raw_input(call.arguments.clone());
    RequestPermissionRequest::new(
        session.clone(),
        title,
        vec![
            schema::PermissionOption::new(
                ALLOW,
                "Allow once",
                schema::PermissionOptionKind::AllowOnce,
            ),
            schema::PermissionOption::new(DENY, "Deny", schema::PermissionOptionKind::RejectOnce),
        ],
    )
    .subject(schema::RequestPermissionSubject::from(
        schema::ToolCallPermissionSubject::new(tool),
    ))
}

pub fn allowed(response: &RequestPermissionResponse) -> bool {
    matches!(&response.outcome, schema::RequestPermissionOutcome::Selected(option) if option.option_id.0.as_ref() == ALLOW)
}

pub fn cancelled() -> RequestPermissionResponse {
    RequestPermissionResponse::new(schema::CancelledPermissionOutcome::new().into())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn only_the_offered_allow_option_permits_a_call() {
        let call = Call {
            call_id: "provider-id".into(),
            name: "read_file".into(),
            arguments: json!({"file":"file.rs"}),
        };
        let session = SessionId::new("opaque/session");
        let prompt = request(&session, &call, "file.rs");
        assert_eq!(prompt.session_id, session);
        assert!(matches!(
            prompt.subject,
            Some(schema::RequestPermissionSubject::ToolCall(_))
        ));
        assert!(!allowed(&cancelled()));
        for id in [ALLOW, DENY, "other"] {
            let response =
                RequestPermissionResponse::new(schema::RequestPermissionOutcome::Selected(
                    schema::SelectedPermissionOutcome::new(id),
                ));
            assert_eq!(allowed(&response), id == ALLOW);
        }
    }
}
