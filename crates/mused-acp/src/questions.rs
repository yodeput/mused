//! Choices Muse offers in a reply, asked as questions in the client.

use async_trait::async_trait;
use mused_core::media::{render_plain_text_choices, ChoiceQuestion};
use serde_json::{json, Map, Value};

use crate::protocol::{CreateElicitationParams, CreateElicitationResult, JsonRpcError};

/// Async transport abstraction for sending `elicitation/create` to an ACP client.
#[async_trait]
pub trait ElicitationRequester: Send + Sync {
    /// Ask the user and wait for the answer, however long it takes.
    async fn create_elicitation(
        &self,
        params: CreateElicitationParams,
    ) -> Result<CreateElicitationResult, JsonRpcError>;
}

fn field_name(questions: &[ChoiceQuestion], idx: usize) -> String {
    if questions.len() == 1 {
        "choice".to_string()
    } else {
        format!("choice_{}", idx + 1)
    }
}

/// The form for `questions`. Every question has a second field for an answer in the user's own
/// words, so no field is required.
pub fn question_form(session_id: &str, questions: &[ChoiceQuestion]) -> CreateElicitationParams {
    let mut fields = Map::new();
    for (idx, question) in questions.iter().enumerate() {
        let name = field_name(questions, idx);
        let options: Vec<Value> = question
            .options
            .iter()
            .map(|label| json!({ "const": label, "title": label }))
            .collect();
        let mut field = json!({ "type": "string", "title": "Choice", "oneOf": options });
        if questions.len() > 1 {
            field["title"] = json!(format!("Choice {}", idx + 1));
            field["description"] = json!(question.text);
        }
        fields.insert(
            format!("{name}_other"),
            json!({ "type": "string", "title": "Other" }),
        );
        fields.insert(name, field);
    }
    let message = match questions {
        [question] => question.text.clone(),
        _ => format!("Muse has {} questions.", questions.len()),
    };
    CreateElicitationParams {
        session_id: session_id.to_string(),
        mode: "form".to_string(),
        message,
        requested_schema: json!({ "type": "object", "properties": fields }),
    }
}

/// The user's answer as the next message to Muse, or `None` without an answer.
pub fn answer_message(
    questions: &[ChoiceQuestion],
    reply: &CreateElicitationResult,
) -> Option<String> {
    if reply.action != "accept" {
        return None;
    }
    let content = reply.content.as_ref()?;
    let answers: Vec<String> = questions
        .iter()
        .enumerate()
        .filter_map(|(idx, question)| {
            let name = field_name(questions, idx);
            let parts: Vec<&str> = [name.clone(), format!("{name}_other")]
                .iter()
                .filter_map(|field| content.get(field)?.as_str())
                .map(str::trim)
                .filter(|part| !part.is_empty())
                .collect();
            let answer = parts.join("\n");
            match questions {
                _ if answer.is_empty() => None,
                [_] => Some(answer),
                _ => Some(format!("{}\n{answer}", question.text)),
            }
        })
        .collect();
    (!answers.is_empty()).then(|| answers.join("\n\n"))
}

/// The questions as text, for when they were not answered.
pub fn questions_as_text(questions: &[ChoiceQuestion]) -> String {
    match questions {
        [question] => render_plain_text_choices(&question.options),
        _ => questions
            .iter()
            .map(|q| format!("{}\n\n{}", q.text, render_plain_text_choices(&q.options)))
            .collect::<Vec<_>>()
            .join("\n\n"),
    }
}
