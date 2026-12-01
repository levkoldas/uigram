use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use uigram::{
    engine::Engine,
    event::{Envelope, Event, EventId},
    form::{Answer, Field, FieldType, Form, Next},
    model::{BotId, Content, MessageId, Peer, Scope, UserId},
    simulation::SimulatedTransport,
    store::MemoryStore,
    text::Text,
    workflow::{Command, Driver, StartOptions, StartPolicy, Status, WorkflowConfig},
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let transport = Arc::new(SimulatedTransport::default());
    let engine = Engine::new(Arc::new(MemoryStore::default()), transport.clone());
    let driver = Driver::new(engine, WorkflowConfig::default())?;
    let form = Form::new(
        "profile".into(),
        "name".into(),
        vec![
            Field {
                id: "name".into(),
                prompt: Text::plain("What is your name?"),
                kind: FieldType::Text {
                    min_chars: 1,
                    max_chars: 50,
                    trim: true,
                },
                next: Next::Field("age".into()),
            },
            Field {
                id: "age".into(),
                prompt: Text::plain("How old are you?"),
                kind: FieldType::Integer { min: 1, max: 130 },
                next: Next::Finish,
            },
        ],
        Text::plain("Profile saved."),
    )?;
    let scope = Scope::private(BotId(1), UserId(42));
    let event = |id: &str, message: i32, text: &str| Envelope {
        message_metadata: None,
        id: EventId(id.into()),
        scope: scope.clone(),
        actor: Some(UserId(42)),
        actor_language_code: None,
        received_at_ms: 0,
        event: Event::Message {
            id: MessageId(message),
            sender: Some(Peer::User(42)),
            text: text.into(),
            entities: None,
            edited: false,
            outgoing: false,
        },
        raw: None,
    };
    let cancel = CancellationToken::new();
    let read_prompt = || -> Result<_, Box<dyn std::error::Error>> {
        transport
            .inspect_messages(&scope, |messages| match messages {
                [message] => match &message.message.content {
                    Content::Text { text, .. } => {
                        Some((message.remote.clone(), text.plain.clone()))
                    }
                    _ => None,
                },
                _ => None,
            })?
            .ok_or("expected a single rendered form prompt".into())
    };
    driver
        .start(
            &form,
            &event("start", 10, "/profile"),
            StartOptions::default(),
            &cancel,
        )
        .await?;
    println!("First name prompt:\n{}\n", read_prompt()?.1);
    driver
        .handle(
            &form,
            &event("name", 11, "Ada"),
            Command::Input,
            None,
            &cancel,
        )
        .await?;
    let age_prompt = read_prompt()?;
    println!("First age prompt:\n{}\n", age_prompt.1);
    driver
        .handle(
            &form,
            &event("invalid-age", 12, "not a number"),
            Command::Input,
            None,
            &cancel,
        )
        .await?;
    let rejected_prompt = read_prompt()?;
    assert_eq!(rejected_prompt.0, age_prompt.0);
    println!("After an invalid age reply:\n{}\n", rejected_prompt.1);
    let calls = transport.call_count()?;
    driver
        .start(
            &form,
            &event("resume", 13, "/resume"),
            StartOptions {
                policy: StartPolicy::Resume,
                ..Default::default()
            },
            &cancel,
        )
        .await?;
    assert_eq!(read_prompt()?, rejected_prompt);
    assert_eq!(transport.call_count()?, calls);
    println!("Resume kept the same prompt and feedback without another message.");
    driver
        .handle(
            &form,
            &event("age", 14, "30"),
            Command::Input,
            None,
            &cancel,
        )
        .await?;
    let result = driver.inspect(&scope, &form).await?.expect("stored form");
    assert_eq!(result.status, Status::Complete);
    assert_eq!(result.data.values["name"], Answer::Text("Ada".into()));
    assert_eq!(result.data.values["age"], Answer::Integer(30));
    println!(
        "Completed profile; visible messages: {}",
        transport.inspect_messages(&scope, |messages| messages.len())?
    );
    Ok(())
}
