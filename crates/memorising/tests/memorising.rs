//! The component as the queue drives it: CloudEvents built from `payload-samples`, through the
//! real Worker, onto an in-memory store that keeps what KurrentDB would.

use std::num::NonZeroUsize;
use std::sync::Arc;

use evento_kurrent::{
    Aggregate, AggregateRoot, Deletion, DomainRepository, Envelope, InMemoryRepository, RepositoryError, StoredEvent,
};
use serde_json::{Value, json};
use windlet_component::{CloudEventRequest, Fault, Worker};
use windlet_memorising::commands::memories_key;
use windlet_memorising::domain::aggregate::{MAX_REFUSALS_TOLD, Memorising};

const WORKSPACE: &str = "a7c3e2f0-1b2d-4e5f-8a9b-0c1d2e3f4a5b";
const ISSUE: &str = "https://git.dotquant.io/Amarcode-Studios/Windlet.Ui/issues/277";
const FIRST: &str = "0f8e7d6c-5b4a-4392-8170-6f5e4d3c2b1a";

struct Bed {
    store: Arc<InMemoryRepository>,
    worker: Worker<InMemoryRepository>,
}

fn bed() -> Bed {
    let store = Arc::new(InMemoryRepository::new("WindletMemorising").with_concurrency_check());
    let worker = windlet_memorising::worker("memorising", store.clone());
    Bed { store, worker }
}

fn memory_id(n: u32) -> String {
    format!("00000000-0000-4000-8000-{n:012}")
}

/// A sample as the edge puts it on the queue, its payload's fields replaced by `with` (a null
/// removes one).
fn request(sample: &str, with: Value) -> CloudEventRequest {
    let path = format!("{}/payload-samples/{sample}.json", env!("CARGO_MANIFEST_DIR"));
    let sample: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let mut data = sample["data"].clone();
    for (field, value) in with.as_object().unwrap() {
        if value.is_null() {
            data.as_object_mut().unwrap().remove(field);
        } else {
            data[field] = value.clone();
        }
    }
    let text = |key: &str| sample[key].as_str().map(str::to_owned);
    CloudEventRequest {
        id: text("id"),
        source: text("source"),
        r#type: text("type"),
        data_content_type: text("dataContentType"),
        data_schema: text("dataSchema"),
        time: text("time"),
        data: Some(data),
    }
}

fn remember(with: Value) -> CloudEventRequest {
    request("remember", with)
}

fn forget(id: &str) -> CloudEventRequest {
    request("forget", json!({ "MemoryId": id }))
}

impl Bed {
    async fn send(&self, request: CloudEventRequest) -> Vec<&'static str> {
        self.worker.process(&request).await.unwrap().events
    }

    async fn refused(&self, request: CloudEventRequest) -> String {
        match self.worker.process(&request).await {
            Err(Fault::Message(why)) => why,
            other => panic!("expected the message to be dead-lettered, got {other:?}"),
        }
    }

    fn stream(&self) -> Vec<StoredEvent> {
        self.store.stream::<Memorising>(&memories_key(WORKSPACE, ISSUE))
    }

    fn last(&self) -> (Value, Value) {
        let stream = self.stream();
        let last = stream.last().unwrap();
        (last.data_json(), last.metadata_json())
    }
}

#[tokio::test]
async fn a_memory_is_recorded_as_the_c_sharp_components_record_events() {
    let bed = bed();
    let request =
        remember(json!({ "SenderId": "u-1", "SenderKind": "agent", "SenderKey": "k-1", "SenderKeyLabel": "claude" }));
    assert_eq!(bed.send(request).await, ["MemoryRememberedV1"]);

    let streams = bed.store.streams();
    let key = memories_key(WORKSPACE, ISSUE);
    assert_eq!(
        streams.keys().collect::<Vec<_>>(),
        [&format!("WindletMemorising-Memorising-{key}")]
    );
    let (data, metadata) = bed.last();
    assert_eq!(
        data,
        json!({
            "MemoryId": FIRST,
            "Project": "windlet",
            "Issue": ISSUE,
            "Change": ["https://git.dotquant.io/Amarcode-Studios/Windlet.Memorising/commit/aaa1108c6f0b2d1e3a4b5c6d7e8f9a0b1c2d3e4f"],
            "Kind": "reasoning",
            "Content": "The stream is keyed by workspace and issue, so a memory and the one it supersedes are decided together.",
            "Tags": ["event-sourcing"],
            "Supersedes": null
        })
    );
    assert_eq!(metadata["$correlationId"], key);
    assert_eq!(metadata["tenant-id"], WORKSPACE);
    assert_eq!(metadata["source"], "memorising");
    assert_eq!(metadata["schema"], "remember/1.0");
    assert_eq!(metadata["command-type"], "Remember");
    assert_eq!(metadata["cloudrequest-id"], "a1000000-0000-4000-8000-000000000001");
    assert_eq!(metadata["$applies"], "2026-12-13T09:00:00.000Z");
    assert_eq!(metadata["sender-id"], "u-1");
    assert_eq!(metadata["sender-kind"], "agent");
    assert_eq!(metadata["sender-key"], "k-1");
    assert_eq!(metadata["sender-key-label"], "claude");
    assert_eq!(
        metadata["EventClrTypeName"], "Domain.Events.MemoryRememberedV1, Domain",
        "the Synchroniser reads the event's type from it"
    );
}

#[tokio::test]
async fn the_same_memory_sent_again_changes_nothing() {
    let bed = bed();
    bed.send(remember(json!({}))).await;
    assert!(bed.send(remember(json!({}))).await.is_empty());
    assert_eq!(bed.stream().len(), 1);
}

#[tokio::test]
async fn a_memory_is_immutable_and_a_refusal_is_told_back_once() {
    let bed = bed();
    bed.send(remember(json!({}))).await;
    let other = remember(json!({ "Content": "Something else." }));
    assert_eq!(bed.send(other.clone()).await, ["MemoryRefusedV1"]);
    let (data, _) = bed.last();
    assert_eq!(data["Subject"], FIRST);
    assert_eq!(data["Field"], "MemoryId");
    assert_eq!(data["Command"], "remember");
    assert_eq!(data["Issue"], ISSUE);
    assert!(
        !data.to_string().contains("Something else"),
        "refused content never lands on the stream"
    );
    assert!(bed.send(other).await.is_empty(), "the same attempt is told once");
}

#[tokio::test]
async fn a_correction_supersedes_a_live_memory_of_the_issue() {
    let bed = bed();
    bed.send(remember(json!({}))).await;
    let second = memory_id(2);
    assert_eq!(
        bed.send(remember(
            json!({ "MemoryId": second, "Content": "Corrected.", "Supersedes": FIRST })
        ))
        .await,
        ["MemoryRememberedV1"]
    );

    for (supersedes, says) in [
        (FIRST.to_owned(), "already superseded by"),
        (memory_id(3), "cannot supersede itself"),
        (memory_id(9), "no live memory"),
    ] {
        bed.send(remember(
            json!({ "MemoryId": memory_id(3), "Content": "Again.", "Supersedes": supersedes }),
        ))
        .await;
        let (data, _) = bed.last();
        assert_eq!(data["Field"], "Supersedes");
        assert!(data["Reason"].as_str().unwrap().contains(says), "{data}");
    }
}

#[tokio::test]
async fn forgetting_a_memory_closes_its_chain() {
    let bed = bed();
    let (a, b, c) = (FIRST.to_owned(), memory_id(2), memory_id(3));
    bed.send(remember(json!({}))).await;
    bed.send(remember(json!({ "MemoryId": b, "Content": "B.", "Supersedes": a })))
        .await;
    bed.send(remember(json!({ "MemoryId": c, "Content": "C.", "Supersedes": b })))
        .await;

    assert_eq!(bed.send(forget(&b)).await, ["MemoryForgottenV1"]);
    let (data, _) = bed.last();
    assert_eq!(
        data,
        json!({ "MemoryId": b, "Issue": ISSUE, "Reason": "It named the wrong issue.", "Supersedes": a, "SupersededBy": c })
    );

    // C now supersedes A, so A is not live to supersede again; C is.
    bed.send(remember(
        json!({ "MemoryId": memory_id(4), "Content": "D.", "Supersedes": a }),
    ))
    .await;
    assert_eq!(bed.last().0["Field"], "Supersedes");
    assert_eq!(
        bed.send(remember(
            json!({ "MemoryId": memory_id(5), "Content": "E.", "Supersedes": c })
        ))
        .await,
        ["MemoryRememberedV1"]
    );

    assert!(bed.send(forget(&b)).await.is_empty(), "already forgotten");
    assert!(
        bed.send(remember(json!({ "MemoryId": b, "Content": "B.", "Supersedes": a })))
            .await
            .is_empty(),
        "the forgotten memory sent again is a redelivery"
    );
    bed.send(remember(json!({ "MemoryId": b, "Content": "B again." })))
        .await;
    assert!(bed.last().0["Reason"].as_str().unwrap().contains("never used again"));
}

#[tokio::test]
async fn a_forget_that_misses_is_told_back_by_its_field() {
    let bed = bed();
    assert_eq!(
        bed.send(forget(FIRST)).await,
        ["MemoryRefusedV1"],
        "an issue nobody remembered on"
    );
    let (data, _) = bed.last();
    assert_eq!(
        (
            data["Command"].as_str(),
            data["Field"].as_str(),
            data["Subject"].as_str()
        ),
        (Some("forget"), Some("MemoryId"), Some(FIRST))
    );
    assert!(data["Reason"].as_str().unwrap().contains("recall-memories"), "{data}");
    assert!(
        bed.send(forget(FIRST)).await.is_empty(),
        "the same miss sent again is told once"
    );

    bed.send(remember(json!({}))).await;
    assert_eq!(
        bed.send(request("forget", json!({ "MemoryId": FIRST, "Reason": "\u{0}\u{7} " })))
            .await,
        ["MemoryRefusedV1"]
    );
    assert_eq!(bed.last().0["Field"], "Reason");
    assert_eq!(bed.send(forget(FIRST)).await, ["MemoryForgottenV1"]);
}

#[tokio::test]
async fn a_deleted_stream_is_dead_lettered() {
    let bed = bed();
    bed.send(remember(json!({}))).await;
    bed.store
        .delete::<Memorising>(&memories_key(WORKSPACE, ISSUE), Deletion::Hard)
        .await
        .unwrap();
    let why = bed.refused(forget(FIRST)).await;
    assert!(why.contains("deleted") || why.contains("Deleted"), "{why}");
}

#[tokio::test]
async fn refusals_are_bounded_until_a_command_is_taken() {
    let bed = bed();
    bed.send(remember(json!({}))).await;
    for n in 0..MAX_REFUSALS_TOLD + 3 {
        bed.send(remember(json!({ "Content": format!("Attempt {n}.") }))).await;
    }
    let refused: Vec<_> = bed
        .stream()
        .into_iter()
        .filter(|e| e.event_type == "MemoryRefusedV1")
        .collect();
    assert_eq!(refused.len(), MAX_REFUSALS_TOLD);
    assert!(
        refused.last().unwrap().data_json()["Reason"]
            .as_str()
            .unwrap()
            .contains("last refusal")
    );

    bed.send(remember(json!({ "MemoryId": memory_id(2), "Content": "Taken." })))
        .await;
    assert_eq!(
        bed.send(remember(json!({ "Content": "Attempt 0." }))).await,
        ["MemoryRefusedV1"],
        "a command taken opens the count again"
    );
}

#[tokio::test]
async fn content_is_bounded_in_text_elements_and_told_back() {
    let bed = bed();
    let composed = "e\u{301}".repeat(4_000);
    assert_eq!(
        bed.send(remember(json!({ "Content": composed }))).await,
        ["MemoryRememberedV1"],
        "4,000 characters as the edge counts them, though 8,000 code points"
    );
    assert_eq!(
        bed.send(remember(
            json!({ "MemoryId": memory_id(2), "Content": "x".repeat(4_001) })
        ))
        .await,
        ["MemoryRefusedV1"]
    );
    assert_eq!(bed.last().0["Field"], "Content");
    for content in ["2026-12-13", "\u{0}\u{7}\u{feff} "] {
        bed.send(remember(json!({ "MemoryId": memory_id(3), "Content": content })))
            .await;
        assert_eq!(bed.last().0["Field"], "Content");
    }
    bed.send(remember(
        json!({ "MemoryId": memory_id(4), "Content": "\u{feff}Kept\u{0}.\n" }),
    ))
    .await;
    assert_eq!(bed.last().0["Content"], "Kept.");
}

#[tokio::test]
async fn what_the_schema_refuses_is_dead_lettered_by_its_field_never_its_value() {
    let bed = bed();
    for (with, field) in [
        (json!({ "MemoryId": "NOT-A-UUID" }), "/MemoryId"),
        (json!({ "Kind": "opinion" }), "/Kind"),
        (json!({ "Issue": "http://github.com/o/r/issues/1" }), "/Issue"),
        (json!({ "Issue": "https://github.com/o/r/issues/1\n" }), "/Issue"),
        (json!({ "Tags": ["Upper"] }), "/Tags/0"),
        (json!({ "Change": ["abc"] }), "/Change/0"),
        (
            json!({ "Change": ["aaa1108c6f0b2d1e3a4b5c6d7e8f9a0b1c2d3e4f"] }),
            "/Change/0",
        ),
        (json!({ "Content": "secret ".repeat(3_000) }), "/Content"),
        (json!({ "Extra": 1 }), ""),
        (json!({ "Project": null }), ""),
    ] {
        let why = bed.refused(remember(with)).await;
        assert!(why.contains(field), "{field}: {why}");
        assert!(!why.contains("secret"), "a value may be content: {why}");
    }
    assert!(bed.store.is_empty());
}

#[tokio::test]
async fn a_command_from_elsewhere_is_dead_lettered() {
    let bed = bed();
    let mut wrong_source = remember(json!({}));
    wrong_source.source = Some("fleet".into());
    assert!(bed.refused(wrong_source).await.contains("Source"));
    let mut unknown = remember(json!({}));
    unknown.data_schema = Some("compact-memories/1.0".into());
    assert!(bed.refused(unknown).await.contains("compact-memories/1.0"));
    let mut text = remember(json!({}));
    text.data_content_type = Some("text/plain".into());
    assert!(bed.refused(text).await.contains("DataContentType"));
    let sender = bed
        .refused(remember(json!({ "SenderId": "u-1", "SenderKind": "robot" })))
        .await;
    assert!(sender.contains("SenderKind"), "{sender}");
}

#[tokio::test]
async fn a_memory_s_stream_is_its_workspace_s_alone() {
    let bed = bed();
    bed.send(remember(json!({}))).await;
    let other = "b7c3e2f0-1b2d-4e5f-8a9b-0c1d2e3f4a5b";
    assert_eq!(
        bed.send(remember(
            json!({ "TenantId": other, "Content": "Another workspace's." })
        ))
        .await,
        ["MemoryRememberedV1"],
        "the same MemoryId in another workspace is another memory"
    );
    assert_eq!(bed.store.streams().len(), 2);
}

/// A store that does not answer.
struct Unreachable;

impl DomainRepository for Unreachable {
    async fn get_by_id<A: Aggregate>(&self, _: &str) -> Result<AggregateRoot<A>, RepositoryError> {
        Err(RepositoryError::Store("deadline exceeded".into()))
    }

    async fn get_by_id_limited<A: Aggregate>(
        &self,
        _: &str,
        _: NonZeroUsize,
    ) -> Result<AggregateRoot<A>, RepositoryError> {
        Err(RepositoryError::Store("deadline exceeded".into()))
    }

    async fn delete<A: Aggregate>(&self, _: &str, _: Deletion) -> Result<(), RepositoryError> {
        Err(RepositoryError::Store("deadline exceeded".into()))
    }

    async fn save<A: Aggregate>(&self, _: &mut AggregateRoot<A>) -> Result<Vec<Envelope<A::Event>>, RepositoryError> {
        Err(RepositoryError::Store("deadline exceeded".into()))
    }
}

#[tokio::test]
async fn a_store_that_does_not_answer_is_a_host_fault() {
    let worker = windlet_memorising::worker("memorising", Arc::new(Unreachable));
    let fault = worker.process(&remember(json!({}))).await.unwrap_err();
    assert!(fault.is_host(), "{fault:?}");
}

#[tokio::test]
async fn the_worker_takes_remember_and_forget() {
    assert_eq!(bed().worker.schemas(), ["forget/1.0", "remember/1.0"]);
}
