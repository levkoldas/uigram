use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use std::{hint::black_box, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;
use uigram::{
    engine::Engine, model::*, plan::reconcile, simulation::SimulatedTransport, store::MemoryStore,
};

fn rendering(c: &mut Criterion) {
    let mut group = c.benchmark_group("planner");
    for count in [1, 10, 100] {
        let screen = Screen::new(
            "screen",
            (0..count).map(|i| Message::text(i.to_string(), "unchanged content")),
        );
        let observed: Vec<_> = screen
            .messages
            .iter()
            .enumerate()
            .map(|(i, message)| ObservedMessage {
                widget: None,
                adopted: None,
                poll: None,
                remote: RemoteMessage::Chat(MessageId(i as i32 + 1)),
                message: message.clone(),
            })
            .collect();
        group.bench_with_input(BenchmarkId::new("unchanged", count), &count, |b, _| {
            b.iter(|| reconcile(black_box(&observed), black_box(&screen)).unwrap())
        });
        let mut inserted = screen.clone();
        inserted
            .messages
            .insert(count / 2, Message::text("inserted", "new content"));
        group.bench_with_input(BenchmarkId::new("middle_insert", count), &count, |b, _| {
            b.iter(|| reconcile(black_box(&observed), black_box(&inserted)).unwrap())
        });
    }
    group.finish();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let transport = Arc::new(SimulatedTransport::default());
    let (engine, scope, screen, cancel) = runtime.block_on(async {
        let engine = Engine::new(Arc::new(MemoryStore::default()), transport.clone());
        let scope = Scope::private(BotId(1), UserId(2));
        let screen = Screen::text("home", "unchanged content");
        let cancel = CancellationToken::new();
        engine
            .render(&scope, screen.clone(), None, &cancel)
            .await
            .unwrap();
        (engine, scope, screen, cancel)
    });
    assert_eq!(transport.call_count().unwrap(), 1, "render benchmark seed");
    c.bench_function("engine/unchanged_with_leases", |b| {
        b.to_async(&runtime).iter(|| async {
            engine
                .render(&scope, screen.clone(), None, &cancel)
                .await
                .expect("unchanged benchmark render")
        })
    });
    assert_eq!(
        transport.call_count().unwrap(),
        1,
        "unchanged renders issued RPCs"
    );
}

criterion_group! { name = benches; config = Criterion::default().sample_size(20).warm_up_time(Duration::from_secs(1)).measurement_time(Duration::from_secs(2)); targets = rendering }
criterion_main!(benches);
