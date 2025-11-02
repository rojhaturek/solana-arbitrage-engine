use criterion::{criterion_group, criterion_main, Criterion};

fn bench_xyk(c: &mut Criterion) {
    c.bench_function("xyk_quote_amount", |b| {
        b.iter(|| {
            let _ = solana_mevbot_rust::dex::local_amm::xyk_quote_amount(
                1_000_000u128,
                2_000_000u128,
                100_000u128,
                30u32,
            )
            .unwrap();
        })
    });
}

criterion_group!(benches, bench_xyk);
criterion_main!(benches);
