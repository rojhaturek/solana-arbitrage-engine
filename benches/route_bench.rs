use criterion::{criterion_group, criterion_main, Criterion};
use std::sync::Arc;

struct DummyDex;
#[async_trait::async_trait]
impl solana_mevbot_rust::dex::traits::DexConnector for DummyDex {
    fn source(&self) -> solana_mevbot_rust::dex::types::DexSource {
        solana_mevbot_rust::dex::types::DexSource::LocalAmm
    }
    async fn quote(
        &self,
        req: solana_mevbot_rust::dex::traits::QuoteRequest,
    ) -> anyhow::Result<solana_mevbot_rust::dex::traits::QuoteResponse> {
        Ok(solana_mevbot_rust::dex::traits::QuoteResponse {
            amount_out_base_units: req.amount_in_base_units + 100,
            price_impact_bps: 10,
            fees_total_bps: 5,
            source: solana_mevbot_rust::dex::types::DexSource::LocalAmm,
        })
    }
}

fn bench_route_eval(c: &mut Criterion) {
    c.bench_function("route_eval_two_hop", |b| {
        let rt = tokio::runtime::Runtime::new().unwrap();
        b.iter(|| {
            rt.block_on(async {
                let metrics = Arc::new(solana_mevbot_rust::metrics::Metrics::new().unwrap());
                let engine = solana_mevbot_rust::mev::engine::ArbitrageEngine::new(
                    vec![Arc::new(DummyDex)],
                    metrics,
                );
                let _ = engine
                    .best_two_hop("USDC", "SOL", 1_000_000u128, 50)
                    .await
                    .unwrap();
            })
        })
    });
}

criterion_group!(benches, bench_route_eval);
criterion_main!(benches);
