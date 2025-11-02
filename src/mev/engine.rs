#![forbid(unsafe_code)]

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};

use anyhow::{anyhow, Result};
use futures::stream::FuturesUnordered;
use futures::StreamExt;
use tokio::time::{timeout, Duration};

use crate::dex::metadata::TokenMetadataCache;
use crate::dex::traits::{DexConnector, QuoteRequest, QuoteResponse};
use crate::dex::types::DexSource;
use crate::metrics::Metrics;
use crate::oracle::PriceOracle;

#[derive(Debug, Clone)]
pub struct RouteCandidate {
    pub path: Vec<String>,
    pub amount_in: u128,
    pub expected_out: u128,
    pub total_price_impact_bps: u32,
    pub total_fees_bps: u32,
    pub source_chain: Vec<DexSource>,
    pub estimated_pnl_usd: f64,
    pub route_type: RouteType,
}

#[derive(Debug, Clone)]
pub enum RouteType {
    Direct,
    TwoHop {
        intermediate: String,
    },
    ThreeHop {
        intermediate1: String,
        intermediate2: String,
    },
}

#[derive(Debug, Clone)]
pub struct RouteConstraints {
    pub max_slippage_bps: u32,
    pub max_price_impact_bps: u32,
    pub min_pnl_usd: f64,
    pub max_accounts: Option<u8>,
    pub only_direct_routes: Option<bool>,
}

const MAX_CONNECTOR_QUOTES: usize = 3;
const MAX_STATE_BRANCHES: usize = 12;
const DEFAULT_MAX_HOPS: usize = 3;
const MAX_PATHS_PER_PAIR: usize = 32;

#[derive(Clone, Default)]
struct RouteGraph {
    adjacency: HashMap<String, Vec<String>>,
}

impl RouteGraph {
    fn new() -> Self {
        Self {
            adjacency: HashMap::new(),
        }
    }

    fn rebuild_from_pairs(pairs: &[(String, String)]) -> Self {
        let mut map: HashMap<String, HashSet<String>> = HashMap::new();
        for (a, b) in pairs {
            map.entry(a.clone()).or_default().insert(b.clone());
        }
        let adjacency = map
            .into_iter()
            .map(|(mint, neighbors)| {
                let mut list: Vec<String> = neighbors.into_iter().collect();
                list.sort();
                (mint, list)
            })
            .collect();
        Self { adjacency }
    }

    fn neighbors<'a>(&'a self, mint: &str) -> impl Iterator<Item = &'a String> {
        self.adjacency
            .get(mint)
            .map(|v| v.iter())
            .into_iter()
            .flatten()
    }
}

#[derive(Clone)]
struct RouteState {
    amount_out: u128,
    quotes: Vec<QuoteResponse>,
    sources: Vec<DexSource>,
}

impl RouteState {
    fn new(amount_in: u128) -> Self {
        Self {
            amount_out: amount_in,
            quotes: Vec::new(),
            sources: Vec::new(),
        }
    }
}

#[derive(Clone)]
struct EdgeQuote {
    response: QuoteResponse,
    source: DexSource,
}

pub struct ArbitrageEngine {
    connectors: Vec<Arc<dyn DexConnector>>,
    metrics: Arc<Metrics>,
    token_cache: Arc<TokenMetadataCache>,
    oracle: Arc<dyn PriceOracle>,
    route_graph: Arc<RwLock<RouteGraph>>,
    quote_timeout_ms: AtomicU64,
    max_hops: AtomicUsize,
}

impl ArbitrageEngine {
    pub fn new(
        connectors: Vec<Arc<dyn DexConnector>>,
        metrics: Arc<Metrics>,
        token_cache: Arc<TokenMetadataCache>,
        oracle: Arc<dyn PriceOracle>,
    ) -> Self {
        Self {
            connectors,
            metrics,
            token_cache,
            oracle,
            route_graph: Arc::new(RwLock::new(RouteGraph::new())),
            quote_timeout_ms: AtomicU64::new(150),
            max_hops: AtomicUsize::new(DEFAULT_MAX_HOPS),
        }
    }

    pub fn configure_routes(
        &self,
        pair_strings: &[String],
        max_hops: usize,
        quote_timeout_ms: u64,
    ) -> Result<()> {
        let mut edges: HashSet<(String, String)> = HashSet::new();
        for pair in pair_strings {
            if let Some((a, b)) = split_pair_str(pair) {
                edges.insert((a.clone(), b.clone()));
                edges.insert((b, a));
            } else {
                tracing::warn!(pair, "Route pair could not be parsed, skipping");
            }
        }

        if edges.is_empty() {
            return Err(anyhow!("At least one valid route pair required"));
        }

        let edge_list: Vec<(String, String)> = edges.into_iter().collect();
        let graph = RouteGraph::rebuild_from_pairs(&edge_list);
        let mut guard = self
            .route_graph
            .write()
            .map_err(|_| anyhow!("Failed to obtain route_graph lock"))?;
        *guard = graph;
        self.quote_timeout_ms
            .store(quote_timeout_ms.max(50), Ordering::Relaxed);
        self.max_hops.store(max_hops.clamp(1, 4), Ordering::Relaxed);
        tracing::info!(
            routes = edge_list.len(),
            max_hops = max_hops,
            quote_timeout_ms,
            "Arbitrage Engine route chart updated"
        );
        Ok(())
    }

    async fn amount_to_usd(&self, mint: &str, amount: u128) -> Result<f64> {
        let normalized = self.token_cache.normalize_amount(mint, amount).await?;
        let price = self.oracle.get_usd_price(mint)?;
        Ok(normalized * price)
    }

    /// Find the best routes (direct, two-hop, three-hop)
    pub async fn find_best_routes(
        &self,
        mint_a: &str,
        mint_b: &str,
        amount_in: u128,
        constraints: RouteConstraints,
    ) -> Result<Vec<RouteCandidate>> {
        if amount_in == 0 {
            return Ok(Vec::new());
        }

        let amount_in_usd = match self.amount_to_usd(mint_a, amount_in).await {
            Ok(value) => value,
            Err(err) => {
                tracing::warn!(mint = mint_a, error = %err, "amount_to_usd failed");
                0.0
            }
        };

        let graph = {
            let guard = self
                .route_graph
                .read()
                .map_err(|_| anyhow!("Failed to obtain route_graph lock"))?;
            guard.clone()
        };
        let max_hops = self.max_hops.load(Ordering::Relaxed).max(1);
        let timeout_ms = self.quote_timeout_ms.load(Ordering::Relaxed).max(50);
        let timeout = Duration::from_millis(timeout_ms);
        let direct_only = constraints.only_direct_routes.unwrap_or(false);

        let mut paths = self.build_paths(&graph, mint_a, mint_b, max_hops, direct_only);
        if paths.is_empty() {
            paths.push(vec![mint_a.to_string(), mint_b.to_string()]);
        }

        let mut candidates = Vec::new();
        for path in paths {
            let mut path_candidates = self
                .evaluate_path(&path, amount_in, amount_in_usd, &constraints, timeout)
                .await?;
            candidates.append(&mut path_candidates);
        }

        candidates.sort_by(|a, b| {
            b.estimated_pnl_usd
                .partial_cmp(&a.estimated_pnl_usd)
                .unwrap_or(std::cmp::Ordering::Equal)
        });

        Ok(candidates)
    }
    fn build_paths(
        &self,
        graph: &RouteGraph,
        start: &str,
        end: &str,
        max_hops: usize,
        direct_only: bool,
    ) -> Vec<Vec<String>> {
        let mut paths = Vec::new();
        if direct_only {
            paths.push(vec![start.to_string(), end.to_string()]);
            return paths;
        }

        let mut visited: HashSet<String> = HashSet::new();
        visited.insert(start.to_string());
        let mut current_path = vec![start.to_string()];
        self.dfs_paths(
            graph,
            start,
            end,
            max_hops,
            &mut visited,
            &mut current_path,
            &mut paths,
        );

        if !paths
            .iter()
            .any(|p| p.len() == 2 && p[0] == start && p[1] == end)
        {
            paths.push(vec![start.to_string(), end.to_string()]);
        }

        paths.truncate(MAX_PATHS_PER_PAIR);
        paths
    }

    #[allow(clippy::too_many_arguments, clippy::only_used_in_recursion)]
    fn dfs_paths(
        &self,
        graph: &RouteGraph,
        current: &str,
        end: &str,
        max_hops: usize,
        visited: &mut HashSet<String>,
        path: &mut Vec<String>,
        acc: &mut Vec<Vec<String>>,
    ) {
        if path.len() > max_hops + 1 {
            return;
        }
        if current == end && path.len() > 1 {
            acc.push(path.clone());
            return;
        }

        for neighbor in graph.neighbors(current) {
            if visited.contains(neighbor) && neighbor != end {
                continue;
            }
            visited.insert(neighbor.clone());
            path.push(neighbor.clone());
            self.dfs_paths(graph, neighbor, end, max_hops, visited, path, acc);
            path.pop();
            if neighbor != end {
                visited.remove(neighbor);
            }
            if acc.len() >= MAX_PATHS_PER_PAIR {
                return;
            }
        }
    }

    async fn evaluate_path(
        &self,
        path: &[String],
        amount_in: u128,
        amount_in_usd: f64,
        constraints: &RouteConstraints,
        timeout: Duration,
    ) -> Result<Vec<RouteCandidate>> {
        if path.len() < 2 {
            return Ok(Vec::new());
        }

        let mut states = vec![RouteState::new(amount_in)];

        for window in path.windows(2) {
            let from = &window[0];
            let to = &window[1];
            let mut next_states: Vec<RouteState> = Vec::new();

            for state in states.into_iter() {
                if state.amount_out == 0 {
                    continue;
                }
                let edge_quotes = self
                    .collect_edge_quotes(from, to, state.amount_out, constraints, timeout)
                    .await;

                for edge in edge_quotes {
                    if edge.response.amount_out_base_units == 0 {
                        continue;
                    }
                    let mut next_state = state.clone();
                    next_state.amount_out = edge.response.amount_out_base_units;
                    next_state.sources.push(edge.source);
                    next_state.quotes.push(edge.response.clone());
                    next_states.push(next_state);
                }
            }

            if next_states.is_empty() {
                return Ok(Vec::new());
            }

            next_states.sort_by(|a, b| b.amount_out.cmp(&a.amount_out));
            next_states.truncate(MAX_STATE_BRANCHES);
            states = next_states;
        }

        let mut candidates = Vec::new();
        let dynamic_limit = if path.len() > 2 {
            Some(self.dynamic_price_impact_target(path.len(), amount_in_usd))
        } else {
            None
        };

        for state in states {
            if state.quotes.is_empty() {
                continue;
            }
            let final_amount = state.amount_out;
            if final_amount == 0 {
                continue;
            }

            let amount_out_usd = self
                .amount_to_usd(path.last().expect("path last"), final_amount)
                .await?;
            let pnl_usd = amount_out_usd - amount_in_usd;
            let total_price_impact: u32 = state.quotes.iter().map(|q| q.price_impact_bps).sum();

            if let Some(limit) = dynamic_limit {
                if total_price_impact > limit {
                    self.metrics
                        .route_pruned_total
                        .with_label_values(&["price_impact"])
                        .inc();
                    tracing::debug!(
                        path = ?path,
                        total_price_impact,
                        limit,
                        "Rota dinamik price impact limiti nedeniyle elendi"
                    );
                    continue;
                }
            }

            let total_fees_bps: u32 = state.quotes.iter().map(|q| q.fees_total_bps).sum();

            let route_type = route_type_from_path(path);
            let candidate = RouteCandidate {
                path: path.to_vec(),
                amount_in,
                expected_out: final_amount,
                total_price_impact_bps: total_price_impact,
                total_fees_bps,
                source_chain: state.sources.clone(),
                estimated_pnl_usd: pnl_usd,
                route_type,
            };

            if self.validate_route(&candidate, constraints) {
                let source_labels: Vec<String> = candidate
                    .source_chain
                    .iter()
                    .map(|src| format!("{:?}", src))
                    .collect();
                self.metrics.route_ok_total.inc();
                for label in source_labels {
                    self.metrics
                        .router_quotes_total
                        .with_label_values(&[label.as_str()])
                        .inc();
                }
                candidates.push(candidate);
            } else {
                self.metrics.route_err_total.inc();
            }
        }

        Ok(candidates)
    }

    async fn collect_edge_quotes(
        &self,
        from: &str,
        to: &str,
        amount_in: u128,
        constraints: &RouteConstraints,
        timeout_duration: Duration,
    ) -> Vec<EdgeQuote> {
        if amount_in == 0 {
            return Vec::new();
        }

        if from.eq_ignore_ascii_case(to) {
            tracing::debug!(
                mint_in = from,
                mint_out = to,
                "collect_edge_quotes omitted for same mint"
            );
            return Vec::new();
        }

        let mut futures = FuturesUnordered::new();
        let metrics = self.metrics.clone();
        for connector in &self.connectors {
            let request = QuoteRequest {
                input_mint: from.to_string(),
                output_mint: to.to_string(),
                amount_in_base_units: amount_in,
                max_slippage_bps: constraints.max_slippage_bps,
                max_accounts: constraints.max_accounts.map(|v| v as u32),
                only_direct_routes: Some(false),
            };
            let conn = connector.clone();
            let source = connector.source();
            let metrics = metrics.clone();
            futures.push(async move {
                match timeout(timeout_duration, conn.quote(request)).await {
                    Ok(Ok(resp)) => {
                        tracing::debug!(
                            mint_in = from,
                            mint_out = to,
                            source = ?source,
                            amount_out = resp.amount_out_base_units,
                            "Edge quote successful"
                        );
                        Some(EdgeQuote {
                            response: resp,
                            source,
                        })
                    }
                    Ok(Err(err)) => {
                        tracing::debug!(
                            mint_in = from,
                            mint_out = to,
                            source = ?source,
                            error = %err,
                            "Edge quote request failed"
                        );
                        None
                    }
                    Err(_) => {
                        let connector_label = format!("{:?}", source);
                        metrics
                            .quote_timeout_total
                            .with_label_values(&[connector_label.as_str()])
                            .inc();
                        tracing::debug!(
                            mint_in = from,
                            mint_out = to,
                            source = ?source,
                            "Edge quote request timed out"
                        );
                        None
                    }
                }
            });
        }

        let mut quotes = Vec::new();
        while let Some(result) = futures.next().await {
            if let Some(edge_quote) = result {
                quotes.push(edge_quote);
            }
        }

        quotes.sort_by(|a, b| {
            b.response
                .amount_out_base_units
                .cmp(&a.response.amount_out_base_units)
        });
        quotes.truncate(MAX_CONNECTOR_QUOTES);
        quotes
    }

    fn dynamic_price_impact_target(&self, path_len: usize, amount_usd: f64) -> u32 {
        let hop_count = path_len.saturating_sub(1) as u32;
        let mut target = (hop_count.max(1)).saturating_mul(25);
        let size_adjust = if amount_usd > 5_000.0 {
            90
        } else if amount_usd > 1_000.0 {
            60
        } else if amount_usd > 250.0 {
            35
        } else if amount_usd > 100.0 {
            20
        } else {
            10
        };
        target += size_adjust;
        target.clamp(15, 350)
    }

    /// Validate the route against constraints
    fn validate_route(&self, candidate: &RouteCandidate, constraints: &RouteConstraints) -> bool {
        if candidate.total_price_impact_bps > constraints.max_price_impact_bps {
            tracing::debug!(
                path = ?candidate.path,
                price_impact_bps = candidate.total_price_impact_bps,
                limit_bps = constraints.max_price_impact_bps,
                "Route rejected due to excessive price impact"
            );
            return false;
        }
        if candidate.estimated_pnl_usd < constraints.min_pnl_usd {
            self.metrics.route_reject_pnl_total.inc();
            tracing::debug!(
                path = ?candidate.path,
                estimated_pnl = candidate.estimated_pnl_usd,
                required = constraints.min_pnl_usd,
                "Route rejected due to insufficient expected PnL"
            );
            return false;
        }
        true
    }

    /// En iyi two-hop route'u bul (legacy method)
    pub async fn best_two_hop(
        &self,
        mint_a: &str,
        mint_b: &str,
        amount_in: u128,
        max_slippage_bps: u32,
    ) -> Result<Option<(RouteCandidate, f64)>> {
        let constraints = RouteConstraints {
            max_slippage_bps,
            max_price_impact_bps: 1000, // 10%
            min_pnl_usd: 0.0,
            max_accounts: Some(24),
            only_direct_routes: Some(false),
        };
        let candidates = self
            .find_best_routes(mint_a, mint_b, amount_in, constraints)
            .await?;

        let mut best_two_hop: Option<(RouteCandidate, f64)> = None;
        let mut best_fallback: Option<(RouteCandidate, f64)> = None;

        for candidate in candidates.into_iter() {
            let pnl_usd = candidate.estimated_pnl_usd;
            match candidate.route_type {
                RouteType::TwoHop { .. } => {
                    if best_two_hop
                        .as_ref()
                        .map(|existing| pnl_usd > existing.1)
                        .unwrap_or(true)
                    {
                        best_two_hop = Some((candidate, pnl_usd));
                    }
                }
                _ => {
                    if best_fallback
                        .as_ref()
                        .map(|existing| pnl_usd > existing.1)
                        .unwrap_or(true)
                    {
                        best_fallback = Some((candidate, pnl_usd));
                    }
                }
            }
        }

        Ok(best_two_hop.or(best_fallback))
    }
}

fn route_type_from_path(path: &[String]) -> RouteType {
    match path.len() {
        2 => RouteType::Direct,
        3 => RouteType::TwoHop {
            intermediate: path[1].clone(),
        },
        4 => RouteType::ThreeHop {
            intermediate1: path[1].clone(),
            intermediate2: path[2].clone(),
        },
        _ => RouteType::ThreeHop {
            intermediate1: path.get(1).cloned().unwrap_or_default(),
            intermediate2: path.get(2).cloned().unwrap_or_default(),
        },
    }
}

fn split_pair_str(pair: &str) -> Option<(String, String)> {
    let mut parts = pair.split('-').map(|s| s.trim()).filter(|s| !s.is_empty());
    let first = parts.next()?;
    let second = parts.next()?;
    Some((first.to_string(), second.to_string()))
}
