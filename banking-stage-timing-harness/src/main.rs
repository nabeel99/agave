use {
    agave_banking_stage_ingress_types::{BankingPacketBatch, SchedulerPriorityFloor},
    crossbeam_channel::{Receiver, unbounded},
    log::info,
    solana_core::{
        banking_stage::{
            BankingStage,
            transaction_scheduler::scheduler_controller::SchedulerConfig,
        },
        banking_trace::{BankingPacketSender, BankingTracer, Channels},
        validator::{BlockProductionMethod, SchedulerPacing},
    },
    solana_entry::entry_or_marker::EntryOrMarker,
    solana_keypair::Keypair,
    solana_ledger::{
        blockstore::Blockstore,
        genesis_utils::{GenesisConfigInfo, create_genesis_config_with_leader},
        get_tmp_ledger_path_auto_delete,
    },
    solana_perf::packet::to_packet_batches,
    solana_poh::poh_recorder::{WorkingBankEntryOrMarker, create_test_recorder},
    solana_runtime::{
        bank::Bank,
        genesis_utils::bootstrap_validator_stake_lamports,
    },
    solana_system_transaction as system_transaction,
    std::{
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        thread,
        time::{Duration, Instant},
    },
    tempfile::TempDir,
    tokio::sync::mpsc,
};

// Alpenglow §3.5 Table 10
const VOTOR_BLOCK_BUDGET: Duration = Duration::from_millis(400);
const VOTOR_TIMEOUT: Duration = Duration::from_millis(1200);
// Simulated median finalization, §3.7 Figure 13
const VOTOR_FAST_FINAL_TARGET: Duration = Duration::from_millis(150);
// sleep(1ms) overrun threshold for flagging CPU scheduling jitter
const JITTER_ALARM: Duration = Duration::from_millis(5);

struct Config {
    tx_count: usize,
    duration: Duration,
    budget: Duration,
}

impl Config {
    fn from_env() -> Self {
        let tx_count = std::env::var("TX_COUNT")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(500);
        let duration_sec: u64 = std::env::var("DURATION_SECS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(15);
        let budget_ms: u64 = std::env::var("BUDGET_MS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(VOTOR_BLOCK_BUDGET.as_millis() as u64);
        Config {
            tx_count,
            duration: Duration::from_secs(duration_sec),
            budget: Duration::from_millis(budget_ms),
        }
    }
}

struct Harness {
    exit: Arc<AtomicBool>,
    entry_receiver: Receiver<WorkingBankEntryOrMarker>,
    non_vote_sender: BankingPacketSender,
    tpu_vote_sender: BankingPacketSender,
    gossip_vote_sender: BankingPacketSender,
    banking_stage: solana_core::banking_stage::BankingStageHandle,
    poh_service: solana_poh::poh_service::PohService,
    _ledger_dir: TempDir,
    mint_keypair: Keypair,
    bank: Arc<Bank>,
}

impl Harness {
    fn new() -> Self {
        // ticks_per_slot × 1024 keeps the PoH recorder in the same slot for the
        // entire run, preventing MaxHeightReached from interrupting measurements.
        let validator_pubkey = solana_pubkey::new_rand();
        let GenesisConfigInfo {
            mut genesis_config,
            mint_keypair,
            ..
        } = create_genesis_config_with_leader(
            1_000_000_000,
            &validator_pubkey,
            bootstrap_validator_stake_lamports(),
        );
        genesis_config.ticks_per_slot *= 1024;

        let (bank, bank_forks) = Bank::new_with_bank_forks_for_tests(&genesis_config);

        let ledger_dir = get_tmp_ledger_path_auto_delete!();
        let blockstore = Arc::new(
            Blockstore::open(ledger_dir.path()).expect("blockstore open"),
        );

        let (exit, poh_recorder, _poh_controller, transaction_recorder, poh_service, entry_receiver) =
            create_test_recorder(bank.clone(), blockstore, None, None);

        let tracer = BankingTracer::new_disabled();
        let Channels {
            non_vote_sender,
            non_vote_receiver,
            tpu_vote_sender,
            tpu_vote_receiver,
            gossip_vote_sender,
            gossip_vote_receiver,
        } = tracer.create_channels();

        let (replay_vote_sender, _replay_vote_receiver) = unbounded();
        let banking_control_rx = mpsc::channel(1).1;

        let banking_stage = BankingStage::new_num_threads(
            BlockProductionMethod::CentralSchedulerGreedy,
            poh_recorder.clone(),
            transaction_recorder,
            non_vote_receiver,
            tpu_vote_receiver,
            gossip_vote_receiver,
            banking_control_rx,
            BankingStage::default_num_workers(),
            SchedulerConfig {
                scheduler_pacing: SchedulerPacing::Disabled,
            },
            None,
            replay_vote_sender,
            None,
            bank_forks,
            None,
            Arc::default(),
            Arc::new(SchedulerPriorityFloor::new()),
        );

        Harness {
            exit,
            entry_receiver,
            non_vote_sender,
            tpu_vote_sender,
            gossip_vote_sender,
            banking_stage,
            poh_service,
            _ledger_dir: ledger_dir,
            mint_keypair,
            bank,
        }
    }

    fn send_burst(&self, count: usize) {
        let blockhash = self.bank.last_blockhash();
        let txs: Vec<_> = (0..count)
            .map(|_| {
                system_transaction::transfer(
                    &self.mint_keypair,
                    &solana_pubkey::new_rand(),
                    1,
                    blockhash,
                )
            })
            .collect();
        let batches = to_packet_batches(&txs, 128);
        let _ = self.non_vote_sender.send(BankingPacketBatch::new(batches));
    }

    fn wait_for_tx_entry(&self, deadline: Duration) -> Option<Duration> {
        let start = Instant::now();
        loop {
            match self.entry_receiver.try_recv() {
                Ok((_, (EntryOrMarker::Entry(entry), _))) if !entry.transactions.is_empty() => {
                    return Some(start.elapsed());
                }
                _ => {}
            }
            if start.elapsed() >= deadline {
                return None;
            }
            thread::sleep(Duration::from_millis(1));
        }
    }

    fn shutdown(self) {
        drop(self.non_vote_sender);
        drop(self.tpu_vote_sender);
        drop(self.gossip_vote_sender);
        self.exit.store(true, Ordering::Relaxed);
        self.banking_stage.join().unwrap();
        self.poh_service.join().unwrap();
    }
}

struct Report {
    budget: Duration,
    latencies: Vec<Duration>,
    jitter: Vec<Duration>,
}

fn percentile(sorted: &[Duration], pct: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    let idx = ((sorted.len() as f64 * pct / 100.0).ceil() as usize).saturating_sub(1);
    sorted[idx.min(sorted.len() - 1)]
}

fn classify_jitter(latency_p50: Duration, latency_p99: Duration, jitter_p99: Duration) -> &'static str {
    if latency_p99 <= VOTOR_BLOCK_BUDGET {
        return "None — within Votor budget";
    }
    if jitter_p99 > JITTER_ALARM {
        return "CPU SCHEDULING — try SCHED_FIFO or CPU pinning";
    }
    if latency_p50 > VOTOR_FAST_FINAL_TARGET {
        return "I/O STALLS — inspect iostat -x and blockstore write latency";
    }
    "ALLOCATOR PAUSES — run under heaptrack or tune jemalloc dirty_decay_ms"
}

impl Report {
    fn print(&self) {
        let mut lat = self.latencies.clone();
        let mut jit = self.jitter.clone();
        lat.sort();
        jit.sort();

        let violations = lat.iter().filter(|&&d| d > self.budget).count();
        let violation_pct = violations as f64 / lat.len().max(1) as f64 * 100.0;

        let lp50 = percentile(&lat, 50.0);
        let lp95 = percentile(&lat, 95.0);
        let lp99 = percentile(&lat, 99.0);
        let lmax = lat.last().copied().unwrap_or(Duration::ZERO);

        let jp50 = percentile(&jit, 50.0);
        let jp99 = percentile(&jit, 99.0);
        let jmax = jit.last().copied().unwrap_or(Duration::ZERO);

        let diagnosis = classify_jitter(lp50, lp99, jp99);

        println!();
        println!("  Budget:     {:>6} ms  (Alpenglow §3.5 Δ_block)", self.budget.as_millis());
        println!("  Iterations: {:>6}", lat.len());
        println!("  Violations: {:>6}  ({:.1}%)", violations, violation_pct);
        println!();
        println!("  Batch-to-first-entry latency:");
        println!("    p50  {:>7} ms", lp50.as_millis());
        println!("    p95  {:>7} ms", lp95.as_millis());
        println!(
            "    p99  {:>7} ms  {}",
            lp99.as_millis(),
            if lp99 > self.budget { "← EXCEEDS BUDGET" } else { "" }
        );
        println!("    max  {:>7} ms", lmax.as_millis());
        println!();
        println!("  Scheduler jitter  [sleep(1ms) overrun]:");
        println!("    p50  {:>7.2} ms", jp50.as_secs_f64() * 1000.0);
        println!("    p99  {:>7.2} ms", jp99.as_secs_f64() * 1000.0);
        println!("    max  {:>7.2} ms", jmax.as_secs_f64() * 1000.0);
        println!();
        println!("  Reference  fast-final target: {} ms  skip-vote timeout: {} ms", VOTOR_FAST_FINAL_TARGET.as_millis(), VOTOR_TIMEOUT.as_millis());
        println!("  Diagnosis: {}", diagnosis);
        println!();
    }
}

fn init_observability() {
    #[cfg(feature = "tokio-console")]
    {
        console_subscriber::init();
        return;
    }
    #[cfg(not(feature = "tokio-console"))]
    agave_logger::setup();
}

#[tokio::main]
async fn main() {
    init_observability();

    let cfg = Config::from_env();

    println!("banking-stage-timing-harness");
    println!("  tx_count : {}", cfg.tx_count);
    println!("  duration : {}s", cfg.duration.as_secs());
    println!("  budget   : {}ms", cfg.budget.as_millis());
    println!();

    let harness = Harness::new();

    let mut latencies: Vec<Duration> = Vec::new();
    let mut jitter: Vec<Duration> = Vec::new();
    let run_start = Instant::now();
    let mut burst_num = 0usize;

    while run_start.elapsed() < cfg.duration {
        let jitter_start = Instant::now();
        tokio::time::sleep(Duration::from_millis(1)).await;
        jitter.push(jitter_start.elapsed().saturating_sub(Duration::from_millis(1)));

        harness.send_burst(cfg.tx_count);
        match harness.wait_for_tx_entry(cfg.budget) {
            Some(lat) => {
                if lat > cfg.budget {
                    info!("burst {:4}: {:>6} ms  VIOLATION", burst_num, lat.as_millis());
                } else {
                    info!("burst {:4}: {:>6} ms", burst_num, lat.as_millis());
                }
                latencies.push(lat);
            }
            None => {
                info!("burst {:4}: TIMEOUT (>{} ms)", burst_num, cfg.budget.as_millis());
                latencies.push(cfg.budget + Duration::from_millis(1));
            }
        }

        burst_num += 1;
    }

    Report { budget: cfg.budget, latencies, jitter }.print();

    harness.shutdown();
}
