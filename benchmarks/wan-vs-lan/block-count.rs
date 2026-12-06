// Recount a stopped benchmark ledger using the pinned native blockstore and execution statuses.
use {
    serde_json::json,
    solana_ledger::{
        blockstore::Blockstore,
        blockstore_options::{AccessType, BlockstoreOptions},
    },
    solana_pubkey::Pubkey,
    std::{collections::HashSet, env, error::Error, fs, path::Path},
};

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = env::args().collect();
    let [_, ledger, payers, start, end] = args.as_slice() else {
        return Err("expected LEDGER PAYER_PUBLIC_KEYS START_ROOT END_ROOT".into());
    };
    let start: u64 = start.parse()?;
    let end: u64 = end.parse()?;
    let payers: HashSet<Pubkey> = fs::read_to_string(payers)?
        .lines()
        .map(str::parse)
        .collect::<Result<_, _>>()?;
    let store = Blockstore::open_with_options(Path::new(ledger), BlockstoreOptions {
        access_type: AccessType::ReadOnly,
        ..BlockstoreOptions::default()
    })?;
    let mut counts = Vec::new();
    let mut slot = end;
    while slot > start {
        let block = store.get_rooted_block(slot, false)?;
        let mut ok = 0u64;
        let mut failed = 0u64;
        for tx in &block.transactions {
            if payers.contains(&tx.transaction.message.static_account_keys()[0]) {
                if tx.meta.status.is_ok() { ok += 1; } else { failed += 1; }
            }
        }
        counts.push(json!({"slot":slot,"blockhash":block.blockhash,
            "transactions":block.transactions.len(),"ok":ok,"failed":failed}));
        if block.parent_slot >= slot { return Err("invalid parent in rooted block".into()); }
        slot = block.parent_slot;
    }
    if slot != start { return Err("window start is not an ancestor of its end".into()); }
    counts.reverse();
    println!("{}", serde_json::to_string(&counts)?);
    Ok(())
}
