use super::setup;
use reth_consensus::{ConsensusError, FullConsensus};
use reth_db::cursor::DbCursorRW;
use reth_db::transaction::DbTxMut;
use reth_db::DatabaseEnv;
use reth_db_api::{
    cursor::{DbCursorRO, DbDupCursorRO},
    database::Database,
    models::BlockNumberAddress,
    table::TableImporter,
    tables,
    transaction::DbTx,
};
use reth_db_common::DbTool;
use reth_evm::ConfigureEvm;
use reth_node_builder::NodeTypesWithDB;
use reth_node_core::dirs::{ChainPath, DataDirPath};
use reth_primitives_traits::StorageEntry;
use reth_provider::{
    providers::{ProviderNodeTypes, RocksDBProvider, StaticFileProvider},
    DatabaseProviderFactory, ProviderFactory,
};
use reth_stages::{stages::ExecutionStage, Stage, StageCheckpoint};
use std::sync::Arc;
use tracing::info;

pub(crate) async fn dump_execution_stage<N, E, C>(
    db_tool: &DbTool<N>,
    from: u64,
    to: u64,
    output_datadir: ChainPath<DataDirPath>,
    should_run: bool,
    evm_config: E,
    consensus: C,
) -> eyre::Result<()>
where
    N: ProviderNodeTypes<DB = Arc<DatabaseEnv>>,
    E: ConfigureEvm<Primitives = N::Primitives> + 'static,
    C: FullConsensus<E::Primitives, Error = ConsensusError> + 'static,
{
    let (output_db, _tip_block_number) = setup(from, to, &output_datadir.db(), db_tool)?;

    import_tables_with_range(&output_db, db_tool, from, to)?;

    // Export full plain state at block `from`.
    // Strategy: fast sequential copy of current state, then surgical corrections via ChangeSets.
    export_plain_state_at_block(db_tool, from, &output_db)?;

    if should_run {
        dry_run(
            ProviderFactory::<N>::new(
                Arc::new(output_db),
                db_tool.chain(),
                StaticFileProvider::read_write(output_datadir.static_files())?,
                RocksDBProvider::builder(output_datadir.rocksdb()).build()?,
            )?,
            to,
            from,
            evm_config,
            consensus,
        )?;
    }

    Ok(())
}

/// Export `PlainAccountState`, `PlainStorageState` and `Bytecodes` for the state at block `from`.
///
/// Strategy (fast — same speed as tip export + small correction pass):
///
/// 1. **Copy** PlainAccountState, PlainStorageState, Bytecodes as-is (sequential scan, ~15 min)
/// 2. **Correct accounts** by iterating AccountChangeSets from block `from+1` to tip.
///    For each address's FIRST changeset entry, the `info` field gives the state at block `from`.
///    - `info = Some(account)` → overwrite in output DB
///    - `info = None` → account didn't exist at block `from` → delete from output DB
/// 3. **Correct storage** by iterating StorageChangeSets from block `from+1` to tip.
///    For each (address, slot)'s FIRST changeset entry, the value gives the state at block `from`.
///    - `value != 0` → overwrite in output DB
///    - `value == 0` → slot didn't exist at block `from` → delete from output DB
fn export_plain_state_at_block<N: ProviderNodeTypes>(
    db_tool: &DbTool<N>,
    from: u64,
    output_db: &DatabaseEnv,
) -> eyre::Result<()>
where
    N::DB: Database,
{
    let started = std::time::Instant::now();
    info!(target: "reth::cli", block = from, "Exporting plain state at block (copy + correct)");

    // =========================================================================
    // Phase 1: FAST SEQUENTIAL COPY of current-tip state
    // =========================================================================
    info!(target: "reth::cli", "Phase 1/4: Copying PlainAccountState (sequential)");
    let accounts_count = {
        let source_tx = db_tool.provider_factory.db_ref().tx()?;
        output_db.update(|tx| tx.import_table::<tables::PlainAccountState, _>(&source_tx))??;
        let count = source_tx.entries::<tables::PlainAccountState>()?;
        count
    };
    info!(target: "reth::cli", accounts_count, elapsed = ?started.elapsed(), "PlainAccountState copied");

    info!(target: "reth::cli", "Phase 1/4: Copying PlainStorageState (sequential)");
    let storage_count = {
        let source_tx = db_tool.provider_factory.db_ref().tx()?;
        output_db.update(|tx| tx.import_dupsort::<tables::PlainStorageState, _>(&source_tx))??;
        let count = source_tx.entries::<tables::PlainStorageState>()?;
        count
    };
    info!(target: "reth::cli", storage_count, elapsed = ?started.elapsed(), "PlainStorageState copied");

    info!(target: "reth::cli", "Phase 1/4: Copying Bytecodes (sequential)");
    let bytecodes_count = {
        let source_tx = db_tool.provider_factory.db_ref().tx()?;
        output_db.update(|tx| tx.import_table::<tables::Bytecodes, _>(&source_tx))??;
        let count = source_tx.entries::<tables::Bytecodes>()?;
        count
    };
    info!(target: "reth::cli", bytecodes_count, elapsed = ?started.elapsed(), "Bytecodes copied");

    // =========================================================================
    // Phase 2: CORRECT ACCOUNTS via AccountChangeSets
    // =========================================================================
    // AccountChangeSets: DupSort, key=BlockNumber, value=AccountBeforeTx{address, info: Option<Account>}
    // We iterate from block `from+1` to tip. For the FIRST changeset entry per address,
    // `info` is the account state at block `from`.
    info!(target: "reth::cli", "Phase 2/4: Correcting accounts via AccountChangeSets (from block {})", from + 1);
    {
        let source_tx = db_tool.provider_factory.db_ref().tx()?;
        let mut cs_cursor = source_tx.cursor_dup_read::<tables::AccountChangeSets>()?;

        let mut seen_addresses = std::collections::HashSet::<alloy_primitives::Address>::new();
        let mut corrected: u64 = 0;
        let mut deleted: u64 = 0;
        let mut total_cs_entries: u64 = 0;

        // Seek to first changeset at block from+1
        let start_entry = cs_cursor.seek(from + 1)?;
        if start_entry.is_some() {
            // We need to walk from the seek position (which may be at block from+1 or later)
            // First process the entry we landed on
            let mut current = start_entry;
            loop {
                let (block_number, changeset) = match &current {
                    Some((bn, cs)) => (*bn, cs.clone()),
                    None => break,
                };

                total_cs_entries += 1;

                if total_cs_entries % 10_000_000 == 0 {
                    info!(
                        target: "reth::cli",
                        total_cs_entries,
                        unique_addresses = seen_addresses.len(),
                        corrected,
                        deleted,
                        current_block = block_number,
                        "Account corrections progress"
                    );
                }

                // First time we see this address → this is its state at block `from`
                if seen_addresses.insert(changeset.address) {
                    match changeset.info {
                        Some(account_at_from) => {
                            // Account existed at block `from` with this state → overwrite
                            output_db.update(|tx| {
                                let mut cursor = tx.cursor_write::<tables::PlainAccountState>()?;
                                // Use upsert since the key already exists (we copied tip state)
                                cursor.upsert(changeset.address, &account_at_from)?;
                                Ok::<_, reth_db_api::DatabaseError>(())
                            })??;
                            corrected += 1;
                        }
                        None => {
                            // Account did NOT exist at block `from` → delete from output
                            output_db.update(|tx| {
                                let mut cursor = tx.cursor_write::<tables::PlainAccountState>()?;
                                if cursor.seek_exact(changeset.address)?.is_some() {
                                    cursor.delete_current()?;
                                }
                                Ok::<_, reth_db_api::DatabaseError>(())
                            })??;
                            deleted += 1;
                        }
                    }
                }

                // Advance to next entry (next dup or next key)
                current = cs_cursor.next()?;
            }
        }
        info!(
            target: "reth::cli",
            total_cs_entries,
            unique_addresses = seen_addresses.len(),
            corrected,
            deleted,
            elapsed = ?started.elapsed(),
            "Account corrections finished"
        );
    }

    // =========================================================================
    // Phase 3: CORRECT STORAGE via StorageChangeSets
    // =========================================================================
    // StorageChangeSets: DupSort, key=BlockNumberAddress(block, address), value=StorageEntry{key, value}
    // SubKey = B256 (storage key)
    // The `value` in the changeset is the storage value BEFORE the change (i.e. at block `from`).
    info!(target: "reth::cli", "Phase 3/4: Correcting storage via StorageChangeSets (from block {})", from + 1);
    {
        let source_tx = db_tool.provider_factory.db_ref().tx()?;
        let mut cs_cursor = source_tx.cursor_dup_read::<tables::StorageChangeSets>()?;

        let mut seen_slots = std::collections::HashSet::<(alloy_primitives::Address, alloy_primitives::B256)>::new();
        let mut corrected: u64 = 0;
        let mut deleted: u64 = 0;
        let mut total_cs_entries: u64 = 0;

        // Seek to first entry at block from+1
        let seek_key: BlockNumberAddress = (from + 1, alloy_primitives::Address::ZERO).into();
        let start_entry = cs_cursor.seek(seek_key)?;
        if start_entry.is_some() {
            let mut current = start_entry;
            loop {
                let (bna, entry) = match &current {
                    Some((k, v)) => (*k, *v),
                    None => break,
                };

                total_cs_entries += 1;

                if total_cs_entries % 10_000_000 == 0 {
                    info!(
                        target: "reth::cli",
                        total_cs_entries,
                        unique_slots = seen_slots.len(),
                        corrected,
                        deleted,
                        current_block = bna.block_number(),
                        "Storage corrections progress"
                    );
                }

                let addr = bna.address();
                let slot = entry.key;

                // First time we see this (address, slot) → this is its value at block `from`
                if seen_slots.insert((addr, slot)) {
                    if !entry.value.is_zero() {
                        // Slot had a non-zero value at block `from` → overwrite
                        output_db.update(|tx| {
                            let mut cursor = tx.cursor_dup_write::<tables::PlainStorageState>()?;
                            // Try to find and update existing entry, or insert new one
                            if cursor.seek_by_key_subkey(addr, slot)?.is_some() {
                                cursor.delete_current()?;
                            }
                            cursor.upsert(addr, &StorageEntry { key: slot, value: entry.value })?;
                            Ok::<_, reth_db_api::DatabaseError>(())
                        })??;
                        corrected += 1;
                    } else {
                        // Slot was zero (didn't exist) at block `from` → delete from output
                        output_db.update(|tx| {
                            let mut cursor = tx.cursor_dup_write::<tables::PlainStorageState>()?;
                            if cursor.seek_by_key_subkey(addr, slot)?.is_some() {
                                cursor.delete_current()?;
                            }
                            Ok::<_, reth_db_api::DatabaseError>(())
                        })??;
                        deleted += 1;
                    }
                }

                current = cs_cursor.next()?;
            }
        }
        info!(
            target: "reth::cli",
            total_cs_entries,
            unique_slots = seen_slots.len(),
            corrected,
            deleted,
            elapsed = ?started.elapsed(),
            "Storage corrections finished"
        );
    }

    info!(
        target: "reth::cli",
        total_elapsed = ?started.elapsed(),
        "Phase 4/4: All exports finished"
    );

    Ok(())
}

// ---------------------------------------------------------------------------
// Table range import
// ---------------------------------------------------------------------------

fn import_tables_with_range<N: NodeTypesWithDB>(
    output_db: &DatabaseEnv,
    db_tool: &DbTool<N>,
    from: u64,
    to: u64,
) -> eyre::Result<()> {
    output_db.update(|tx| {
        tx.import_table_with_range::<tables::CanonicalHeaders, _>(
            &db_tool.provider_factory.db_ref().tx()?,
            Some(from),
            to,
        )
    })??;
    output_db.update(|tx| {
        tx.import_table_with_range::<tables::Headers, _>(
            &db_tool.provider_factory.db_ref().tx()?,
            Some(from),
            to,
        )
    })??;
    output_db.update(|tx| {
        tx.import_table_with_range::<tables::BlockOmmers, _>(
            &db_tool.provider_factory.db_ref().tx()?,
            Some(from),
            to,
        )
    })??;

    let (from_tx, to_tx) = db_tool.provider_factory.db_ref().view(|read_tx| {
        let mut read_cursor = read_tx.cursor_read::<tables::BlockBodyIndices>()?;
        let (_, from_block) =
            read_cursor.seek(from)?.ok_or(eyre::eyre!("BlockBody {from} does not exist."))?;
        let (_, to_block) =
            read_cursor.seek(to)?.ok_or(eyre::eyre!("BlockBody {to} does not exist."))?;
        Ok::<(u64, u64), eyre::ErrReport>((
            from_block.first_tx_num,
            to_block.first_tx_num + to_block.tx_count,
        ))
    })??;

    output_db.update(|tx| {
        tx.import_table_with_range::<tables::Transactions, _>(
            &db_tool.provider_factory.db_ref().tx()?,
            Some(from_tx),
            to_tx,
        )
    })??;
    output_db.update(|tx| {
        tx.import_table_with_range::<tables::TransactionSenders, _>(
            &db_tool.provider_factory.db_ref().tx()?,
            Some(from_tx),
            to_tx,
        )
    })??;

    Ok(())
}

/// Try to re-execute the stage without committing
fn dry_run<N, E, C>(
    output_provider_factory: ProviderFactory<N>,
    to: u64,
    from: u64,
    evm_config: E,
    consensus: C,
) -> eyre::Result<()>
where
    N: ProviderNodeTypes,
    E: ConfigureEvm<Primitives = N::Primitives> + 'static,
    C: FullConsensus<E::Primitives, Error = ConsensusError> + 'static,
{
    info!(target: "reth::cli", "Executing stage. [dry-run]");

    let mut exec_stage = ExecutionStage::new_with_executor(evm_config, Arc::new(consensus));

    let input =
        reth_stages::ExecInput { target: Some(to), checkpoint: Some(StageCheckpoint::new(from)) };
    exec_stage.execute(&output_provider_factory.database_provider_rw()?, input)?;

    info!(target: "reth::cli", "Success");

    Ok(())
}
