#!/bin/bash
# Script pour synchroniser Reth jusqu'à un bloc spécifique et surveiller les logs
#
# Usage: ./sync_until_block.sh [TARGET_BLOCK] [DATA_DIR]
#
# Ce script:
# 1. Lance Reth en mode synchronisation depuis genesis
# 2. Surveille les logs pour détecter quand le bloc cible est atteint
# 3. Arrête Reth proprement quand le bloc est atteint ou si une erreur de gas est détectée

TARGET_BLOCK="${1:-2327047}"
DATA_DIR="${2:-/home/schachk/Code/data/reth}"
LOG_FILE="${DATA_DIR}/reth_sync.log"

echo "=============================================="
echo "Reth Sync Until Block $TARGET_BLOCK"
echo "=============================================="
echo "Data directory: $DATA_DIR"
echo "Log file: $LOG_FILE"
echo ""

# Créer le dossier si nécessaire
mkdir -p "$DATA_DIR"

# Compiler Reth avec nos modifications
echo "Compiling Reth with debug logs..."
cd /home/schachk/Code/reth
cargo build --release --bin reth 2>&1 | tail -5

if [ $? -ne 0 ]; then
    echo "ERROR: Failed to compile Reth"
    exit 1
fi

echo ""
echo "Starting Reth sync from genesis..."
echo "Logs will be saved to: $LOG_FILE"
echo ""
echo "To monitor progress:"
echo "  tail -f $LOG_FILE | grep -E 'Block|DEBUG|WARN|ERROR'"
echo ""
echo "To stop manually:"
echo "  pkill -f 'reth node'"
echo ""

# Lancer Reth en arrière-plan
RUST_LOG=warn,reth_ethereum_consensus::validation=warn,reth_evm::execute=warn \
./target/release/reth node \
    --datadir "$DATA_DIR" \
    --chain mainnet \
    --full \
    --debug.tip 0x0000000000000000000000000000000000000000000000000000000000000000 \
    2>&1 | tee "$LOG_FILE" &

RETH_PID=$!
echo "Reth started with PID: $RETH_PID"

# Fonction pour arrêter Reth proprement
cleanup() {
    echo ""
    echo "Stopping Reth..."
    kill -SIGTERM $RETH_PID 2>/dev/null
    wait $RETH_PID 2>/dev/null
    echo "Reth stopped."
}

trap cleanup EXIT INT TERM

# Surveiller les logs
echo ""
echo "Monitoring logs for block $TARGET_BLOCK or gas mismatch..."
echo ""

while true; do
    # Vérifier si Reth est toujours en cours d'exécution
    if ! kill -0 $RETH_PID 2>/dev/null; then
        echo "Reth process ended."
        break
    fi
    
    # Chercher le bloc cible ou une erreur de gas
    if grep -q "Block $TARGET_BLOCK" "$LOG_FILE" 2>/dev/null; then
        echo ""
        echo "=============================================="
        echo "TARGET BLOCK $TARGET_BLOCK REACHED!"
        echo "=============================================="
        grep -A5 -B5 "Block $TARGET_BLOCK" "$LOG_FILE" | tail -20
        break
    fi
    
    if grep -q "GAS MISMATCH" "$LOG_FILE" 2>/dev/null; then
        echo ""
        echo "=============================================="
        echo "GAS MISMATCH DETECTED!"
        echo "=============================================="
        grep -A10 -B5 "GAS MISMATCH" "$LOG_FILE"
        break
    fi
    
    # Afficher le dernier bloc traité
    LAST_BLOCK=$(grep -oP 'Block \K[0-9]+' "$LOG_FILE" 2>/dev/null | tail -1)
    if [ -n "$LAST_BLOCK" ]; then
        printf "\rLast block: %s / %s" "$LAST_BLOCK" "$TARGET_BLOCK"
    fi
    
    sleep 5
done

echo ""
echo "=============================================="
echo "Sync completed or stopped."
echo "=============================================="
echo ""
echo "To analyze logs:"
echo "  grep 'DEBUG\\|WARN\\|ERROR' $LOG_FILE"
echo ""
echo "To check specific blocks:"
echo "  grep -E '(1383996|2327047)' $LOG_FILE"
echo ""
echo "To check for 0x582d45ad:"
echo "  grep '582d45ad' $LOG_FILE"

