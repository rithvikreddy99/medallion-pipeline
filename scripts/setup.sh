#!/bin/bash
# ─────────────────────────────────────────────────────────
# Medallion Pipeline — Setup Script
# One-command setup for local development
# ─────────────────────────────────────────────────────────

set -e

echo "╔══════════════════════════════════════════════╗"
echo "║  Medallion Pipeline — Setup                  ║"
echo "╚══════════════════════════════════════════════╝"
echo ""

# Check Python version
PYTHON_VERSION=$(python3 --version 2>&1 | awk '{print $2}')
echo "✓ Python version: $PYTHON_VERSION"

# Create virtual environment
if [ ! -d "venv" ]; then
    echo "→ Creating virtual environment..."
    python3 -m venv venv
    echo "✓ Virtual environment created"
else
    echo "✓ Virtual environment already exists"
fi

# Activate venv
source venv/bin/activate
echo "✓ Virtual environment activated"

# Install dependencies
echo "→ Installing dependencies..."
pip install --upgrade pip -q
pip install -r requirements.txt -q
echo "✓ Dependencies installed"

# Create .env if not exists
if [ ! -f ".env" ]; then
    cp .env.example .env
    echo "✓ .env file created from .env.example"
else
    echo "✓ .env file already exists"
fi

# Create data directories
mkdir -p data/{raw,bronze,silver,gold} logs
echo "✓ Data directories created"

echo ""
echo "╔══════════════════════════════════════════════╗"
echo "║  Setup complete!                             ║"
echo "╠══════════════════════════════════════════════╣"
echo "║                                              ║"
echo "║  Run the pipeline:                           ║"
echo "║    python scripts/run_pipeline.py            ║"
echo "║                                              ║"
echo "║  Launch dashboard:                           ║"
echo "║    streamlit run dashboard/app.py            ║"
echo "║                                              ║"
echo "║  Run tests:                                  ║"
echo "║    pytest tests/ -v                          ║"
echo "║                                              ║"
echo "╚══════════════════════════════════════════════╝"
