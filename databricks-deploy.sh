#!/bin/bash
set -e

TARGET=${1:-dev}

echo "Step 1:Validating bundle for target: $TARGET"
databricks bundle validate --target "$TARGET"

echo "Step 1:Deploy bundle for target: $TARGET"
databricks bundle deploy --target "$TARGET"

echo "Done: bundle deployed to $TARGET"
