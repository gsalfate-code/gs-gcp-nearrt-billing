#!/bin/bash
BUCKET="gs://us-central1-nearrt-billing--becbce74-bucket/dags"

gsutil cp dags/billing_pipeline.py $BUCKET/
gsutil cp simulator/cdr_simulator.py $BUCKET/
gsutil -m rsync -r -x "target/|logs/|dbt_packages/" \
  dbt/nearrt_billing $BUCKET/nearrt_billing