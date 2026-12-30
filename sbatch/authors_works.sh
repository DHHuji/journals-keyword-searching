#!/bin/bash
#SBATCH --cpus-per-task=20
#SBATCH --mem-per-cpu=4000
#SBATCH --time=7-00:00:00
#SBATCH -e sync_logs/authors_works.err
#SBATCH -o sync_logs/authors_works.out

PYTHONPATH="${SRC_DIR}" uv run --env-file .env authors_works.py

