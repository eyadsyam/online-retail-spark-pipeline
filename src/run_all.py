"""Run the whole pipeline WITHOUT Airflow (same order as the Airflow DAG).

Useful to test quickly:  python run_all.py
"""
import subprocess
import sys
import time
from pathlib import Path

STEPS = [
    "step1_prepare_data.py",
    "step2_batch_sparksql.py",
    "step3_ml_segments.py",
    "step4_streaming.py",
    "step5_report.py",
]

here = Path(__file__).resolve().parent
for step in STEPS:
    print(f"\n========== {step} ==========", flush=True)
    t0 = time.time()
    subprocess.run([sys.executable, step], cwd=here, check=True)   # stops if a step fails
    print(f"========== {step} done in {time.time() - t0:.0f} s ==========", flush=True)
print("\nPipeline finished. See output/report/pipeline_report.md")
