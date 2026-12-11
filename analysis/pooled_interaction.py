"""DEPRECATED / kept for history. A pooled test over all watermarks treats the same 10 seeds at every
watermark as independent, so its p-values (p=0.0000) are NOT valid. The report uses per-watermark tests:
    python analysis/compounding_stats.py
This script now just forwards to it."""
import runpy, sys
print(__doc__)
sys.argv = ["compounding_stats.py"] + ([sys.argv[1].rsplit("/", 1)[0]] if len(sys.argv) > 1 and "/" in sys.argv[1] else [])
runpy.run_path(__file__.replace("pooled_interaction.py", "compounding_stats.py"), run_name="__main__")
