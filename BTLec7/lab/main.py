"""CLI: python main.py --scenario all. Optional live Tk GUI: --gui."""
import argparse
from pathlib import Path
from config import DEFAULT_DELAY_SECONDS, DEFAULT_TIMEOUT_SECONDS
from simulation.scenarios import (scenario_ryw, scenario_mr, scenario_failure,
                                  scenario_convergence, scenario_sessions, snapshot)


def main():
    parser = argparse.ArgumentParser(description="Client-Centric Consistency Session Proxy Simulator")
    scenarios = {"ryw": scenario_ryw, "mr": scenario_mr, "sessions": scenario_sessions,
                 "failure": scenario_failure, "convergence": scenario_convergence}
    parser.add_argument("--scenario", choices=[*scenarios, "all"], default="ryw")
    parser.add_argument("--delay", type=float, default=DEFAULT_DELAY_SECONDS,
                        help="Seconds per simulated transfer, bounded by the link timeout")
    parser.add_argument("--output", type=Path, default=Path(__file__).resolve().parent / "logs")
    parser.add_argument("--gui", action="store_true")
    args = parser.parse_args()
    if not 0 <= args.delay <= DEFAULT_TIMEOUT_SECONDS:
        parser.error(f"Demo delay must be between 0 and {DEFAULT_TIMEOUT_SECONDS} seconds")
    if args.gui:
        from simulation.gui import run_gui
        run_gui(args.delay)
        return
    args.output.mkdir(parents=True, exist_ok=True)
    selected = scenarios if args.scenario == "all" else {args.scenario: scenarios[args.scenario]}
    for name, run in selected.items():
        proxy, replicas, trace = run(args.delay)
        trace.save(args.output / f"demo_{name}.log")
        trace.save_json(args.output / f"demo_{name}.json", snapshot(proxy, replicas))
    print(f"Completed {len(selected)} scenario(s); all runtime checks passed.")


if __name__ == "__main__":
    main()
