"""Optional stepped GUI. Screens show actual core state, transfers and test output."""
import json
from pathlib import Path
import tkinter as tk
from tkinter import ttk
from simulation.scenarios import build_system, snapshot
from proxy.session_proxy import ConsistencyViolation


def run_gui(delay=0.05):
    root = tk.Tk()
    root.title("Lecture 07 - Live Session Proxy Simulator")
    root.geometry("1180x790")
    root.configure(bg="#eef2f6")
    p, rs, net, sync, trace = build_system(delay, echo=False)
    stage = 0
    payload = None
    logs = Path(__file__).resolve().parents[1] / "logs"
    logs.mkdir(exist_ok=True)
    ttk.Label(root, text="CLIENT-CENTRIC CONSISTENCY", font=("Segoe UI", 21, "bold")).pack(pady=(16, 2))
    ttk.Label(root, text="Live objects  |  Client-A > Proxy > S1 / S2 / S3", font=("Segoe UI", 12)).pack()
    heading = ttk.Label(root, font=("Segoe UI", 15, "bold"))
    heading.pack(pady=12)
    vectors = ttk.Label(root, font=("Consolas", 13))
    vectors.pack()
    state = tk.Text(root, height=7, width=110, font=("Consolas", 12), bg="white", relief="flat", padx=15, pady=10)
    state.pack(pady=10)
    output = tk.Text(root, height=21, width=116, font=("Consolas", 10), bg="#142335", fg="#e7eff6", padx=12, pady=10)
    output.pack()
    titles = ["01  Startup - all clocks zero", "02  Write ACK at S1 - V_write advanced",
              "03  Route read to S2 - actual replica divergence", "04  Validation failed - stale read blocked",
              "05  Missing Write Set fetched - not yet applied", "06  S2 synchronized - conditions checked again",
              "07  Read returned Alice - RYW preserved", "08  Executed unit and integration test results"]

    def refresh():
        heading.configure(text=titles[stage])
        vectors.configure(text=f"V_read = {p.session.v_read}       V_write = {p.session.v_write}       Reads executed = {p.read_count}")
        state.configure(state="normal")
        state.delete("1.0", "end")
        for name, r in rs.items():
            state.insert("end", f"{name}  clock={str(r.clock):12}  data={r.data}  applied={list(r.applied)}\n")
        state.insert("end", f"Network delay={net.delay:.3f}s | Actual payload transfers={len(net.transfers)}\n")
        state.configure(state="disabled")
        output.configure(state="normal")
        output.delete("1.0", "end")
        output.insert("end", "\n".join(trace.events[-21:]))
        output.configure(state="disabled")
        trace.save(logs / "gui_demo.log")
        trace.save_json(logs / "gui_demo.json", snapshot(p, rs))

    def advance():
        nonlocal stage, payload
        if stage == 0:
            p.write("S1", "Profile Name", "Alice")
        elif stage == 1:
            trace.emit("SYSTEM", f"Read selected for S2; actual clock={rs['S2'].clock}, data={rs['S2'].data}")
        elif stage == 2:
            try:
                p.read("S2", "Profile Name", auto_sync=False)
            except ConsistencyViolation as error:
                trace.emit("CHECK", f"Read blocked before execution: {error}")
            else:
                raise AssertionError("Expected stale read rejection")
        elif stage == 3:
            missing = sync.missing_ids(rs["S2"], p.session.v_write)
            assert missing == ["S1:1"]
            trace.emit("PROXY", f"Fetching missing Write Set {missing[0]} from S1 -> S2")
            payload = net.transfer(rs["S1"], rs["S2"], missing[0])
            trace.emit("CHECK", f"Received immutable payload {payload.write_id}; S2 clock still {rs['S2'].clock}")
        elif stage == 4:
            assert payload is not None
            rs["S2"].apply(payload)
            assert p.validate(rs["S2"]).allowed
            rs["S2"].sync_status = "synced"
            trace.emit("PROXY", "Re-validation MR=True; RYW=True after actual application")
        elif stage == 5:
            value = p.read("S2", "Profile Name")
            assert value == "Alice"
            trace.emit("CLIENT", "Read-Your-Writes Guarantee Preserved!")
        elif stage == 6:
            report = logs / "test_results.json"
            if not report.is_file():
                trace.emit("TEST", "No saved results. Run python -B tests/run_tests.py and try again.")
                refresh()
                return
            result = json.loads(report.read_text(encoding="utf-8"))
            trace.emit("TEST", f"Executed suite: TOTAL={result['total']} PASS={result['pass']} FAIL={result['fail']}")
            trace.emit("TEST", f"Run timestamp UTC: {result['utc']}")
            for group in ("T07 MR success", "T08 MR violation", "T09 RYW success", "T10 RYW violation", "T20 RYW recovery", "T21 MR recovery", "T24 partition", "T40 mixed-history convergence"):
                record = next(r for r in result["tests"] if r["id"] == group.split()[0])
                trace.emit("TEST", f"{group}: {record['status']}")
        else:
            return
        stage += 1
        refresh()

    ttk.Button(root, text="Next actual operation", command=advance).pack(pady=10)
    refresh()
    root.mainloop()
