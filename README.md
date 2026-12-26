# Distributed Systems Assignments

Coursework for **INT1405 · Distributed Systems** at the Posts and Telecommunications Institute of Technology (PTIT). Each lecture folder contains worked exercises, a Python lab, tests, and a report. The solutions and reports are in Vietnamese.

## Lecture index

| Lecture | Topic | Exercises | Lab |
|:---:|---|---|---|
| [01](BTLec1/) | Latency hiding and form validation | [Solutions](BTLec1/Lecture01_Giai_Bai_Tap_Ly_Thuyet.docx) | [Code](BTLec1/lab/) · [Report](BTLec1/reports/Lecture01_Thuyet_Minh_Lab.docx) |
| [02](BTLec2/) | RPC, naming and a mini distributed hash table | [Solutions](BTLec2/Lecture02_Giai_Bai_Tap_Ly_Thuyet.docx) | [Code](BTLec2/lab/) · [Report](BTLec2/reports/Lecture02_Thuyet_Minh_Lab.docx) |
| [03](BTLec3/) | Lamport clocks and vector timestamps | [Solutions](BTLec3/Lecture03_Giai_Bai_Tap_Ly_Thuyet.docx) | [Code](BTLec3/lab/) · [Report](BTLec3/reports/Lecture03_Thuyet_Minh_Lab.docx) |
| [04](BTLec4/) | Leader election with the Bully algorithm | [Solutions](BTLec4/Lecture04_Giai_Bai_Tap_Ly_Thuyet.docx) | [Code](BTLec4/lab/) · [Report](BTLec4/reports/Lecture04_Thuyet_Minh_Lab.docx) |
| [05](BTLec5/) | Two-phase commit and crash recovery | [Solutions](BTLec5/Lecture05_Giai_Bai_Tap_Ly_Thuyet.docx) | [Code](BTLec5/lab/) · [Report](BTLec5/reports/Lecture05_Thuyet_Minh_Lab.docx) |
| [06](BTLec6/) | Consistency and replication (self-study) | [Examples](BTLec6/Lecture06_Giai_Bai_Tap_Ly_Thuyet.docx) | [Code](BTLec6/lab/) · [Report](BTLec6/reports/Lecture06_Thuyet_Minh_Lab.docx) |
| [07](BTLec7/) | Session guarantees and stale replicas | [Solutions](BTLec7/Lecture07_Giai_Bai_Tap_Ly_Thuyet.docx) | [Code](BTLec7/lab/) · [Report](BTLec7/reports/Lecture07_Thuyet_Minh_Lab.docx) |
| [08](BTLec8/) | Quorum voting and gossip | [Solutions](BTLec8/Lecture08_Giai_Bai_Tap_Ly_Thuyet.docx) | [Code](BTLec8/lab/) · [Report](BTLec8/reports/Lecture08_Thuyet_Minh_Lab.docx) |
| [09](BTLec9/) | Secure RPC and ticket-based authentication | [Solutions](BTLec9/Lecture09_Giai_Bai_Tap.docx) | [Code](BTLec9/Lab9/) · [Report](BTLec9/Lecture09_Lab_Report.docx) |
| [10](BTLec10/) | Group key management and attribute-based access control | [Solutions](BTLec10/Lecture10_Giai_Bai_Tap.docx) | [Code](BTLec10/Lab10/) · [Report](BTLec10/Lecture10_Lab_Report.docx) |
| [11](BTLec11/) | RESTful order management and OpenAPI | [Solutions](BTLec11/Lecture11_Giai_Bai_Tap.docx) | [Code](BTLec11/Lab11/) · [Report](BTLec11/Lecture11_Lab_Report.docx) |
| [12](BTLec12/) | NFS caching and HDFS replication | [Solutions](BTLec12/Lecture12_Giai_Bai_Tap.docx) | [Code](BTLec12/Lab12/) · [Report](BTLec12/Lecture12_Lab_Report.docx) |

Lecture 06 contains extra practice based on the lecture examples. The course slides for that lecture did not include a separate assignment.

## Running a lab

Start with the README in the lecture folder. For Lecture 02, see section 5 of the [lab report](BTLec2/reports/Lecture02_Thuyet_Minh_Lab.docx). Some original instructions use absolute Windows paths. Open a terminal in the corresponding folder of your local checkout instead.

For example, run the logical clock simulation and its tests from the repository root using Python 3.11 or later.

```powershell
Set-Location .\BTLec3\lab
python -B logical_clock_simulator.py --demo
python -B -m unittest discover -s . -v
```

For labs with external dependencies, create a virtual environment and install the packages listed in that lab’s `requirements.txt`. The security labs generate their local configurations during setup. Keep generated keys and local databases out of version control.

## Selected results and specifications

- [Lecture 01 · Performance measurements](BTLec1/reports/Lecture01_Lab_Report.docx) compare server-side validation with early feedback in the browser.
- [Lecture 05 · Transaction traces](BTLec5/lab/evidence/) cover commit, abort, recovery, and blocking.
- [Lecture 08 · Quorum and gossip trace](BTLec8/lab/logs/slide38.log) shows how replicas converge after a write and a deletion.
- [Lecture 11 · OpenAPI contract](BTLec11/openapi.yaml) describes the order management endpoints.
- [Lecture 12 · Replication evidence](BTLec12/Lab12/storage/demo-verified/) contains the chunk files and metadata from a recovery run.
