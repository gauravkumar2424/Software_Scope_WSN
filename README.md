# Software Scope — Advanced Real-Time Data Buffering Strategies

![Research](https://img.shields.io/badge/Research-IEEE--Submitted-blue)
![Language](https://img.shields.io/badge/C%2B%2B-17%2B-brightgreen)
![Platform](https://img.shields.io/badge/Linux%2FUbuntu-ready-lightgrey)

## Overview

**Software Scope** provides modern, high-performance C++ code and experiments demonstrating a range of ring buffer (circular buffer) strategies for real-time streaming data.  
Originally developed as part of an IEEE submission, this code captures innovation in handling noisy, high-volume signals (like ECG), crucial for medical devices, IoT, and edge computing.

The project demonstrates:
- Customizable, policy-driven buffer management (`DROP`, `WAIT`, `TIMED_WAIT`, `ADAPTIVE`, and more)
- Multithreaded signal simulation (producer-consumer model)
- Real and synthetic data modes
- Signal quality metrics & CSV outputs for each algorithm

---

## Features

- **Modern C++17 Implementation** — Thread-safe, generic, header-only ring buffer.
- **Multiple Drop Strategies** — Including adaptive and signal-sensitive approaches.
- **Metrics & Outputs** — Automatic measurements: drops, latency, MSE, SNR.
- **Data & Visualization** — Python scripts & CSVs simplify analysis for publications or interviews.
- **Research-validated** — Designed to reproduce results in academic papers.

---

## Directory Structure

```
software_scope/
├── main.cpp              # Experiment harness and CLI
├── ring_buffer.h         # Core buffer logic (header-only template)
├── ecg_signal.txt        # (Optional) Real ECG signal
├── *.csv                 # Run outputs: full and captured stream data
├── *.txt                 # Metrics for each run (drops, latency, etc.)
├── *.py                  # Visualization/extraction scripts
└── ...                   # Other data & results
```

---

## Quick Start

#### 1. **Build**

```bash
g++ -std=c++17 -pthread -O2 main.cpp -o ring_demo
```

#### 2. **Run**

```bash
./ring_demo
```
This generates new CSV and metrics files for each drop/buffering strategy.

---

## Signal Data

If `ecg_signal.txt` is present, real ECG will be used. If missing, code falls back to synthetic sine wave data.

---

## Output & Visualization

- `full_[MODE].csv` — The full data stream
- `cap_[MODE].csv` — The post-trigger captured region
- `metrics_[MODE].txt` — Latency, drops, error, SNR, etc.

_Easy plotting scripts are included (`fig.py`, `ieee_figures.py`)_

---

## Example Applications

- Wearable/IoT medical monitoring
- Robotics and control
- Edge AI systems
- Any system where **real-time data + bounded buffer memory + high fidelity** is required

---

## Author

**[Gaurav Kumar](https://github.com/gauravkumar2424)**  
> *Open to collaboration and opportunities in applied research, embedded systems, signal processing, and AI.*

---

## Contact

If you’re interested in use cases, collaborating, or professional recruitment,  
open an [Issue](https://github.com/gauravkumar2424/software_scope/issues) or reach out via [GitHub](https://github.com/gauravkumar2424).

---

## License

_For academic and research use. License and citation text will be updated on paper acceptance._

---

**If this project helps you, ⭐️ star and share!**
