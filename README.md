<<<<<<< HEAD
# WhatsApp Implementation Fingerprinting Tool (Research POC)

> **⚠️ WARNING: RESEARCH & EDUCATIONAL USE ONLY**
> This tool is a Proof of Concept (POC) demonstrating the research from the paper **"Careless Whisper: Exploiting Silent Delivery Receipts to Monitor Users on Mobile Instant Messengers"** by Gabriel K. Gegenhuber, Maximilian Günther, Markus Maier, Aljosha Judmayer, Florian Holzbauer, Philipp É. Frenzel, and Johanna Ullrich (University of Vienna & SBA Research).
>
> **Never track people without explicit consent - this may violate privacy laws.**
> Authentication data (stored locally in `client.db`) is sensitive and must **never** be committed to version control. The authors are not responsible for misuse.

## Overview

This project implements the techniques described in the "Careless Whisper" paper to investigate "OS Fingerprinting" via the WhatsApp protocol by analyzing:
1.  **Message ID Patterns**: Researching how Android vs iOS clients generate message IDs (e.g., historical hex patterns).
2.  **Network Timing (RTT)**: Analyzing Round Trip Time variances.
3.  **Presence Leaks**: Monitoring online/offline states.

It includes a **Web Interface** for easy visualization.

## Features

- **Passive OS Detection**: Analyzes historical message IDs to determine if a target is likely using Android or iOS.
- **Web Dashboard**: Real-time log streaming and control via WebSocket.
- **Session Management**: Login/Logout via QR Code (handling valid session storage).
- **SQLite Storage**: Efficiently stores probe results and session data locally.

## Installation

1.  **Build**
    ```bash
    go build -o probe.exe ./cmd/probe
    ```

2.  **Run**
    ```bash
    ./probe.exe -web
    ```

3.  **Access**
    Open `http://localhost:8080` in your browser.

## Technical Details

The tool uses `whatsmeow` to interact with the WhatsApp servers. It does NOT exploit any vulnerabilities; it simply acts as a standard client and observes public metadata and standard protocol responses.

### Detection Logic
- **Android**: Detected via 32-character hexadecimal message IDs found in history.
- **iOS/Desktop**: Detected via specific ID prefixes (e.g., `3EB0`).

## Credits

-   **Original Research**: Gabriel K. Gegenhuber et al. (University of Vienna).
-   **Web UI & Enhanced Functions**: Developed by **alaeTR** (New Dashboard, more features).

## License

MIT License. See [LICENSE](LICENSE) file.


