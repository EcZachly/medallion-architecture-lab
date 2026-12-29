
# Lake Flow Architecture

```mermaid
flowchart TD
    Y[Yahoo Finance: AAPL, MSFT, NVDA] --> B[01_bronze.py]
    B --> BR[(stock_lab_final_bronze)]

    B -. batch_id .-> S[02_silver.py]
    BR --> S

    S --> D[Parse JSON and collapse exact duplicates]

    D --> V{Baseline validation passed?}
    V -->|No| Q[(Quarantine)]
    V -->|Yes| W{Weekend session?}

    W -->|Yes: weekend_session| Q
    W -->|No| F{Fractional volume?}

    F -->|Yes: fractional_volume| Q
    F -->|No| C{Conflicting bar key?}

    C -->|Yes: conflicting_bar_key| Q
    C -->|No| A[Accepted bars]

    A --> Z[Report zero_volume warning count]
    A --> SL[(stock_lab_final_silver)]

    SL --> M[Monthly aggregation]
    SL --> SMA[Daily SMA 50 and SMA 200]

    M --> GM[(stock_lab_final_gold_monthly)]
    SMA --> GC[(stock_lab_final_gold_crossovers)]

    E1[Inline test: Saturday, volume 1200.5] -. Weekend takes priority .-> W
    E2[Inline test: Tuesday, volume 0] -. Accepted after validation .-> A

    Q --- QR[Rejection reason and batch_id]

    classDef bronze fill:#B87333,color:white
    classDef silver fill:#64748b,color:white
    classDef gold fill:#D4AF37,color:black
    classDef quarantine fill:#FEE2E2,color:#991B1B

    class BR bronze
    class SL silver
    class GM,GC gold
    class Q quarantine
```

The inline test examples illustrate the validation routes only.
Synthetic data is not written to the published Delta tables.

A weekend bar with fractional volume is quarantined with
the single rejection reason `weekend_session`.

An otherwise valid zero-volume bar is accepted, counted
as a warning, and contributes one observed session and
zero volume to the monthly aggregation.
