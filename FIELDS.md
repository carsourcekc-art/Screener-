# TradingView field coverage and units

The existing field map is in [fields.txt](fields.txt). The candidate additions were checked against the saved TradingView proposal and the V32 Lite CSV header. Candidates are probed separately from core collection. A candidate requires at least one populated value in the probe symbols before full universe collection attempts it. The monthly receipt reports actual populated ticker counts, including data that remains unavailable after probing.

| V32 Lite fields | Replacement handling |
| :--- | :--- |
| `trade_date`, `ticker`, `company`, `exchange`, `sector`, `industry` | Same names. Capture time and TradingView exchange symbol are separate. |
| `market_cap`, `market_cap_category`, `market_cap_quality` | USD, with cap thresholds at 50M, 300M, 2B, 10B, and 200B. An estimate uses observed price and reported shares. |
| `shares_outstanding`, `float_shares`, `open`, `high`, `low`, `close`, `volume`, `dollar_volume` | Mapped from corresponding TradingView fields. |
| `return_1d`, `atr_pct` | Fractions, matching V32 Lite units. Calculated from close and prior close, or ATR divided by close. |
| `quarter_revenue`, `quarter_gross_profit`, quarterly cash flow and annual fields | Map corresponding filing period fields where available. Individual fiscal field gaps remain blank. |
| Short volume, insider transaction detail, institutional change and historical dilution | Unsupported values remain blank. Short interest percentage of float is stored separately from percentage of shares. Split adjusted changes require verified split history. |
| Relative strength | Daily relative price change against QQQ and the matched sector ETF, in percentage units. The Lite 21 and 63 session fields use different windows. |
| Average daily dollar volume | Estimated from the observed price and 30 day average share volume. The Lite prior 20 session measure uses different inputs. |
| Catalyst returns | Compare regular closes starting with the first applicable session after a captured material event. A missing session or discontinuity leaves the return blank. |

## Live probe

On December 21, 2026, a four ticker quote and news check returned data for all four. The separate candidate probe found populated quarterly operating, investing and financing cash flow, free cash flow, capital expenditures, assets, liabilities, equity, current assets and liabilities, operating and net income, diluted and basic EPS, annual revenue, annual operating cash flow, annual net income, and ISIN. Short interest, days to cover, insider and institutional ownership, share class, and financial currency had no confirmed values in that probe. This was an availability sample and provides no promise of daily coverage.
