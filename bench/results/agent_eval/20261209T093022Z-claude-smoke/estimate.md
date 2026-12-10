**claude** (3 runs measured): per run (mean over arms): 64,995 tokens (119 input, 14,852 cache write, 47,447 cache read, 2,577 output), $0.44, 46 s.

|  | Tokens | Cost $ (as measured) | Machine h | Machine h at the 15 min cap |
|---|---|---|---|---|
| pilot (90 runs) | 5,849,580 | 39.51 | 1.20 | 22.50 |
| full eval, this host (275 runs) | 17,873,717 | 121 | 3.50 | 68.80 |


The same token mix at other models' list prices:

| Model | $ per run | Pilot $ | Full eval $ (this host) |
|---|---|---|---|
| claude-fable-5-1 | 0.439 | 39.51 | 121 |
| claude-fable-5-2 | 0.351 | 31.61 | 96.58 |
| claude-opus-5-5 | 0.18 | 16.23 | 49.58 |
| claude-sonnet-5-5 | 0.0902 | 8.12 | 24.80 |
