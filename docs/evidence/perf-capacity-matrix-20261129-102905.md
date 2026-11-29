# P11 容量矩阵实跑证据（perf_matrix.sh，20261129-102905）

> 驱动脚本 `scripts/perf_matrix.sh`；每格 = 独立 perf_capacity.sh 运行（独立 DB/topic/group）。
> 采集环境：Darwin arm64，PG=127.0.0.1:55432 compose Kafka=127.0.0.1:19092 compose。

## 矩阵结果

| cell | run config | steady push | steady e2e | burst push | receipts |
|---|---|---|---|---|---|
| longpeak-w5-p10 | STEADY=2000x600s BURST=skipped PARTITIONS=10 WORKERS=5 | push: 24000 batches, errors=0, P50=15.174917ms P95=28.656208ms P99=98.64925ms | e2e (push->receipt): n=706 P50=2m58.656142s P95=6m13.10698s P99=6m24.805212s | skipped | receipts=438416 |
| w1-p3 | STEADY=500x120s BURST=5000x60s PARTITIONS=3 WORKERS=1 | push: 1200 batches, errors=0, P50=13.406584ms P95=26.645083ms P99=67.433625ms | e2e (push->receipt): n=654 P50=52.97768s P95=1m19.290174s P99=1m25.189914s | push: 6000 batches, errors=0, P50=15.544166ms P95=31.019459ms P99=36.759208ms | receipts=35184 |
| w2-p4 | STEADY=500x120s BURST=5000x60s PARTITIONS=4 WORKERS=2 | push: 1200 batches, errors=0, P50=13.108334ms P95=15.595708ms P99=21.3965ms | e2e (push->receipt): n=1475 P50=21.667184s P95=32.654999s P99=34.249605s | push: 6000 batches, errors=0, P50=18.656375ms P95=50.030667ms P99=139.04175ms | receipts=70454 |
| w3-p6 | STEADY=500x120s BURST=5000x60s PARTITIONS=6 WORKERS=3 | push: 1200 batches, errors=0, P50=13.38925ms P95=18.320125ms P99=32.881125ms | e2e (push->receipt): n=1873 P50=5.877158s P95=16.184579s P99=17.198581s | push: 6000 batches, errors=0, P50=20.4875ms P95=37.143875ms P99=47.324375ms | receipts=91241 |
| w5-p10 | STEADY=500x120s BURST=5000x60s PARTITIONS=10 WORKERS=5 | push: 1200 batches, errors=0, P50=14.323625ms P95=18.358ms P99=21.875125ms | e2e (push->receipt): n=2000 P50=233.186ms P95=913.286ms P99=2.141703s | push: 6000 batches, errors=0, P50=33.314583ms P95=63.553834ms P99=83.66025ms | receipts=94661 |
| w8-p16 | STEADY=500x120s BURST=5000x60s PARTITIONS=16 WORKERS=8 | push: 1200 batches, errors=0, P50=15.251625ms P95=18.890083ms P99=28.090708ms | e2e (push->receipt): n=2000 P50=170.06ms P95=383.578ms P99=493.262ms | push: 6000 batches, errors=0, P50=37.614125ms P95=70.018333ms P99=101.902375ms | receipts=108823 |

## 各 cell 原始输出

### longpeak-w5-p10.log

```
==> disposable perf database + schema
NOTICE:  database "alert_perf_1795920906" does not exist, skipping
==> perf source registered: tenant=11112222-0000-0000-0000-000000000001 source=11112222-0000-0000-0000-0000000000a1
==> run config: STEADY=2000x600s BURST=skipped PARTITIONS=10 WORKERS=5
==> start api + 5 worker(s) (one consumer group, local scale)
==> steady 2000 EPS for 600s
load: 2000 eps target, 10m0s, 602.4s actual
push: 24000 batches, errors=0, P50=15.174917ms P95=28.656208ms P99=98.64925ms
e2e (push->receipt): n=706 P50=2m58.656142s P95=6m13.10698s P99=6m24.805212s
==> burst phase skipped (SKIP_BURST=1)
==> post-run invariants (drain wait 5s)
instances=271061
receipts=438416
transitions=271118

GROUP           TOPIC                 PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                                                                           HOST            CLIENT-ID
perf-1795920906 alert.perf.1795920906 0          45471           119638          74167           worker@Murphy-YideMac-Mini.local (github.com/segmentio/kafka-go)-54242217-fc14-4917-b2dc-a17c4cb2f448 /172.19.0.1     worker@Murphy-YideMac-Mini.local (github.com/segmentio/kafka-go)
perf-1795920906 alert.perf.1795920906 7          42081           119796          77715           worker@Murphy-YideMac-Mini.local (github.com/segmentio/kafka-go)-54242217-fc14-4917-b2dc-a17c4cb2f448 /172.19.0.1     worker@Murphy-YideMac-Mini.local (github.com/segmentio/kafka-go)
PERF LOCAL RUN COMPLETE (artifacts: .dev/perf-1795920906)
```

### w1-p3.log

```
==> disposable perf database + schema
NOTICE:  database "alert_perf_1795919347" does not exist, skipping
==> perf source registered: tenant=11112222-0000-0000-0000-000000000001 source=11112222-0000-0000-0000-0000000000a1
==> run config: STEADY=500x120s BURST=5000x60s PARTITIONS=3 WORKERS=1
==> start api + 1 worker(s) (one consumer group, local scale)
==> steady 500 EPS for 120s
load: 500 eps target, 2m0s, 120.3s actual
push: 1200 batches, errors=0, P50=13.406584ms P95=26.645083ms P99=67.433625ms
e2e (push->receipt): n=654 P50=52.97768s P95=1m19.290174s P99=1m25.189914s
==> burst 5000 EPS for 60s (local scale; full 10min on perf cluster)
load: 5000 eps target, 1m0s (burst), 60.5s actual
push: 6000 batches, errors=0, P50=15.544166ms P95=31.019459ms P99=36.759208ms
==> post-run invariants (drain wait 5s)
instances=27669
receipts=35184
transitions=27685

GROUP           TOPIC                 PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                                                                           HOST            CLIENT-ID
perf-1795919347 alert.perf.1795919347 0          11010           121120          110110          worker@Murphy-YideMac-Mini.local (github.com/segmentio/kafka-go)-b1c60fc9-213e-4401-89d4-524908b1e4c9 /172.19.0.1     worker@Murphy-YideMac-Mini.local (github.com/segmentio/kafka-go)
perf-1795919347 alert.perf.1795919347 1          11690           118551          106861          worker@Murphy-YideMac-Mini.local (github.com/segmentio/kafka-go)-b1c60fc9-213e-4401-89d4-524908b1e4c9 /172.19.0.1     worker@Murphy-YideMac-Mini.local (github.com/segmentio/kafka-go)
PERF LOCAL RUN COMPLETE (artifacts: .dev/perf-1795919347)
```

### w2-p4.log

```
==> disposable perf database + schema
NOTICE:  database "alert_perf_1795919553" does not exist, skipping
==> perf source registered: tenant=11112222-0000-0000-0000-000000000001 source=11112222-0000-0000-0000-0000000000a1
==> run config: STEADY=500x120s BURST=5000x60s PARTITIONS=4 WORKERS=2
==> start api + 2 worker(s) (one consumer group, local scale)
==> steady 500 EPS for 120s
load: 500 eps target, 2m0s, 120.2s actual
push: 1200 batches, errors=0, P50=13.108334ms P95=15.595708ms P99=21.3965ms
e2e (push->receipt): n=1475 P50=21.667184s P95=32.654999s P99=34.249605s
==> burst 5000 EPS for 60s (local scale; full 10min on perf cluster)
load: 5000 eps target, 1m0s (burst), 60.5s actual
push: 6000 batches, errors=0, P50=18.656375ms P95=50.030667ms P99=139.04175ms
e2e (push->receipt): n=68 P50=53.789349s P95=1m1.313369s P99=1m1.758756s
==> post-run invariants (drain wait 5s)
instances=50198
receipts=70454
transitions=50221

GROUP           TOPIC                 PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                                                                           HOST            CLIENT-ID
perf-1795919553 alert.perf.1795919553 1          17950           90068           72118           worker@Murphy-YideMac-Mini.local (github.com/segmentio/kafka-go)-4058065d-8c84-4ad3-be10-28b8ff92f730 /172.19.0.1     worker@Murphy-YideMac-Mini.local (github.com/segmentio/kafka-go)
perf-1795919553 alert.perf.1795919553 3          17378           89347           71969           worker@Murphy-YideMac-Mini.local (github.com/segmentio/kafka-go)-4058065d-8c84-4ad3-be10-28b8ff92f730 /172.19.0.1     worker@Murphy-YideMac-Mini.local (github.com/segmentio/kafka-go)
PERF LOCAL RUN COMPLETE (artifacts: .dev/perf-1795919553)
```

### w3-p6.log

```
==> disposable perf database + schema
NOTICE:  database "alert_perf_1795919756" does not exist, skipping
==> perf source registered: tenant=11112222-0000-0000-0000-000000000001 source=11112222-0000-0000-0000-0000000000a1
==> run config: STEADY=500x120s BURST=5000x60s PARTITIONS=6 WORKERS=3
==> start api + 3 worker(s) (one consumer group, local scale)
==> steady 500 EPS for 120s
load: 500 eps target, 2m0s, 120.3s actual
push: 1200 batches, errors=0, P50=13.38925ms P95=18.320125ms P99=32.881125ms
e2e (push->receipt): n=1873 P50=5.877158s P95=16.184579s P99=17.198581s
==> burst 5000 EPS for 60s (local scale; full 10min on perf cluster)
load: 5000 eps target, 1m0s (burst), 60.5s actual
push: 6000 batches, errors=0, P50=20.4875ms P95=37.143875ms P99=47.324375ms
e2e (push->receipt): n=175 P50=33.74682s P95=55.538455s P99=57.706861s
==> post-run invariants (drain wait 5s)
instances=62665
receipts=91241
transitions=62704

GROUP           TOPIC                 PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                                                                           HOST            CLIENT-ID
perf-1795919756 alert.perf.1795919756 1          15128           58643           43515           worker@Murphy-YideMac-Mini.local (github.com/segmentio/kafka-go)-476c85f9-acc4-4141-b127-fb178aeade6f /172.19.0.1     worker@Murphy-YideMac-Mini.local (github.com/segmentio/kafka-go)
perf-1795919756 alert.perf.1795919756 3          15496           60507           45011           worker@Murphy-YideMac-Mini.local (github.com/segmentio/kafka-go)-476c85f9-acc4-4141-b127-fb178aeade6f /172.19.0.1     worker@Murphy-YideMac-Mini.local (github.com/segmentio/kafka-go)
PERF LOCAL RUN COMPLETE (artifacts: .dev/perf-1795919756)
```

### w5-p10.log

```
==> disposable perf database + schema
NOTICE:  database "alert_perf_1795919960" does not exist, skipping
==> perf source registered: tenant=11112222-0000-0000-0000-000000000001 source=11112222-0000-0000-0000-0000000000a1
==> run config: STEADY=500x120s BURST=5000x60s PARTITIONS=10 WORKERS=5
==> start api + 5 worker(s) (one consumer group, local scale)
==> steady 500 EPS for 120s
load: 500 eps target, 2m0s, 120.3s actual
push: 1200 batches, errors=0, P50=14.323625ms P95=18.358ms P99=21.875125ms
e2e (push->receipt): n=2000 P50=233.186ms P95=913.286ms P99=2.141703s
==> burst 5000 EPS for 60s (local scale; full 10min on perf cluster)
load: 5000 eps target, 1m0s (burst), 60.6s actual
push: 6000 batches, errors=0, P50=33.314583ms P95=63.553834ms P99=83.66025ms
e2e (push->receipt): n=228 P50=28.445042s P95=54.706689s P99=55.732389s
==> post-run invariants (drain wait 5s)
instances=64862
receipts=94661
transitions=64926

GROUP           TOPIC                 PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                                                                           HOST            CLIENT-ID
perf-1795919960 alert.perf.1795919960 6          9940            35572           25632           worker@Murphy-YideMac-Mini.local (github.com/segmentio/kafka-go)-8289c283-c04e-40cd-80bb-a15dd392e976 /172.19.0.1     worker@Murphy-YideMac-Mini.local (github.com/segmentio/kafka-go)
perf-1795919960 alert.perf.1795919960 9          9927            36462           26535           worker@Murphy-YideMac-Mini.local (github.com/segmentio/kafka-go)-8289c283-c04e-40cd-80bb-a15dd392e976 /172.19.0.1     worker@Murphy-YideMac-Mini.local (github.com/segmentio/kafka-go)
PERF LOCAL RUN COMPLETE (artifacts: .dev/perf-1795919960)
```

### w8-p16.log

```
==> disposable perf database + schema
NOTICE:  database "alert_perf_1795920163" does not exist, skipping
==> perf source registered: tenant=11112222-0000-0000-0000-000000000001 source=11112222-0000-0000-0000-0000000000a1
==> run config: STEADY=500x120s BURST=5000x60s PARTITIONS=16 WORKERS=8
==> start api + 8 worker(s) (one consumer group, local scale)
==> steady 500 EPS for 120s
load: 500 eps target, 2m0s, 120.3s actual
push: 1200 batches, errors=0, P50=15.251625ms P95=18.890083ms P99=28.090708ms
e2e (push->receipt): n=2000 P50=170.06ms P95=383.578ms P99=493.262ms
==> burst 5000 EPS for 60s (local scale; full 10min on perf cluster)
load: 5000 eps target, 1m0s (burst), 60.6s actual
push: 6000 batches, errors=0, P50=37.614125ms P95=70.018333ms P99=101.902375ms
e2e (push->receipt): n=284 P50=24.295296s P95=49.791875s P99=53.25997s
==> post-run invariants (drain wait 5s)
instances=73357
receipts=108823
transitions=73461

GROUP           TOPIC                 PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                                                                           HOST            CLIENT-ID
perf-1795920163 alert.perf.1795920163 2          6869            21756           14887           worker@Murphy-YideMac-Mini.local (github.com/segmentio/kafka-go)-5bbc238c-1b18-40d1-a4bd-b099b0822ef3 /172.19.0.1     worker@Murphy-YideMac-Mini.local (github.com/segmentio/kafka-go)
perf-1795920163 alert.perf.1795920163 7          7204            21794           14590           worker@Murphy-YideMac-Mini.local (github.com/segmentio/kafka-go)-5bbc238c-1b18-40d1-a4bd-b099b0822ef3 /172.19.0.1     worker@Murphy-YideMac-Mini.local (github.com/segmentio/kafka-go)
PERF LOCAL RUN COMPLETE (artifacts: .dev/perf-1795920163)
```

## 说明

- receipts 为两阶段窗口内实际落库事件数（≈持续处理能力的直接量度）。
- 并行度上限 = min(partitions, workers)；同指纹事件恒落同分区（advisory lock + receipts 兜底）。
- 本表为本地/单机规模；正式 perf 集群矩阵（1/2/3/5/8 × 生产分区、2000x600s 长峰、故障注入）
  按 `docs/12`《容量扩容 runbook》与 issue #9 清单执行，数字回填 issue #9。
