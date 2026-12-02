# AD/module/deploy — 매니페스트·규칙 원본

모듈과 함께 관리하는 원본이다. Prometheus 규칙은 `AD/collection/prometheus/rules/`에 같은 파일이 있고(설치는 그쪽), 시험(`tests/test_promql_*.py`)이 이 원본을 읽는다.

| 파일 | 설명 |
|---|---|
| `dcgm-exporter.yaml` | dcgm-exporter DaemonSet 원본(GPU 워커 전용, 호스트 네트워크 :9400). 지금 클러스터에 적용된 형태는 `AD/k8s/kube-system/` |
| `nvidia-device-plugin.yaml` | NVIDIA device plugin DaemonSet 원본(RuntimeClass `nvidia`). 지금 형태는 `RM/k8s/kube-system/` |
| `prometheus/aae-doc-rules-host.yml` | 정의문서 호스트·네트워크 '규칙 기반' 9개 항목 판정식 |
| `prometheus/aae-doc-rules-host-ai-relaxed.yml` | 'AI 기반' 8개 항목의 완화 조건(주입 시계열만) |
| `prometheus/aae-doc-rules-d11.yml` | kubelet·cAdvisor 4개 항목 판정식 |
| `prometheus/doc-conditions/aae-doc-rules-host-ai.yml` | 'AI 기반' 8개 항목의 문서 조건(실제 시계열만) |
